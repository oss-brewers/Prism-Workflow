using System.Collections.Concurrent;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;

namespace Prism.Workflows.Persistence;

/// <summary>
/// Instance store backed by memory. Models the concurrency semantics the SQL store must provide:
/// version-checked transitions, terminal-state protection, disjoint atomic lease claims, and one
/// instance per tenant and idempotency key.
/// </summary>
public sealed class InMemoryInstanceStore : IInstanceStore
{
    private readonly ConcurrentDictionary<string, WorkflowInstance> _instances = new(StringComparer.Ordinal);

    // The in-memory analogue of the unique (tenant, key) index: reserved before the instance is
    // added, so two concurrent starts with one key cannot both get past it.
    private readonly ConcurrentDictionary<(string TenantId, string Key), string> _idempotencyKeys = new();
    private readonly object _claimLock = new();
    private readonly TimeProvider _clock;

    public InMemoryInstanceStore(TimeProvider? clock = null) => _clock = clock ?? TimeProvider.System;

    public int Count => _instances.Count;

    public ValueTask<WorkflowInstance> CreateAsync(CreateInstanceRequest request, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        ScopeRules.RefuseForeign(request.TenantId, "instance");
        DateTimeOffset now = _clock.GetUtcNow();

        var instance = new WorkflowInstance
        {
            InstanceId = request.InstanceId,
            TenantId = request.TenantId,
            WorkflowName = request.WorkflowName,
            WorkflowVersion = request.WorkflowVersion,
            Status = InstanceStatus.Pending,
            ContextJson = request.ContextJson,
            CorrelationId = request.CorrelationId,
            IdempotencyKey = request.IdempotencyKey,
            RerunOfInstanceId = request.RerunOfInstanceId,
            MaxAttempts = request.MaxAttempts,
            InitiatorId = request.InitiatorId,
            MaxLifetime = request.MaxLifetime,
            CreatedAt = now,
            UpdatedAt = now,
            Version = 1
        };

        // The launcher looks a key up before it creates, but two requests can both look and find
        // nothing. The reservation is what decides between them.
        (string, string)? reservation = request.IdempotencyKey is { } key ? (request.TenantId, key) : null;
        if (reservation is { } reserved && !_idempotencyKeys.TryAdd(reserved, instance.InstanceId))
        {
            throw new InvalidOperationException(
                $"Tenant '{request.TenantId}' already has an instance with idempotency key '{request.IdempotencyKey}'.");
        }

        if (!_instances.TryAdd(instance.InstanceId, instance))
        {
            if (reservation is { } release)
            {
                _idempotencyKeys.TryRemove(KeyValuePair.Create(release, instance.InstanceId));
            }

            throw new InvalidOperationException($"Instance '{instance.InstanceId}' already exists.");
        }

        return ValueTask.FromResult(instance);
    }

    public ValueTask<WorkflowInstance?> GetAsync(string instanceId, CancellationToken cancellationToken)
        => ValueTask.FromResult(_instances.TryGetValue(instanceId, out WorkflowInstance? instance) && TenantScope.Permits(instance.TenantId)
            ? instance
            : null);

    public ValueTask<WorkflowInstance?> FindByIdempotencyKeyAsync(
        string tenantId, string idempotencyKey, CancellationToken cancellationToken)
        => ValueTask.FromResult(
            _idempotencyKeys.TryGetValue((tenantId, idempotencyKey), out string? instanceId) &&
            _instances.TryGetValue(instanceId, out WorkflowInstance? instance) && TenantScope.Permits(instance.TenantId)
                ? instance
                : null);

    public ValueTask<Page<WorkflowInstance>> QueryAsync(InstanceQuery query, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(query);

        IEnumerable<WorkflowInstance> results = _instances.Values.Where(i => TenantScope.Permits(i.TenantId));

        if (query.TenantId is { Length: > 0 } tenant)
        {
            results = results.Where(i => i.TenantId == tenant);
        }
        if (query.Statuses is { Count: > 0 } statuses)
        {
            results = results.Where(i => statuses.Contains(i.Status));
        }
        if (query.WorkflowName is { Length: > 0 } name)
        {
            results = results.Where(i => string.Equals(i.WorkflowName, name, StringComparison.OrdinalIgnoreCase));
        }
        if (query.WorkflowVersion is { Length: > 0 } version)
        {
            results = results.Where(i => string.Equals(i.WorkflowVersion, version, StringComparison.OrdinalIgnoreCase));
        }
        if (query.CorrelationId is { Length: > 0 } correlation)
        {
            results = results.Where(i => i.CorrelationId == correlation);
        }
        if (query.CreatedAfter is { } after)
        {
            results = results.Where(i => i.CreatedAt >= after);
        }
        if (query.CreatedBefore is { } before)
        {
            results = results.Where(i => i.CreatedAt <= before);
        }

        WorkflowInstance[] ordered = results.OrderByDescending(i => i.CreatedAt).ToArray();
        WorkflowInstance[] page = ordered.Skip(query.Offset).Take(query.Limit).ToArray();

        return ValueTask.FromResult(new Page<WorkflowInstance>(page, ordered.Length));
    }

    public ValueTask<bool> TryTransitionAsync(
        string instanceId, InstanceStatus from, InstanceStatus to, Action<InstanceMutation>? mutate, CancellationToken cancellationToken)
    {
        if (!_instances.TryGetValue(instanceId, out WorkflowInstance? current) || !TenantScope.Permits(current.TenantId))
        {
            return ValueTask.FromResult(false);
        }

        if (current.Status != from || current.Status.IsTerminal())
        {
            return ValueTask.FromResult(false);
        }

        var mutation = new InstanceMutation { Status = to };
        mutate?.Invoke(mutation);

        WorkflowInstance updated = Apply(current, mutation);

        // Version check stands in for the SQL rowversion: a concurrent writer invalidates this write.
        return ValueTask.FromResult(_instances.TryUpdate(instanceId, updated, current));
    }

    public ValueTask<bool> UpdateAsync(string instanceId, Action<InstanceMutation> mutate, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(mutate);

        for (int attempt = 0; attempt < 8; attempt++)
        {
            if (!_instances.TryGetValue(instanceId, out WorkflowInstance? current) || !TenantScope.Permits(current.TenantId))
            {
                return ValueTask.FromResult(false);
            }

            var mutation = new InstanceMutation();
            mutate(mutation);

            // Terminal states are final unless a caller explicitly opts in (operator revive).
            if (!mutation.AllowTerminalTransition &&
                current.Status.IsTerminal() && mutation.Status is { } target && target != current.Status)
            {
                return ValueTask.FromResult(false);
            }

            WorkflowInstance updated = Apply(current, mutation);
            if (_instances.TryUpdate(instanceId, updated, current))
            {
                return ValueTask.FromResult(true);
            }
        }

        return ValueTask.FromResult(false);
    }

    public ValueTask<IReadOnlyList<WorkflowInstance>> ClaimAsync(
        string replicaId, int max, TimeSpan leaseDuration, DateTimeOffset now, CancellationToken cancellationToken)
        => ClaimAsync(replicaId, max, leaseDuration, now, new InstanceClaimOptions(), cancellationToken);

    public ValueTask<IReadOnlyList<WorkflowInstance>> ClaimAsync(
        string replicaId, int max, TimeSpan leaseDuration, DateTimeOffset now, InstanceClaimOptions options,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (max <= 0)
        {
            return ValueTask.FromResult<IReadOnlyList<WorkflowInstance>>([]);
        }

        var claimed = new List<WorkflowInstance>(max);

        // The lock is the in-memory analogue of the single atomic UPDATE...OUTPUT claim: concurrent
        // claimers must receive disjoint sets, never the same instance twice.
        lock (_claimLock)
        {
            // Counted once, under the claim lock, and kept up to date as this claim takes more: the
            // in-memory analogue of the count the SQL stores read in the claim's own statement.
            Dictionary<string, int>? running = options.MaxConcurrentPerTenant is null
                ? null
                : _instances.Values
                    .Where(i => IsRunningUnderLease(i, now))
                    .GroupBy(i => i.TenantId, StringComparer.Ordinal)
                    .ToDictionary(g => g.Key, g => g.Count(), StringComparer.Ordinal);

            foreach (WorkflowInstance instance in _instances.Values.OrderBy(i => i.CreatedAt))
            {
                if (claimed.Count >= max)
                {
                    break;
                }

                if (!IsClaimable(instance, now) || !TenantScope.Permits(instance.TenantId))
                {
                    continue;
                }

                if (running is not null && running.GetValueOrDefault(instance.TenantId) >= options.MaxConcurrentPerTenant)
                {
                    continue;
                }

                var mutation = new InstanceMutation
                {
                    LeaseOwner = replicaId,
                    LeaseExpiresAt = now + leaseDuration,
                    Status = instance.Status == InstanceStatus.Pending ? InstanceStatus.Running : instance.Status,
                    StartedAt = instance.StartedAt ?? now
                };

                if (instance.Status is InstanceStatus.RetryScheduled or InstanceStatus.Dispatchable)
                {
                    mutation.Status = InstanceStatus.Running;
                    mutation.ClearNextRetryAt = true;
                }

                WorkflowInstance updated = Apply(instance, mutation, now);
                if (_instances.TryUpdate(instance.InstanceId, updated, instance))
                {
                    claimed.Add(updated);
                    if (running is not null)
                    {
                        running[instance.TenantId] = running.GetValueOrDefault(instance.TenantId) + 1;
                    }
                }
            }
        }

        return ValueTask.FromResult<IReadOnlyList<WorkflowInstance>>(claimed);
    }

    /// <summary>Running with a live lease: what counts against a tenant's limit.</summary>
    private static bool IsRunningUnderLease(WorkflowInstance instance, DateTimeOffset now)
        => instance.Status == InstanceStatus.Running && instance.LeaseExpiresAt is { } expiry && expiry > now;

    public ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
    {
        if (!_instances.TryGetValue(instanceId, out WorkflowInstance? instance)
            || !string.Equals(instance.TenantId, tenantId, StringComparison.Ordinal)
            || !TenantScope.Permits(instance.TenantId)
            || !_instances.TryRemove(KeyValuePair.Create(instanceId, instance)))
        {
            return ValueTask.FromResult(0);
        }

        if (instance.IdempotencyKey is { } key)
        {
            _idempotencyKeys.TryRemove(KeyValuePair.Create((instance.TenantId, key), instanceId));
        }

        return ValueTask.FromResult(1);
    }

    public async ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
    {
        int removed = 0;
        foreach (WorkflowInstance instance in _instances.Values.Where(i => string.Equals(i.TenantId, tenantId, StringComparison.Ordinal)).ToArray())
        {
            removed += await DeleteForInstanceAsync(tenantId, instance.InstanceId, cancellationToken).ConfigureAwait(false);
        }

        return removed;
    }

    private static bool IsClaimable(WorkflowInstance instance, DateTimeOffset now)
    {
        if (instance.Status.IsTerminal())
        {
            return false;
        }

        bool leaseHeld = instance.LeaseExpiresAt is { } expiry && expiry > now;
        if (leaseHeld)
        {
            return false;
        }

        return instance.Status switch
        {
            InstanceStatus.Pending => true,
            InstanceStatus.Dispatchable => true,
            InstanceStatus.RetryScheduled => instance.NextRetryAt is null || instance.NextRetryAt <= now,

            // An active-status instance whose lease has expired (crash) or was explicitly released
            // (graceful drain) is unowned, and must be recoverable in both cases. Requiring an
            // expired lease here would strand every instance handed back during a rolling restart.
            InstanceStatus.Running => true,

            // Parked states are only reclaimed via orphan recovery: they are woken by an approval
            // decision or a timer, which moves them to Dispatchable first.
            InstanceStatus.AwaitingInput or InstanceStatus.AwaitingApproval or InstanceStatus.Suspended
                => instance.LeaseExpiresAt is not null,
            _ => false
        };
    }

    public ValueTask<bool> RenewLeaseAsync(
        string instanceId, string replicaId, TimeSpan leaseDuration, CancellationToken cancellationToken)
    {
        if (!_instances.TryGetValue(instanceId, out WorkflowInstance? current) || current.LeaseOwner != replicaId
            || !TenantScope.Permits(current.TenantId))
        {
            return ValueTask.FromResult(false);
        }

        WorkflowInstance updated = Apply(current, new InstanceMutation
        {
            LeaseOwner = replicaId,
            LeaseExpiresAt = _clock.GetUtcNow() + leaseDuration
        });

        return ValueTask.FromResult(_instances.TryUpdate(instanceId, updated, current));
    }

    public ValueTask ReleaseLeaseAsync(string instanceId, string replicaId, CancellationToken cancellationToken)
    {
        if (_instances.TryGetValue(instanceId, out WorkflowInstance? current) && current.LeaseOwner == replicaId
            && TenantScope.Permits(current.TenantId))
        {
            WorkflowInstance updated = Apply(current, new InstanceMutation { ClearLease = true });
            _instances.TryUpdate(instanceId, updated, current);
        }

        return ValueTask.CompletedTask;
    }

    private WorkflowInstance Apply(WorkflowInstance current, InstanceMutation m) => Apply(current, m, _clock.GetUtcNow());

    /// <summary>
    /// Applies a mutation, and keeps the instance's active time: a spell in <see cref="InstanceStatus.Running"/>
    /// starts when the status enters it and is added to <see cref="WorkflowInstance.ActiveDuration"/> when it leaves.
    /// </summary>
    private WorkflowInstance Apply(WorkflowInstance current, InstanceMutation m, DateTimeOffset now)
    {
        InstanceStatus next = m.Status ?? current.Status;
        bool wasRunning = current.Status == InstanceStatus.Running;
        bool isRunning = next == InstanceStatus.Running;

        TimeSpan active = current.ActiveDuration;
        DateTimeOffset? since = current.RunningSince;
        if (wasRunning && !isRunning)
        {
            active += since is { } start && now > start ? now - start : TimeSpan.Zero;
            since = null;
        }
        else if (!wasRunning && isRunning)
        {
            since = now;
        }

        return ApplyFields(current, m) with { ActiveDuration = active, RunningSince = since };
    }

    private WorkflowInstance ApplyFields(WorkflowInstance current, InstanceMutation m) => current with
    {
        Status = m.Status ?? current.Status,
        ResultJson = m.ResultJson ?? current.ResultJson,
        TerminalReason = m.TerminalReason ?? current.TerminalReason,
        AttemptCount = m.AttemptCount ?? current.AttemptCount,
        NextRetryAt = m.ClearNextRetryAt ? null : m.NextRetryAt ?? current.NextRetryAt,
        LatestCheckpointId = m.LatestCheckpointId ?? current.LatestCheckpointId,
        LeaseOwner = m.ClearLease ? null : m.LeaseOwner ?? current.LeaseOwner,
        LeaseExpiresAt = m.ClearLease ? null : m.LeaseExpiresAt ?? current.LeaseExpiresAt,
        StartedAt = m.StartedAt ?? current.StartedAt,
        CompletedAt = m.ClearCompletedAt ? null : m.CompletedAt ?? current.CompletedAt,
        CancellationRequested = m.CancellationRequested ?? current.CancellationRequested,
        UpdatedAt = _clock.GetUtcNow(),
        Version = current.Version + 1
    };
}
