using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;

namespace Prism.Workflows.Persistence;

/// <summary>
/// The event log in memory. Assigns each event the next sequence of its instance under one lock, so two
/// writers can never take the same number; the sequence a caller supplies is ignored.
/// </summary>
public sealed class InMemoryEventStore : IEventStore
{
    private readonly ConcurrentDictionary<string, List<EventEnvelope>> _events = new(StringComparer.Ordinal);
    private readonly object _sync = new();

    public ValueTask AppendBatchAsync(IReadOnlyList<EventEnvelope> events, CancellationToken cancellationToken)
    {
        _ = Assign(events);
        return ValueTask.CompletedTask;
    }

    public ValueTask<IReadOnlyList<EventEnvelope>> AppendAndAssignAsync(
        IReadOnlyList<EventEnvelope> events, CancellationToken cancellationToken)
        => ValueTask.FromResult(Assign(events));

    private IReadOnlyList<EventEnvelope> Assign(IReadOnlyList<EventEnvelope> events)
    {
        ArgumentNullException.ThrowIfNull(events);

        foreach (EventEnvelope envelope in events)
        {
            ScopeRules.RefuseForeign(envelope.TenantId, "event");
        }

        var stored = new EventEnvelope[events.Count];
        lock (_sync)
        {
            for (int i = 0; i < events.Count; i++)
            {
                EventEnvelope envelope = events[i];
                List<EventEnvelope> list = _events.GetOrAdd(envelope.InstanceId, _ => []);
                long next = list.Count == 0 ? 1 : list[^1].Sequence + 1;
                stored[i] = envelope with { Sequence = next };
                list.Add(stored[i]);
            }
        }

        return stored;
    }

    public ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
    {
        lock (_sync)
        {
            if (!_events.TryGetValue(instanceId, out List<EventEnvelope>? list))
            {
                return ValueTask.FromResult(0);
            }

            int removed = list.RemoveAll(e => (e.TenantId is null || string.Equals(e.TenantId, tenantId, StringComparison.Ordinal))
                                              && TenantScope.Permits(e.TenantId));
            if (list.Count == 0)
            {
                _events.TryRemove(instanceId, out _);
            }

            return ValueTask.FromResult(removed);
        }
    }

    public ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
    {
        lock (_sync)
        {
            int removed = 0;
            foreach ((string instanceId, List<EventEnvelope> list) in _events.ToArray())
            {
                removed += list.RemoveAll(e => string.Equals(e.TenantId, tenantId, StringComparison.Ordinal) && TenantScope.Permits(e.TenantId));
                if (list.Count == 0)
                {
                    _events.TryRemove(instanceId, out _);
                }
            }

            return ValueTask.FromResult(removed);
        }
    }

    public ValueTask<Page<EventEnvelope>> QueryAsync(EventQuery query, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(query);

        List<EventEnvelope> snapshot = Snapshot(query.InstanceId);

        IEnumerable<EventEnvelope> filtered = snapshot.Where(e => e.Sequence > query.FromExclusive);
        if (query.ToInclusive is { } to)
        {
            filtered = filtered.Where(e => e.Sequence <= to);
        }
        if (query.Types is { Count: > 0 } types)
        {
            filtered = filtered.Where(e => types.Contains(e.EventType, StringComparer.Ordinal));
        }

        EventEnvelope[] ordered = filtered.OrderBy(e => e.Sequence).ToArray();
        EventEnvelope[] page = ordered.Take(Math.Clamp(query.Limit, 1, 1000)).ToArray();
        string? nextCursor = page.Length < ordered.Length ? page[^1].Sequence.ToString() : null;

        return ValueTask.FromResult(new Page<EventEnvelope>(page, ordered.Length, nextCursor));
    }

    public async IAsyncEnumerable<EventEnvelope> ReadAsync(
        string instanceId, long fromExclusive, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        foreach (EventEnvelope envelope in Snapshot(instanceId).Where(e => e.Sequence > fromExclusive).OrderBy(e => e.Sequence))
        {
            cancellationToken.ThrowIfCancellationRequested();
            yield return envelope;
        }

        await ValueTask.CompletedTask;
    }

    public ValueTask<long> MaxSequenceAsync(string instanceId, CancellationToken cancellationToken)
    {
        List<EventEnvelope> snapshot = Snapshot(instanceId);
        return ValueTask.FromResult(snapshot.Count == 0 ? 0 : snapshot.Max(e => e.Sequence));
    }

    private List<EventEnvelope> Snapshot(string instanceId)
    {
        lock (_sync)
        {
            return _events.TryGetValue(instanceId, out List<EventEnvelope>? list)
                ? [.. list.Where(e => TenantScope.Permits(e.TenantId))]
                : [];
        }
    }
}

public sealed class InMemoryLogStore : ILogStore
{
    private readonly ConcurrentDictionary<string, List<InstanceLogEntry>> _logs = new(StringComparer.Ordinal);
    private readonly object _sync = new();

    public ValueTask AppendAsync(InstanceLogEntry entry, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(entry);
        ScopeRules.RefuseForeign(entry.TenantId ?? TenantScope.CurrentTenant, "log entry");

        // An entry written without a tenant takes the scope's, so that it is isolated with its instance.
        entry = entry.TenantId is null && TenantScope.CurrentTenant is { } scoped ? entry with { TenantId = scoped } : entry;
        lock (_sync)
        {
            _logs.GetOrAdd(entry.InstanceId, _ => []).Add(entry);
        }
        return ValueTask.CompletedTask;
    }

    public ValueTask<IReadOnlyList<InstanceLogEntry>> QueryAsync(
        string instanceId, string? level, string? executorId, int limit, CancellationToken cancellationToken)
    {
        List<InstanceLogEntry> snapshot;
        lock (_sync)
        {
            snapshot = _logs.TryGetValue(instanceId, out List<InstanceLogEntry>? list) ? [.. list] : [];
        }

        IEnumerable<InstanceLogEntry> filtered = snapshot.Where(l => TenantScope.Permits(l.TenantId));
        if (level is { Length: > 0 })
        {
            filtered = filtered.Where(l => string.Equals(l.Level, level, StringComparison.OrdinalIgnoreCase));
        }
        if (executorId is { Length: > 0 })
        {
            filtered = filtered.Where(l => l.ExecutorId == executorId);
        }

        return ValueTask.FromResult<IReadOnlyList<InstanceLogEntry>>(
            filtered.OrderBy(l => l.LoggedAt).Take(Math.Clamp(limit, 1, 1000)).ToArray());
    }

    public ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
    {
        lock (_sync)
        {
            if (!_logs.TryGetValue(instanceId, out List<InstanceLogEntry>? list))
            {
                return ValueTask.FromResult(0);
            }

            int removed = list.RemoveAll(e => (e.TenantId is null || string.Equals(e.TenantId, tenantId, StringComparison.Ordinal))
                                              && TenantScope.Permits(e.TenantId));
            if (list.Count == 0)
            {
                _logs.TryRemove(instanceId, out _);
            }

            return ValueTask.FromResult(removed);
        }
    }

    public ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
    {
        lock (_sync)
        {
            int removed = 0;
            foreach ((string instanceId, List<InstanceLogEntry> list) in _logs.ToArray())
            {
                removed += list.RemoveAll(e => string.Equals(e.TenantId, tenantId, StringComparison.Ordinal));
                if (list.Count == 0)
                {
                    _logs.TryRemove(instanceId, out _);
                }
            }

            return ValueTask.FromResult(removed);
        }
    }
}

public sealed class InMemoryApprovalStore : IApprovalStore
{
    /// <summary>How long a sweeper's claim on an expired approval holds before another may take it.</summary>
    public static TimeSpan ClaimWindow { get; } = TimeSpan.FromMinutes(5);

    private readonly ConcurrentDictionary<string, ApprovalRequest> _approvals = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, List<ApprovalDecision>> _decisions = new(StringComparer.Ordinal);
    private readonly Dictionary<string, DateTimeOffset> _claimedUntil = new(StringComparer.Ordinal);
    private readonly object _sync = new();

    public ValueTask<ApprovalRequest> CreateAsync(ApprovalRequest request, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        ScopeRules.RefuseForeign(request.TenantId, "approval");

        lock (_sync)
        {
            // The in-memory analogue of the unique (instance, key) index: a second raise with the key
            // the instance already used returns the first approval and creates nothing.
            if (request.IdempotencyKey is { } key && _approvals.Values.FirstOrDefault(a =>
                    a.InstanceId == request.InstanceId && string.Equals(a.IdempotencyKey, key, StringComparison.Ordinal)) is { } existing)
            {
                return ValueTask.FromResult(existing);
            }

            if (!_approvals.TryAdd(request.ApprovalId, request))
            {
                throw new InvalidOperationException($"Approval '{request.ApprovalId}' already exists.");
            }
        }

        return ValueTask.FromResult(request);
    }

    public ValueTask<ApprovalRequest?> FindByIdempotencyKeyAsync(string instanceId, string idempotencyKey, CancellationToken cancellationToken)
        => ValueTask.FromResult(_approvals.Values.FirstOrDefault(a =>
            a.InstanceId == instanceId && string.Equals(a.IdempotencyKey, idempotencyKey, StringComparison.Ordinal)
            && TenantScope.Permits(a.TenantId)));

    public ValueTask<bool> TryEscalateAsync(
        string approvalId, IReadOnlyList<string> assignees, DateTimeOffset expiresAt, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(assignees);

        lock (_sync)
        {
            if (!_approvals.TryGetValue(approvalId, out ApprovalRequest? current)
                || !TenantScope.Permits(current.TenantId)
                || current.State != ApprovalState.Pending
                || current.EscalatedOnce)
            {
                return ValueTask.FromResult(false);
            }

            _approvals[approvalId] = current with { Assignees = assignees, ExpiresAt = expiresAt, EscalatedOnce = true };
            _claimedUntil.Remove(approvalId);
            return ValueTask.FromResult(true);
        }
    }

    public ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
        => ValueTask.FromResult(Delete(a => a.InstanceId == instanceId && string.Equals(a.TenantId, tenantId, StringComparison.Ordinal)));

    public ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => ValueTask.FromResult(Delete(a => string.Equals(a.TenantId, tenantId, StringComparison.Ordinal)));

    private int Delete(Func<ApprovalRequest, bool> match)
    {
        lock (_sync)
        {
            int removed = 0;
            foreach (ApprovalRequest approval in _approvals.Values.Where(match).Where(a => TenantScope.Permits(a.TenantId)).ToArray())
            {
                if (_approvals.TryRemove(approval.ApprovalId, out _))
                {
                    removed++;
                }

                if (_decisions.TryRemove(approval.ApprovalId, out List<ApprovalDecision>? votes))
                {
                    removed += votes.Count;
                }

                _claimedUntil.Remove(approval.ApprovalId);
            }

            return removed;
        }
    }

    public ValueTask<ApprovalRequest?> GetAsync(string approvalId, CancellationToken cancellationToken)
        => ValueTask.FromResult(_approvals.TryGetValue(approvalId, out ApprovalRequest? a) && TenantScope.Permits(a.TenantId) ? a : null);

    public ValueTask<IReadOnlyList<ApprovalRequest>> ListForInstanceAsync(string instanceId, CancellationToken cancellationToken)
        => ValueTask.FromResult<IReadOnlyList<ApprovalRequest>>(
            _approvals.Values.Where(a => a.InstanceId == instanceId && TenantScope.Permits(a.TenantId)).OrderBy(a => a.CreatedAt).ToArray());

    public ValueTask<IReadOnlyList<ApprovalRequest>> QueryPendingAsync(
        string? tenantId, IReadOnlyList<string>? assignees, int limit, CancellationToken cancellationToken)
    {
        IEnumerable<ApprovalRequest> results = _approvals.Values.Where(a => a.State == ApprovalState.Pending && TenantScope.Permits(a.TenantId));

        if (tenantId is { Length: > 0 })
        {
            results = results.Where(a => a.TenantId == tenantId);
        }
        if (assignees is { Count: > 0 })
        {
            results = results.Where(a => a.Assignees.Count == 0 || a.Assignees.Any(x => assignees.Contains(x, StringComparer.OrdinalIgnoreCase)));
        }

        // Expiring soonest first: the queue should surface what is about to time out.
        return ValueTask.FromResult<IReadOnlyList<ApprovalRequest>>(
            results.OrderBy(a => a.ExpiresAt).Take(Math.Clamp(limit, 1, 500)).ToArray());
    }

    public ValueTask<IReadOnlyList<ApprovalRequest>> ClaimExpiredAsync(
        DateTimeOffset now, int max, CancellationToken cancellationToken)
    {
        lock (_sync)
        {
            // Marked under the lock that selected them, so that a second sweeper does not process the
            // same approval. A claim lapses after the window, for a sweeper that died holding it.
            ApprovalRequest[] due = _approvals.Values
                .Where(a => a.State == ApprovalState.Pending && a.ExpiresAt <= now && TenantScope.Permits(a.TenantId))
                .Where(a => !_claimedUntil.TryGetValue(a.ApprovalId, out DateTimeOffset until) || until <= now)
                .OrderBy(a => a.ExpiresAt)
                .Take(Math.Max(0, max))
                .ToArray();

            foreach (ApprovalRequest approval in due)
            {
                _claimedUntil[approval.ApprovalId] = now + ClaimWindow;
            }

            return ValueTask.FromResult<IReadOnlyList<ApprovalRequest>>(due);
        }
    }

    public ValueTask<bool> TryRecordDecisionAsync(
        string approvalId, ApprovalDecision decision, ApprovalState? newState, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(decision);

        lock (_sync)
        {
            if (!_approvals.TryGetValue(approvalId, out ApprovalRequest? current) || current.State != ApprovalState.Pending
                || !TenantScope.Permits(current.TenantId))
            {
                return ValueTask.FromResult(false);
            }

            List<ApprovalDecision> votes = _decisions.GetOrAdd(approvalId, _ => []);
            if (votes.Any(v => string.Equals(v.DeciderId, decision.DeciderId, StringComparison.OrdinalIgnoreCase)))
            {
                return ValueTask.FromResult(false);   // one vote per decider
            }

            votes.Add(decision);

            if (newState is { } state)
            {
                _approvals[approvalId] = current with { State = state };
            }

            return ValueTask.FromResult(true);
        }
    }

    public ValueTask<IReadOnlyList<ApprovalDecision>> GetDecisionsAsync(string approvalId, CancellationToken cancellationToken)
    {
        lock (_sync)
        {
            bool visible = _approvals.TryGetValue(approvalId, out ApprovalRequest? approval) && TenantScope.Permits(approval.TenantId);
            return ValueTask.FromResult<IReadOnlyList<ApprovalDecision>>(
                visible && _decisions.TryGetValue(approvalId, out List<ApprovalDecision>? votes) ? [.. votes] : []);
        }
    }

    public ValueTask<bool> TrySetStateAsync(string approvalId, ApprovalState state, CancellationToken cancellationToken)
    {
        lock (_sync)
        {
            if (!_approvals.TryGetValue(approvalId, out ApprovalRequest? current) || !TenantScope.Permits(current.TenantId))
            {
                return ValueTask.FromResult(false);
            }

            _approvals[approvalId] = current with
            {
                State = state,
                EscalatedOnce = current.EscalatedOnce || state == ApprovalState.Pending
            };
            return ValueTask.FromResult(true);
        }
    }

    public ValueTask CancelForInstanceAsync(string instanceId, CancellationToken cancellationToken)
    {
        lock (_sync)
        {
            foreach (ApprovalRequest approval in _approvals.Values.Where(a =>
                         a.InstanceId == instanceId && a.State == ApprovalState.Pending && TenantScope.Permits(a.TenantId)).ToArray())
            {
                _approvals[approval.ApprovalId] = approval with { State = ApprovalState.Cancelled };
            }
        }
        return ValueTask.CompletedTask;
    }
}

public sealed class InMemoryGatePolicyStore : IGatePolicyStore
{
    private readonly ConcurrentDictionary<string, ApprovalGate> _policies = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, ApprovalGate> _overrides = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<string, string> _overrideTenants = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>Host-wide policies are stored under a scope no tenant id can collide with.</summary>
    private const string HostScope = " host";

    public ValueTask<ApprovalGate?> FindAsync(
        string? tenantId, string workflowName, string workflowVersion, string executorId, string? instanceId,
        CancellationToken cancellationToken)
    {
        // Per-instance override outranks every policy scope.
        if (instanceId is { Length: > 0 } && _overrides.TryGetValue($"{instanceId}|{executorId}", out ApprovalGate? instanceGate)
            && TenantScope.Permits(_overrideTenants.GetValueOrDefault(instanceId)))
        {
            return ValueTask.FromResult<ApprovalGate?>(instanceGate);
        }

        if (tenantId is { Length: > 0 } && TenantScope.Permits(tenantId) &&
            _policies.TryGetValue(Key(tenantId, workflowName, workflowVersion, executorId), out ApprovalGate? tenantGate))
        {
            return ValueTask.FromResult<ApprovalGate?>(tenantGate);
        }

        return ValueTask.FromResult(
            _policies.TryGetValue(Key(null, workflowName, workflowVersion, executorId), out ApprovalGate? gate) ? gate : null);
    }

    public ValueTask<IReadOnlyDictionary<string, ApprovalGate>> ListAsync(
        string? tenantId, string workflowName, string workflowVersion, CancellationToken cancellationToken)
    {
        if (tenantId is { Length: > 0 } && !TenantScope.Permits(tenantId))
        {
            return ValueTask.FromResult<IReadOnlyDictionary<string, ApprovalGate>>(new Dictionary<string, ApprovalGate>());
        }

        string prefix = ScopePrefix(tenantId, workflowName, workflowVersion);

        Dictionary<string, ApprovalGate> matches = _policies
            .Where(entry => entry.Key.StartsWith(prefix, StringComparison.OrdinalIgnoreCase))
            .ToDictionary(entry => entry.Key[prefix.Length..], entry => entry.Value, StringComparer.Ordinal);

        return ValueTask.FromResult<IReadOnlyDictionary<string, ApprovalGate>>(matches);
    }

    public ValueTask SetAsync(
        string? tenantId, string workflowName, string workflowVersion, string executorId, ApprovalGate gate,
        CancellationToken cancellationToken)
    {
        // A host-wide policy is written in the system scope only; a tenant's, in its own scope.
        ScopeRules.RefuseForeign(string.IsNullOrEmpty(tenantId) ? null : tenantId, "gate policy");
        _policies[Key(tenantId, workflowName, workflowVersion, executorId)] = gate;
        return ValueTask.CompletedTask;
    }

    public ValueTask<bool> RemoveAsync(
        string? tenantId, string workflowName, string workflowVersion, string executorId,
        CancellationToken cancellationToken)
        => ValueTask.FromResult(TenantScope.Permits(string.IsNullOrEmpty(tenantId) ? null : tenantId)
                                && _policies.TryRemove(Key(tenantId, workflowName, workflowVersion, executorId), out _));

    public ValueTask SetInstanceOverrideAsync(string instanceId, string executorId, ApprovalGate gate, CancellationToken cancellationToken)
    {
        _overrides[$"{instanceId}|{executorId}"] = gate;

        // Overrides are keyed by instance alone; the tenant they were written in is what erasing a
        // tenant finds them by.
        if (TenantScope.CurrentTenant is { } tenant)
        {
            _overrideTenants[instanceId] = tenant;
        }

        return ValueTask.CompletedTask;
    }

    public ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
    {
        int removed = 0;
        if (!TenantScope.Permits(_overrideTenants.GetValueOrDefault(instanceId) ?? tenantId))
        {
            return ValueTask.FromResult(0);
        }

        foreach (string key in _overrides.Keys.Where(k => k.StartsWith(instanceId + "|", StringComparison.OrdinalIgnoreCase)).ToArray())
        {
            if (_overrides.TryRemove(key, out _))
            {
                removed++;
            }
        }

        _overrideTenants.TryRemove(instanceId, out _);
        return ValueTask.FromResult(removed);
    }

    public async ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        if (!TenantScope.Permits(tenantId))
        {
            return 0;
        }

        int removed = 0;
        foreach (string key in _policies.Keys.Where(k => k.StartsWith(tenantId + "|", StringComparison.OrdinalIgnoreCase)).ToArray())
        {
            if (_policies.TryRemove(key, out _))
            {
                removed++;
            }
        }

        foreach ((string instanceId, string tenant) in _overrideTenants.ToArray())
        {
            if (string.Equals(tenant, tenantId, StringComparison.Ordinal))
            {
                removed += await DeleteForInstanceAsync(tenantId, instanceId, cancellationToken).ConfigureAwait(false);
            }
        }

        return removed;
    }

    private static string ScopePrefix(string? tenantId, string workflowName, string workflowVersion)
        => $"{(string.IsNullOrEmpty(tenantId) ? HostScope : tenantId)}|{workflowName}|{workflowVersion}|";

    private static string Key(string? tenantId, string workflowName, string workflowVersion, string executorId)
        => ScopePrefix(tenantId, workflowName, workflowVersion) + executorId;
}

public sealed class InMemoryBlobStore : IBlobStore
{
    private const string Scheme = "mem://";

    private readonly ConcurrentDictionary<string, (byte[] Content, string? TenantId)> _blobs = new(StringComparer.Ordinal);

    public int Count => _blobs.Count;

    public ValueTask<string> UploadAsync(string key, byte[] content, CancellationToken cancellationToken)
    {
        string uri = Scheme + key;
        _blobs[uri] = (content, TenantScope.CurrentTenant);
        return ValueTask.FromResult(uri);
    }

    public ValueTask<byte[]> DownloadAsync(string uri, CancellationToken cancellationToken)
        => _blobs.TryGetValue(uri, out (byte[] Content, string? TenantId) blob) && TenantScope.Permits(blob.TenantId)
            ? ValueTask.FromResult(blob.Content)
            : throw new KeyNotFoundException($"Blob '{uri}' not found.");

    public ValueTask DeleteAsync(string uri, CancellationToken cancellationToken)
    {
        if (_blobs.TryGetValue(uri, out (byte[] Content, string? TenantId) blob) && TenantScope.Permits(blob.TenantId))
        {
            _blobs.TryRemove(uri, out _);
        }

        return ValueTask.CompletedTask;
    }

    public ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
        => ValueTask.FromResult(Delete(entry =>
            entry.Key.StartsWith($"{Scheme}{instanceId}/", StringComparison.Ordinal)
            && (entry.Value.TenantId is null || string.Equals(entry.Value.TenantId, tenantId, StringComparison.Ordinal))));

    public ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => ValueTask.FromResult(Delete(entry => string.Equals(entry.Value.TenantId, tenantId, StringComparison.Ordinal)));

    private int Delete(Func<KeyValuePair<string, (byte[] Content, string? TenantId)>, bool> match)
        => _blobs.Where(match).Where(entry => TenantScope.Permits(entry.Value.TenantId)).ToArray().Count(entry => _blobs.TryRemove(entry.Key, out _));
}

public sealed class InMemoryAuditStore : IAuditStore
{
    private readonly List<AuditEntry> _entries = [];
    private readonly object _sync = new();

    public ValueTask WriteAsync(AuditEntry entry, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(entry);
        if (entry.TenantId is not null)
        {
            ScopeRules.RefuseForeign(entry.TenantId, "audit entry");
        }

        // An entry written without a tenant takes the scope's, as the durable stores' do.
        entry = entry.TenantId is null && TenantScope.CurrentTenant is { } scoped ? entry with { TenantId = scoped } : entry;

        lock (_sync)
        {
            _entries.Add(entry);
        }
        return ValueTask.CompletedTask;
    }

    public ValueTask<IReadOnlyList<AuditEntry>> QueryAsync(string? instanceId, int limit, CancellationToken cancellationToken)
    {
        lock (_sync)
        {
            IEnumerable<AuditEntry> results = _entries.Where(e => TenantScope.Permits(e.TenantId));
            if (instanceId is { Length: > 0 })
            {
                results = results.Where(e => e.InstanceId == instanceId);
            }
            return ValueTask.FromResult<IReadOnlyList<AuditEntry>>(
                results.OrderByDescending(e => e.OccurredAt).Take(Math.Clamp(limit, 1, 1000)).ToArray());
        }
    }

    public ValueTask<int> PurgeAsync(DateTimeOffset olderThan, int max, CancellationToken cancellationToken)
    {
        lock (_sync)
        {
            AuditEntry[] due = [.. _entries.Where(e => e.OccurredAt < olderThan).OrderBy(e => e.OccurredAt).Take(Math.Max(0, max))];
            foreach (AuditEntry entry in due)
            {
                _entries.Remove(entry);
            }

            return ValueTask.FromResult(due.Length);
        }
    }

    public ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
    {
        lock (_sync)
        {
            return ValueTask.FromResult(TenantScope.Permits(tenantId)
                ? _entries.RemoveAll(e => string.Equals(e.TenantId, tenantId, StringComparison.Ordinal))
                : 0);
        }
    }
}
