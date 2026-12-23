using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Prism.Workflows.Api;

public enum ErasureResultKind
{
    /// <summary>Everything the stores held of it is gone.</summary>
    Erased,

    /// <summary>No such instance for this caller: never existed, already erased, or another tenant's.</summary>
    NotFound,

    /// <summary>The instance is running on a replica; erase it once it has parked or ended.</summary>
    Running,

    /// <summary>A registered store does not implement erasure; nothing after it was deleted.</summary>
    Unsupported
}

/// <param name="Removed">Rows removed, by store.</param>
public sealed record ErasureResult(ErasureResultKind Kind, IReadOnlyDictionary<string, int> Removed, string? Detail = null)
{
    public bool IsSuccess => Kind == ErasureResultKind.Erased;

    public int Total => Removed.Values.Sum();
}

/// <summary>Erasure on request: the records of one instance, or of one tenant, from every store.</summary>
public interface IInstanceEraser
{
    /// <summary>
    /// Erases one instance. Refuses one that is running, cancels one that is parked, deletes from every
    /// store in a fixed order with the instance row last, and returns what was removed. If it fails
    /// half-way, running it again completes it.
    /// </summary>
    /// <param name="tenantId">The caller's tenant, or null in the system scope.</param>
    /// <param name="actorId">Who asked, for the audit record.</param>
    Task<ErasureResult> EraseInstanceAsync(string instanceId, string? tenantId, string actorId, CancellationToken cancellationToken);

    /// <summary>
    /// Erases a tenant: every instance, then everything else of it in every store — gate policies,
    /// subscriptions, cache entries, blobs, checkpoints and its audit entries. Running instances are
    /// cancelled first.
    /// </summary>
    Task<ErasureResult> EraseTenantAsync(string tenantId, string actorId, CancellationToken cancellationToken);
}

/// <summary>
/// The erasure service. The audit trail is not erased with an instance: an erasure writes one audit
/// record and deletes none, and entries leave by their own retention. Erasing a tenant offboards it, and
/// its audit entries go with it; the record of that erasure is written in the system scope.
/// </summary>
public sealed class InstanceEraser : IInstanceEraser
{
    private readonly IServiceProvider _services;
    private readonly IInstanceStore _instances;
    private readonly TimeProvider _clock;
    private readonly ILogger _logger;

    public InstanceEraser(IServiceProvider services, IInstanceStore instances, TimeProvider? clock = null, ILogger<InstanceEraser>? logger = null)
    {
        _services = services;
        _instances = instances;
        _clock = clock ?? TimeProvider.System;
        _logger = (ILogger?)logger ?? NullLogger.Instance;
    }

    public async Task<ErasureResult> EraseInstanceAsync(string instanceId, string? tenantId, string actorId, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(instanceId);
        ArgumentException.ThrowIfNullOrWhiteSpace(actorId);

        using IDisposable callerScope = TenantScope.BeginIfTenant(tenantId);
        WorkflowInstance? instance = await _instances.GetAsync(instanceId, cancellationToken).ConfigureAwait(false);
        if (instance is null || (tenantId is not null && !string.Equals(instance.TenantId, tenantId, StringComparison.Ordinal)))
        {
            return new ErasureResult(ErasureResultKind.NotFound, new Dictionary<string, int>());
        }

        using IDisposable instanceScope = TenantScope.Begin(instance.TenantId);
        DateTimeOffset now = _clock.GetUtcNow();
        if (instance.Status == InstanceStatus.Running && instance.LeaseExpiresAt is { } lease && lease > now)
        {
            return new ErasureResult(ErasureResultKind.Running, new Dictionary<string, int>(),
                $"Instance '{instanceId}' is running on '{instance.LeaseOwner}'. Cancel or suspend it, or wait for it to park.");
        }

        if (!instance.Status.IsTerminal())
        {
            // A parked instance is cancelled first, so that nothing wakes it while it is being erased.
            await _services.GetRequiredService<IInstanceControl>()
                .CancelAsync(instanceId, "Erased on request.", null, instance.TenantId, cancellationToken).ConfigureAwait(false);
        }

        var removed = new Dictionary<string, int>(StringComparer.Ordinal);
        try
        {
            await DeleteInstanceRecordsAsync(instance.TenantId, instanceId, removed, cancellationToken).ConfigureAwait(false);
        }
        catch (NotSupportedException ex)
        {
            _logger.LogError(ex, "Erasure of instance {InstanceId} stopped at a store that does not implement it.", instanceId);
            return new ErasureResult(ErasureResultKind.Unsupported, removed, ex.Message);
        }

        await AuditAsync(new AuditEntry
        {
            Action = "instance.erased",
            InstanceId = instanceId,
            TenantId = instance.TenantId,
            ActorId = actorId,
            Detail = Describe(removed),
            OccurredAt = _clock.GetUtcNow()
        }, cancellationToken).ConfigureAwait(false);

        return new ErasureResult(ErasureResultKind.Erased, removed);
    }

    public async Task<ErasureResult> EraseTenantAsync(string tenantId, string actorId, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        ArgumentException.ThrowIfNullOrWhiteSpace(actorId);
        if (!Tenancy.CanOwnInstance(tenantId))
        {
            throw new ArgumentException($"'{tenantId}' is the all-tenants scope, not a tenant.", nameof(tenantId));
        }

        var removed = new Dictionary<string, int>(StringComparer.Ordinal);
        using (TenantScope.Begin(tenantId))
        {
            try
            {
                await EraseInstancesOfAsync(tenantId, actorId, removed, cancellationToken).ConfigureAwait(false);

                // Then everything of the tenant that no instance led to, and whatever an instance
                // erased above left behind.
                await Sweep<IGatePolicyStore>("gatePolicies", s => s.DeleteForTenantAsync(tenantId, cancellationToken), removed).ConfigureAwait(false);
                await Sweep<IDomainEventSubscriptionStore>("subscriptions", s => s.DeleteForTenantAsync(tenantId, cancellationToken), removed).ConfigureAwait(false);
                await Sweep<IExternalRequestStore>("requests", s => s.DeleteForTenantAsync(tenantId, cancellationToken), removed).ConfigureAwait(false);
                await Sweep<IApprovalStore>("approvals", s => s.DeleteForTenantAsync(tenantId, cancellationToken), removed).ConfigureAwait(false);
                await Sweep<ILogStore>("logs", s => s.DeleteForTenantAsync(tenantId, cancellationToken), removed).ConfigureAwait(false);
                await Sweep<IEventStore>("events", s => s.DeleteForTenantAsync(tenantId, cancellationToken), removed).ConfigureAwait(false);
                await Sweep<IAuditRecordStore>("auditRecords", s => s.DeleteForTenantAsync(tenantId, cancellationToken), removed).ConfigureAwait(false);
                await Sweep<ICheckpointMaintenance>("checkpoints", s => s.DeleteForTenantAsync(tenantId, cancellationToken), removed).ConfigureAwait(false);
                await Sweep<IBlobStore>("blobs", s => s.DeleteForTenantAsync(tenantId, cancellationToken), removed).ConfigureAwait(false);
                await Sweep<ICacheStore>("cache", s => s.RemoveForTenantAsync(tenantId, cancellationToken), removed).ConfigureAwait(false);
                await Sweep<IAuditStore>("audit", s => s.DeleteForTenantAsync(tenantId, cancellationToken), removed).ConfigureAwait(false);
                await Sweep<IInstanceStore>("instances", s => s.DeleteForTenantAsync(tenantId, cancellationToken), removed).ConfigureAwait(false);
            }
            catch (NotSupportedException ex)
            {
                _logger.LogError(ex, "Erasure of tenant {TenantId} stopped at a store that does not implement it.", tenantId);
                return new ErasureResult(ErasureResultKind.Unsupported, removed, ex.Message);
            }
        }

        // The record that the tenant was erased outlives the tenant, so it belongs to none.
        using (TenantScope.BeginSystem("erasure: record of a tenant's erasure"))
        {
            await AuditAsync(new AuditEntry
            {
                Action = "tenant.erased",
                TenantId = null,
                ActorId = actorId,
                Reason = "Erased on request.",
                Detail = $"tenant={tenantId}; {Describe(removed)}",
                OccurredAt = _clock.GetUtcNow()
            }, cancellationToken).ConfigureAwait(false);
        }

        return new ErasureResult(ErasureResultKind.Erased, removed);
    }

    private async Task EraseInstancesOfAsync(string tenantId, string actorId, Dictionary<string, int> removed, CancellationToken cancellationToken)
    {
        const int pageSize = 100;
        int skipped = 0;

        while (true)
        {
            Page<WorkflowInstance> page = await _instances.QueryAsync(
                new InstanceQuery { TenantId = tenantId, Limit = pageSize, Offset = skipped }, cancellationToken).ConfigureAwait(false);
            if (page.Items.Count == 0)
            {
                return;
            }

            foreach (WorkflowInstance instance in page.Items)
            {
                if (!instance.Status.IsTerminal())
                {
                    // Running ones too: offboarding a tenant does not wait for its work.
                    await _services.GetRequiredService<IInstanceControl>()
                        .CancelAsync(instance.InstanceId, "Tenant erased on request.", null, tenantId, cancellationToken).ConfigureAwait(false);
                }

                ErasureResult erased = await EraseInstanceAsync(instance.InstanceId, tenantId, actorId, cancellationToken).ConfigureAwait(false);
                foreach ((string store, int count) in erased.Removed)
                {
                    removed[store] = removed.GetValueOrDefault(store) + count;
                }

                if (erased.Kind == ErasureResultKind.Unsupported)
                {
                    throw new NotSupportedException(erased.Detail);
                }

                if (erased.Kind != ErasureResultKind.Erased)
                {
                    skipped++;   // left for the sweep below; keeps the loop moving
                }
            }

            if (page.Items.Count < pageSize)
            {
                return;
            }
        }
    }

    /// <summary>The fixed order: what points at the instance first, the instance row last.</summary>
    private async Task DeleteInstanceRecordsAsync(string tenantId, string instanceId, Dictionary<string, int> removed, CancellationToken cancellationToken)
    {
        await Sweep<IDomainEventSubscriptionStore>("subscriptions", s => s.DeleteForInstanceAsync(tenantId, instanceId, cancellationToken), removed).ConfigureAwait(false);
        await Sweep<IExternalRequestStore>("requests", s => s.DeleteForInstanceAsync(tenantId, instanceId, cancellationToken), removed).ConfigureAwait(false);
        await Sweep<IApprovalStore>("approvals", s => s.DeleteForInstanceAsync(tenantId, instanceId, cancellationToken), removed).ConfigureAwait(false);
        await Sweep<IGatePolicyStore>("gatePolicies", s => s.DeleteForInstanceAsync(tenantId, instanceId, cancellationToken), removed).ConfigureAwait(false);
        await Sweep<ILogStore>("logs", s => s.DeleteForInstanceAsync(tenantId, instanceId, cancellationToken), removed).ConfigureAwait(false);
        await Sweep<IEventStore>("events", s => s.DeleteForInstanceAsync(tenantId, instanceId, cancellationToken), removed).ConfigureAwait(false);
        await Sweep<IAuditRecordStore>("auditRecords", s => s.DeleteForInstanceAsync(tenantId, instanceId, cancellationToken), removed).ConfigureAwait(false);
        await Sweep<ICheckpointMaintenance>("checkpoints", s => s.DeleteForInstanceAsync(tenantId, instanceId, cancellationToken), removed).ConfigureAwait(false);
        await Sweep<IBlobStore>("blobs", s => s.DeleteForInstanceAsync(tenantId, instanceId, cancellationToken), removed).ConfigureAwait(false);
        await Sweep<IInstanceStore>("instances", s => s.DeleteForInstanceAsync(tenantId, instanceId, cancellationToken), removed).ConfigureAwait(false);
    }

    /// <summary>A store that is not registered holds nothing; one that cannot erase stops the erasure.</summary>
    private async Task Sweep<TStore>(string name, Func<TStore, ValueTask<int>> delete, Dictionary<string, int> removed)
        where TStore : class
    {
        if (_services.GetService<TStore>() is not { } store)
        {
            return;
        }

        int count = await delete(store).ConfigureAwait(false);
        removed[name] = removed.GetValueOrDefault(name) + count;
    }

    private async ValueTask AuditAsync(AuditEntry entry, CancellationToken cancellationToken)
    {
        if (_services.GetService<IAuditStore>() is not { } audit)
        {
            return;
        }

        try
        {
            await audit.WriteAsync(entry, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // The erasure has happened; failing it now would invite a second one that finds nothing.
            _logger.LogError(ex, "The audit record of erasure {Action} could not be written.", entry.Action);
        }
    }

    private static string Describe(IReadOnlyDictionary<string, int> removed)
        => string.Join(", ", removed.Where(r => r.Value > 0).Select(r => $"{r.Key}={r.Value}"));
}
