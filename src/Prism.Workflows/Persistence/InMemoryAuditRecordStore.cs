using System.Collections.Concurrent;
using Prism.Workflows.Abstractions;

namespace Prism.Workflows.Persistence;

/// <summary>
/// Default <see cref="IAuditRecordStore"/> so a host runs with no storage configured. Records live
/// for the life of the process — deployments that need the audit trail to survive a restart replace
/// this with a durable store.
/// </summary>
public sealed class InMemoryAuditRecordStore : IAuditRecordStore
{
    private readonly ConcurrentDictionary<string, AuditRecordRoot> _roots = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, AuditRecordEntry>> _entries =
        new(StringComparer.Ordinal);

    public ValueTask UpsertRootAsync(AuditRecordRoot root, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(root);
        ScopeRules.RefuseForeign(root.TenantId ?? TenantScope.CurrentTenant, "audit record");
        root = root.TenantId is null && TenantScope.CurrentTenant is { } scoped ? root with { TenantId = scoped } : root;
        if (_roots.TryGetValue(root.InstanceId, out AuditRecordRoot? existing) && !TenantScope.Permits(existing.TenantId))
        {
            throw new InvalidOperationException($"The audit record of '{root.InstanceId}' belongs to another tenant.");
        }

        _roots[root.InstanceId] = root;
        return ValueTask.CompletedTask;
    }

    public ValueTask AppendAsync(AuditRecordEntry entry, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(entry);
        ScopeRules.RefuseForeign(entry.TenantId ?? TenantScope.CurrentTenant, "audit record entry");
        entry = entry.TenantId is null && TenantScope.CurrentTenant is { } scoped ? entry with { TenantId = scoped } : entry;

        ConcurrentDictionary<string, AuditRecordEntry> forInstance =
            _entries.GetOrAdd(entry.InstanceId, _ => new ConcurrentDictionary<string, AuditRecordEntry>(StringComparer.Ordinal));

        forInstance[EntryKey(entry.SectionKind, entry.Key)] = entry;
        return ValueTask.CompletedTask;
    }

    public ValueTask<AuditRecordDocument?> GetAsync(string instanceId, CancellationToken cancellationToken)
    {
        if (!_roots.TryGetValue(instanceId, out AuditRecordRoot? root) || !TenantScope.Permits(root.TenantId))
        {
            return ValueTask.FromResult<AuditRecordDocument?>(null);
        }

        IReadOnlyList<AuditRecordEntry> entries = _entries.TryGetValue(instanceId, out var forInstance)
            ? [.. forInstance.Values.OrderBy(e => e.Sequence)]
            : [];

        return ValueTask.FromResult<AuditRecordDocument?>(new AuditRecordDocument(root, entries));
    }

    public ValueTask<IReadOnlyList<AuditRecordRoot>> ListAsync(
        string workflowName, string? rootKey, string? status, int limit, CancellationToken cancellationToken)
    {
        IReadOnlyList<AuditRecordRoot> results =
        [
            .. _roots.Values
                .Where(r => string.Equals(r.WorkflowName, workflowName, StringComparison.Ordinal) && TenantScope.Permits(r.TenantId))
                .Where(r => rootKey is null || string.Equals(r.RootKey, rootKey, StringComparison.Ordinal))
                .Where(r => status is null || string.Equals(r.Status, status, StringComparison.OrdinalIgnoreCase))
                .OrderByDescending(r => r.OpenedUtc)
                .Take(Math.Max(1, limit))
        ];

        return ValueTask.FromResult(results);
    }

    public ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
    {
        int removed = 0;
        if (_roots.TryGetValue(instanceId, out AuditRecordRoot? existing) && !TenantScope.Permits(existing.TenantId))
        {
            return ValueTask.FromResult(0);
        }

        if (_roots.TryGetValue(instanceId, out AuditRecordRoot? root)
            && (root.TenantId is null || string.Equals(root.TenantId, tenantId, StringComparison.Ordinal))
            && _roots.TryRemove(instanceId, out _))
        {
            removed++;
        }

        if (_entries.TryGetValue(instanceId, out ConcurrentDictionary<string, AuditRecordEntry>? present)
            && present.Values.All(e => e.TenantId is null || string.Equals(e.TenantId, tenantId, StringComparison.Ordinal))
            && _entries.TryRemove(instanceId, out ConcurrentDictionary<string, AuditRecordEntry>? entries))
        {
            removed += entries.Count;
        }

        return ValueTask.FromResult(removed);
    }

    public async ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
    {
        if (!TenantScope.Permits(tenantId))
        {
            return 0;
        }

        int removed = 0;
        foreach (AuditRecordRoot root in _roots.Values.Where(r => string.Equals(r.TenantId, tenantId, StringComparison.Ordinal)).ToArray())
        {
            removed += await DeleteForInstanceAsync(tenantId, root.InstanceId, cancellationToken).ConfigureAwait(false);
        }

        // Entries whose root was never written still carry their tenant.
        foreach ((string instanceId, ConcurrentDictionary<string, AuditRecordEntry> entries) in _entries.ToArray())
        {
            if (entries.Values.Any(e => string.Equals(e.TenantId, tenantId, StringComparison.Ordinal))
                && _entries.TryRemove(instanceId, out ConcurrentDictionary<string, AuditRecordEntry>? removedEntries))
            {
                removed += removedEntries.Count;
            }
        }

        return removed;
    }

    private static string EntryKey(string sectionKind, string? key) => $"{sectionKind}{key ?? string.Empty}";
}
