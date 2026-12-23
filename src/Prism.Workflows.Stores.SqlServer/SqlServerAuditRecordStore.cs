using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Prism.Workflows.Abstractions;

namespace Prism.Workflows.Stores.SqlServer;

/// <summary>
/// Workflow audit records on SQL Server, in the JSON-row table every other SQL Server store uses: one row for
/// each instance's root, and one for each entry, keyed by instance, section and key so that a retried step
/// replaces its entry. With it the reference host keeps audit records in the configured database (FL-8).
/// </summary>
public sealed class SqlServerAuditRecordStore(IDbContextFactory<PrismDbContext> factory) : IAuditRecordStore
{
    private const string RootKind = "audit-record";
    private const string EntryKind = "audit-record-entry";

    public async ValueTask UpsertRootAsync(AuditRecordRoot root, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(root);
        root = root.TenantId is null && TenantScope.CurrentTenant is { } scoped ? root with { TenantId = scoped } : root;
        await UpsertAsync(RootKind, root.InstanceId, JsonSerializer.Serialize(root), root.OpenedUtc, cancellationToken);
    }

    public async ValueTask AppendAsync(AuditRecordEntry entry, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(entry);
        entry = entry.TenantId is null && TenantScope.CurrentTenant is { } scoped ? entry with { TenantId = scoped } : entry;
        await UpsertAsync(EntryKind, EntryKey(entry.InstanceId, entry.SectionKind, entry.Key), JsonSerializer.Serialize(entry), entry.RecordedUtc,
            cancellationToken);
    }

    public async ValueTask<AuditRecordDocument?> GetAsync(string instanceId, CancellationToken cancellationToken)
    {
        await using PrismDbContext db = await factory.CreateDbContextAsync(cancellationToken);
        string? root = await db.JsonRows.AsNoTracking().Where(row => row.Kind == RootKind && row.Key == instanceId)
            .Select(row => row.Payload).SingleOrDefaultAsync(cancellationToken);
        if (root is null)
        {
            return null;
        }

        string prefix = instanceId + "\u001f";
        List<string> entries = await db.JsonRows.AsNoTracking().Where(row => row.Kind == EntryKind && row.Key.StartsWith(prefix))
            .Select(row => row.Payload).ToListAsync(cancellationToken);
        return new AuditRecordDocument(
            JsonSerializer.Deserialize<AuditRecordRoot>(root)!,
            [.. entries.Select(e => JsonSerializer.Deserialize<AuditRecordEntry>(e)!).OrderBy(e => e.Sequence).ThenBy(e => e.RecordedUtc)]);
    }

    public async ValueTask<IReadOnlyList<AuditRecordRoot>> ListAsync(
        string workflowName, string? rootKey, string? status, int limit, CancellationToken cancellationToken)
    {
        await using PrismDbContext db = await factory.CreateDbContextAsync(cancellationToken);

        // The workflow is filtered in the database, before the limit; key and status after, on the narrowed rows.
        List<string> payloads = await db.JsonRows
            .FromSql($"SELECT * FROM [PrismJsonRows] WHERE [Kind] = N'audit-record' AND JSON_VALUE([Payload], '$.WorkflowName') = {workflowName}")
            .AsNoTracking().Select(row => row.Payload).ToListAsync(cancellationToken);
        return
        [
            .. payloads.Select(p => JsonSerializer.Deserialize<AuditRecordRoot>(p)!)
                .Where(r => rootKey is null || string.Equals(r.RootKey, rootKey, StringComparison.Ordinal))
                .Where(r => status is null || string.Equals(r.Status, status, StringComparison.OrdinalIgnoreCase))
                .OrderByDescending(r => r.OpenedUtc)
                .Take(Math.Max(1, limit))
        ];
    }

    public async ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
    {
        await using PrismDbContext db = await factory.CreateDbContextAsync(cancellationToken);
        int removed = await JsonRowErasure.DeleteByPrefixAsync(db, EntryKind, instanceId + "\u001f", tenantId, "$.TenantId", cancellationToken);
        removed += await db.Database.ExecuteSqlAsync($"""
            DELETE FROM [PrismJsonRows] WHERE [Kind] = N'audit-record' AND [Key] = {instanceId}
              AND (JSON_VALUE([Payload], '$.TenantId') = {tenantId} OR JSON_VALUE([Payload], '$.TenantId') IS NULL)
            """, cancellationToken);
        return removed;
    }

    public async ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
    {
        await using PrismDbContext db = await factory.CreateDbContextAsync(cancellationToken);
        int removed = await JsonRowErasure.DeleteByTenantAsync(db, EntryKind, tenantId, "$.TenantId", cancellationToken);
        removed += await JsonRowErasure.DeleteByTenantAsync(db, RootKind, tenantId, "$.TenantId", cancellationToken);
        return removed;
    }

    // A unit separator between the parts: it never occurs in an instance id, a section kind or a key a workflow writes.
    private static string EntryKey(string instanceId, string sectionKind, string? key) => $"{instanceId}\u001f{sectionKind}\u001f{key ?? string.Empty}";

    private async Task UpsertAsync(string kind, string key, string payload, DateTimeOffset at, CancellationToken cancellationToken)
    {
        for (int attempt = 1; ; attempt++)
        {
            await using PrismDbContext db = await factory.CreateDbContextAsync(cancellationToken);
            JsonRow? row = await db.JsonRows.SingleOrDefaultAsync(item => item.Kind == kind && item.Key == key, cancellationToken);
            if (row is null)
            {
                db.JsonRows.Add(new JsonRow { Kind = kind, Key = key, Payload = payload, UpdatedAt = at });
            }
            else
            {
                row.Payload = payload;
                row.UpdatedAt = at;
            }

            try
            {
                await db.SaveChangesAsync(cancellationToken);
                return;
            }
            catch (DbUpdateException) when (attempt < 16)
            {
                // A concurrent writer added or changed the row first; read it again and write over it.
            }
        }
    }
}
