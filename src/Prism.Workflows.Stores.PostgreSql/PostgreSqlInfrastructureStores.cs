using System.Text.Json;
using Microsoft.Agents.AI.Workflows;
using Microsoft.Agents.AI.Workflows.Checkpointing;
using Npgsql;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Api;
using Prism.Workflows.Core;

namespace Prism.Workflows.Stores.PostgreSql;

/// <summary>
/// Blobs on PostgreSQL (table <c>prism_workflow.blobs</c>). A blob takes the tenant of the scope it is
/// uploaded in, and the instance its key begins with, which is what erasure deletes by.
/// </summary>
public sealed class PostgreSqlBlobStore(PostgreSqlWorkflowDatabase database, TimeProvider clock) : IBlobStore
{
    private const string Scheme = "pg://";

    public async ValueTask<string> UploadAsync(string key, byte[] content, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        ArgumentNullException.ThrowIfNull(content);
        string uri = Scheme + key;
        int slash = key.IndexOf('/', StringComparison.Ordinal);
        await database.ExecuteAsync(
            """
            INSERT INTO prism_workflow.blobs (uri, instance_id, tenant_id, content, created_at)
            VALUES (@uri, @instance, @tenant, @content, @now)
            ON CONFLICT (uri) DO UPDATE SET content = EXCLUDED.content, created_at = EXCLUDED.created_at
            """,
            cancellationToken, ("uri", uri), ("instance", slash > 0 ? key[..slash] : null), ("tenant", TenantScope.CurrentTenant),
            ("content", content), ("now", clock.GetUtcNow())).ConfigureAwait(false);
        return uri;
    }

    public async ValueTask<byte[]> DownloadAsync(string uri, CancellationToken cancellationToken)
        => await database.ScalarAsync("SELECT content FROM prism_workflow.blobs WHERE uri = @uri", cancellationToken, ("uri", uri)).ConfigureAwait(false) as byte[]
           ?? throw new KeyNotFoundException($"Blob '{uri}' not found.");

    public async ValueTask DeleteAsync(string uri, CancellationToken cancellationToken)
        => await database.ExecuteAsync("DELETE FROM prism_workflow.blobs WHERE uri = @uri", cancellationToken, ("uri", uri)).ConfigureAwait(false);

    public async ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
        => await database.ExecuteAsync("DELETE FROM prism_workflow.blobs WHERE instance_id = @instance AND (tenant_id = @tenant OR tenant_id IS NULL)",
            cancellationToken, ("instance", instanceId), ("tenant", tenantId)).ConfigureAwait(false);

    public async ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => await database.ExecuteAsync("DELETE FROM prism_workflow.blobs WHERE tenant_id = @tenant", cancellationToken, ("tenant", tenantId)).ConfigureAwait(false);
}

/// <summary>
/// Checkpoints on PostgreSQL (table <c>prism_workflow.checkpoints</c>), inline as <c>bytea</c> with the
/// parent's id: PostgreSQL holds a large payload without a separate overflow store. The index is in
/// commit order, kept total by an identity column, and the last element is the resume point. A
/// checkpoint takes the tenant of the scope it is written in.
/// </summary>
public sealed class PostgreSqlCheckpointStore(PostgreSqlWorkflowDatabase database, TimeProvider clock)
    : ICheckpointStore<JsonElement>, ICheckpointMaintenance
{
    public async ValueTask<CheckpointInfo> CreateCheckpointAsync(string sessionId, JsonElement value, CheckpointInfo? parent = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(sessionId);
        string checkpointId = IdGenerator.NewId();
        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(value);
        await database.ExecuteAsync(
            """
            INSERT INTO prism_workflow.checkpoints (session_id, checkpoint_id, tenant_id, parent_checkpoint_id, payload, size_bytes, committed_at)
            VALUES (@session, @id, @tenant, @parent, @payload, @size, @now)
            """,
            CancellationToken.None, ("session", sessionId), ("id", checkpointId), ("tenant", TenantScope.CurrentTenant),
            ("parent", parent?.CheckpointId), ("payload", bytes), ("size", bytes.Length), ("now", clock.GetUtcNow())).ConfigureAwait(false);
        return new CheckpointInfo(sessionId, checkpointId);
    }

    public async ValueTask<IEnumerable<CheckpointInfo>> RetrieveIndexAsync(string sessionId, CheckpointInfo? withParent = null)
        => await database.QueryAsync(
            $"SELECT checkpoint_id FROM prism_workflow.checkpoints WHERE session_id = @session{(withParent is null ? string.Empty : " AND parent_checkpoint_id = @parent")} ORDER BY position",
            r => new CheckpointInfo(sessionId, r.GetString(0)), CancellationToken.None,
            withParent is null ? [("session", sessionId)] : [("session", sessionId), ("parent", withParent.CheckpointId)]).ConfigureAwait(false);

    public async ValueTask<JsonElement> RetrieveCheckpointAsync(string sessionId, CheckpointInfo key)
    {
        ArgumentNullException.ThrowIfNull(key);
        byte[] bytes = await database.ScalarAsync("SELECT payload FROM prism_workflow.checkpoints WHERE session_id = @session AND checkpoint_id = @id",
                CancellationToken.None, ("session", sessionId), ("id", key.CheckpointId)).ConfigureAwait(false) as byte[]
            ?? throw new KeyNotFoundException($"Checkpoint '{key.CheckpointId}' not found for session '{sessionId}'.");
        return JsonSerializer.Deserialize<JsonElement>(bytes);
    }

    public async ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
        => await database.ExecuteAsync("DELETE FROM prism_workflow.checkpoints WHERE session_id = @session AND (tenant_id = @tenant OR tenant_id IS NULL)",
            cancellationToken, ("session", instanceId), ("tenant", tenantId)).ConfigureAwait(false);

    public async ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => await database.ExecuteAsync("DELETE FROM prism_workflow.checkpoints WHERE tenant_id = @tenant", cancellationToken, ("tenant", tenantId))
            .ConfigureAwait(false);

    /// <summary>Checkpoint metadata for the control plane, oldest first.</summary>
    public Task<List<(string CheckpointId, int SizeBytes, DateTimeOffset CommittedAt)>> DescribeAsync(string sessionId, CancellationToken cancellationToken)
        => database.QueryAsync("SELECT checkpoint_id, size_bytes, committed_at FROM prism_workflow.checkpoints WHERE session_id = @session ORDER BY position",
            r => (r.GetString(0), r.GetInt32(1), r.At(2)), cancellationToken, ("session", sessionId));
}

/// <summary>The checkpoint describer the control plane reads, over <see cref="PostgreSqlCheckpointStore"/>.</summary>
/// <remarks>The interface is synchronous; the queries are short, and ASP.NET Core has no synchronisation context to deadlock on.</remarks>
public sealed class PostgreSqlCheckpointDescriber(PostgreSqlCheckpointStore store) : ICheckpointDescriber
{
    public bool Exists(string sessionId, string checkpointId)
        => Describe(sessionId).Any(c => string.Equals(c.CheckpointId, checkpointId, StringComparison.Ordinal));

    public IReadOnlyList<(string CheckpointId, int SizeBytes, DateTimeOffset CommittedAt)> Describe(string sessionId)
        => store.DescribeAsync(sessionId, CancellationToken.None).GetAwaiter().GetResult();
}

/// <summary>
/// The cache on PostgreSQL (table <c>prism_workflow.cache</c>): values as JSON, with an expiry read against
/// the store's clock. An entry written in a tenant's scope is that tenant's; one written in the system
/// scope is shared.
/// </summary>
public sealed class PostgreSqlCacheStore(PostgreSqlWorkflowDatabase database, TimeProvider clock) : ICacheStore
{
    public async ValueTask<T?> GetAsync<T>(string key, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        List<(string? Json, DateTimeOffset? ExpiresAt)> rows = await database.QueryAsync(
            "SELECT value_json, expires_at FROM prism_workflow.cache WHERE key = @key",
            r => (r.Text(0), r.AtOrNull(1)), cancellationToken, ("key", key)).ConfigureAwait(false);
        if (rows is not [var row])
        {
            return default;
        }

        if (row.ExpiresAt is { } expiry && expiry <= clock.GetUtcNow())
        {
            await database.ExecuteAsync("DELETE FROM prism_workflow.cache WHERE key = @key AND expires_at <= @now", cancellationToken,
                ("key", key), ("now", clock.GetUtcNow())).ConfigureAwait(false);
            return default;
        }

        return row.Json is null ? default : JsonSerializer.Deserialize<T>(row.Json);
    }

    public async ValueTask SetAsync<T>(string key, T value, TimeSpan? ttl, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(key);
        await database.ExecuteAsync(
            """
            INSERT INTO prism_workflow.cache (key, tenant_id, value_json, expires_at) VALUES (@key, @tenant, @json, @expires)
            ON CONFLICT (key) DO UPDATE SET value_json = EXCLUDED.value_json, expires_at = EXCLUDED.expires_at
            """,
            cancellationToken, ("key", key), ("tenant", TenantScope.CurrentTenant), ("json", JsonSerializer.Serialize(value)),
            ("expires", ttl is { } t ? clock.GetUtcNow() + t : null)).ConfigureAwait(false);
    }

    public async ValueTask<bool> RemoveAsync(string key, CancellationToken cancellationToken)
        => await database.ExecuteAsync("DELETE FROM prism_workflow.cache WHERE key = @key", cancellationToken, ("key", key)).ConfigureAwait(false) > 0;

    public async ValueTask<T> GetOrCreateAsync<T>(string key, Func<CancellationToken, ValueTask<T>> factory, TimeSpan? ttl, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(factory);
        if (await GetAsync<T>(key, cancellationToken).ConfigureAwait(false) is { } hit)
        {
            return hit;
        }

        T created = await factory(cancellationToken).ConfigureAwait(false);
        await SetAsync(key, created, ttl, cancellationToken).ConfigureAwait(false);
        return created;
    }

    public async ValueTask<int> RemoveForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => await database.ExecuteAsync("DELETE FROM prism_workflow.cache WHERE tenant_id = @tenant", cancellationToken, ("tenant", tenantId)).ConfigureAwait(false);
}
