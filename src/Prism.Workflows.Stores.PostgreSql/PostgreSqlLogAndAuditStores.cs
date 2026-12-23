using System.Text.Json;
using Npgsql;
using NpgsqlTypes;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;

namespace Prism.Workflows.Stores.PostgreSql;

/// <summary>
/// Instance logs on PostgreSQL (table <c>prism_workflow.logs</c>). Moved from Prism-RAG's host plugin: oldest
/// first, entries logged in one instant in the order they were written, at most a thousand a query. An
/// entry written without a tenant takes the scope's, or else its instance's.
/// </summary>
public sealed class PostgreSqlLogStore(PostgreSqlWorkflowDatabase database) : ILogStore
{
    public async ValueTask AppendAsync(InstanceLogEntry entry, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(entry);
        await database.ExecuteAsync(
            """
            INSERT INTO prism_workflow.logs (instance_id, tenant_id, sequence, level, executor_id, superstep, message, exception_type, stack_trace, trace_id, logged_at)
            SELECT @instance, COALESCE(@tenant, (SELECT tenant_id FROM prism_workflow.instances WHERE instance_id = @instance)),
                   @sequence, @level, @executor, @superstep, @message, @type, @stack, @trace, @at
            """,
            cancellationToken,
            ("instance", entry.InstanceId), ("tenant", entry.TenantId ?? TenantScope.CurrentTenant), ("sequence", entry.Sequence), ("level", entry.Level),
            ("executor", entry.ExecutorId), ("superstep", entry.Superstep), ("message", entry.Message), ("type", entry.ExceptionType),
            ("stack", entry.StackTrace), ("trace", entry.TraceId), ("at", entry.LoggedAt)).ConfigureAwait(false);
    }

    public async ValueTask<IReadOnlyList<InstanceLogEntry>> QueryAsync(
        string instanceId, string? level, string? executorId, int limit, CancellationToken cancellationToken)
    {
        await using NpgsqlConnection connection = await database.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using NpgsqlCommand command = PostgreSqlWorkflowDatabase.Command(connection,
            """
            SELECT instance_id, sequence, level, executor_id, superstep, message, exception_type, stack_trace, trace_id, logged_at, tenant_id
            FROM prism_workflow.logs
            WHERE instance_id = @instance AND (@level IS NULL OR lower(level) = lower(@level)) AND (@executor IS NULL OR executor_id = @executor)
            ORDER BY logged_at, id
            LIMIT @limit
            """,
            ("instance", instanceId), ("level", string.IsNullOrEmpty(level) ? null : level),
            ("executor", string.IsNullOrEmpty(executorId) ? null : executorId), ("limit", Math.Clamp(limit, 1, 1000)));
        command.Parameters["level"].NpgsqlDbType = NpgsqlDbType.Text;
        command.Parameters["executor"].NpgsqlDbType = NpgsqlDbType.Text;
        return await PostgreSqlWorkflowDatabase.ReadAllAsync(command, r => new InstanceLogEntry
        {
            InstanceId = r.GetString(0),
            Sequence = r.GetInt64(1),
            Level = r.GetString(2),
            ExecutorId = r.Text(3),
            Superstep = r.IntOrNull(4),
            Message = r.GetString(5),
            ExceptionType = r.Text(6),
            StackTrace = r.Text(7),
            TraceId = r.Text(8),
            LoggedAt = r.At(9),
            TenantId = r.Text(10)
        }, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
        => await database.ExecuteAsync("DELETE FROM prism_workflow.logs WHERE instance_id = @instance AND (tenant_id = @tenant OR tenant_id IS NULL)",
            cancellationToken, ("instance", instanceId), ("tenant", tenantId)).ConfigureAwait(false);

    public async ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => await database.ExecuteAsync("DELETE FROM prism_workflow.logs WHERE tenant_id = @tenant", cancellationToken, ("tenant", tenantId)).ConfigureAwait(false);
}

/// <summary>
/// The audit trail on PostgreSQL (table <c>prism_workflow.audit</c>). Moved from Prism-RAG's host plugin:
/// newest first, the instance filtered before the limit. An entry written without a tenant takes the
/// scope's, or else its instance's.
/// </summary>
public sealed class PostgreSqlAuditStore(PostgreSqlWorkflowDatabase database) : IAuditStore
{
    public async ValueTask WriteAsync(AuditEntry entry, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(entry);
        await database.ExecuteAsync(
            """
            INSERT INTO prism_workflow.audit (instance_id, tenant_id, action, approval_id, actor_id, reason, detail, occurred_at)
            SELECT @instance, COALESCE(@tenant, (SELECT tenant_id FROM prism_workflow.instances WHERE instance_id = @instance)),
                   @action, @approval, @actor, @reason, @detail, @at
            """,
            cancellationToken,
            ("instance", entry.InstanceId), ("tenant", entry.TenantId ?? TenantScope.CurrentTenant), ("action", entry.Action),
            ("approval", entry.ApprovalId), ("actor", entry.ActorId), ("reason", entry.Reason), ("detail", entry.Detail), ("at", entry.OccurredAt))
            .ConfigureAwait(false);
    }

    public async ValueTask<IReadOnlyList<AuditEntry>> QueryAsync(string? instanceId, int limit, CancellationToken cancellationToken)
    {
        await using NpgsqlConnection connection = await database.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using NpgsqlCommand command = PostgreSqlWorkflowDatabase.Command(connection,
            """
            SELECT action, instance_id, approval_id, actor_id, reason, detail, occurred_at, tenant_id
            FROM prism_workflow.audit
            WHERE (@instance IS NULL OR instance_id = @instance)
            ORDER BY occurred_at DESC, id DESC
            LIMIT @limit
            """,
            ("instance", string.IsNullOrEmpty(instanceId) ? null : instanceId), ("limit", Math.Clamp(limit, 1, 1000)));
        command.Parameters["instance"].NpgsqlDbType = NpgsqlDbType.Text;
        return await PostgreSqlWorkflowDatabase.ReadAllAsync(command, r => new AuditEntry
        {
            Action = r.GetString(0),
            InstanceId = r.Text(1),
            ApprovalId = r.Text(2),
            ActorId = r.GetString(3),
            Reason = r.Text(4),
            Detail = r.Text(5),
            OccurredAt = r.At(6),
            TenantId = r.Text(7)
        }, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<int> PurgeAsync(DateTimeOffset olderThan, int max, CancellationToken cancellationToken)
        => max <= 0 ? 0 : await database.ExecuteAsync(
            "DELETE FROM prism_workflow.audit WHERE id IN (SELECT id FROM prism_workflow.audit WHERE occurred_at < @before ORDER BY occurred_at, id LIMIT @max)",
            cancellationToken, ("before", olderThan), ("max", max)).ConfigureAwait(false);

    public async ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => await database.ExecuteAsync("DELETE FROM prism_workflow.audit WHERE tenant_id = @tenant", cancellationToken, ("tenant", tenantId)).ConfigureAwait(false);
}

/// <summary>
/// Workflow audit records on PostgreSQL (tables <c>prism_workflow.audit_records</c> and
/// <c>prism_workflow.audit_record_entries</c>): one root for each instance, and entries that replace each
/// other by section and key, so that a retried step corrects its entry.
/// </summary>
public sealed class PostgreSqlAuditRecordStore(PostgreSqlWorkflowDatabase database) : IAuditRecordStore
{
    private const string RootColumns = "instance_id, tenant_id, workflow_name, workflow_version, root_kind, root_key, status, attributes_json, opened_utc, closed_utc";

    public async ValueTask UpsertRootAsync(AuditRecordRoot root, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(root);
        await database.ExecuteAsync(
            $"""
            INSERT INTO prism_workflow.audit_records ({RootColumns})
            VALUES (@instance, @tenant, @workflow, @version, @kind, @key, @status, @attributes, @opened, @closed)
            ON CONFLICT (instance_id) DO UPDATE SET
                workflow_name = EXCLUDED.workflow_name, workflow_version = EXCLUDED.workflow_version, root_kind = EXCLUDED.root_kind,
                root_key = EXCLUDED.root_key, status = EXCLUDED.status, attributes_json = EXCLUDED.attributes_json,
                opened_utc = EXCLUDED.opened_utc, closed_utc = EXCLUDED.closed_utc
            """,
            cancellationToken,
            ("instance", root.InstanceId), ("tenant", root.TenantId ?? TenantScope.CurrentTenant), ("workflow", root.WorkflowName),
            ("version", root.WorkflowVersion), ("kind", root.RootKind), ("key", root.RootKey), ("status", root.Status),
            ("attributes", root.AttributesJson), ("opened", root.OpenedUtc), ("closed", root.ClosedUtc)).ConfigureAwait(false);
    }

    public async ValueTask AppendAsync(AuditRecordEntry entry, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(entry);
        await database.ExecuteAsync(
            """
            INSERT INTO prism_workflow.audit_record_entries (instance_id, section_kind, entry_key, id, tenant_id, has_key, payload_json, sequence, recorded_utc)
            VALUES (@instance, @kind, @key, @id, @tenant, @hasKey, @payload, @sequence, @recorded)
            ON CONFLICT (instance_id, section_kind, entry_key) DO UPDATE SET
                id = EXCLUDED.id, has_key = EXCLUDED.has_key, payload_json = EXCLUDED.payload_json,
                sequence = EXCLUDED.sequence, recorded_utc = EXCLUDED.recorded_utc
            """,
            cancellationToken,
            ("instance", entry.InstanceId), ("kind", entry.SectionKind), ("key", entry.Key ?? string.Empty), ("id", entry.Id),
            ("tenant", entry.TenantId ?? TenantScope.CurrentTenant), ("hasKey", entry.Key is not null), ("payload", entry.PayloadJson),
            ("sequence", entry.Sequence), ("recorded", entry.RecordedUtc)).ConfigureAwait(false);
    }

    public async ValueTask<AuditRecordDocument?> GetAsync(string instanceId, CancellationToken cancellationToken)
    {
        List<AuditRecordRoot> roots = await database.QueryAsync($"SELECT {RootColumns} FROM prism_workflow.audit_records WHERE instance_id = @instance",
            MapRoot, cancellationToken, ("instance", instanceId)).ConfigureAwait(false);
        if (roots.Count == 0)
        {
            return null;
        }

        List<AuditRecordEntry> entries = await database.QueryAsync(
            """
            SELECT id, instance_id, tenant_id, section_kind, entry_key, has_key, payload_json, sequence, recorded_utc
            FROM prism_workflow.audit_record_entries WHERE instance_id = @instance ORDER BY sequence, recorded_utc
            """,
            r => new AuditRecordEntry
            {
                Id = r.GetGuid(0),
                InstanceId = r.GetString(1),
                TenantId = r.Text(2),
                SectionKind = r.GetString(3),
                Key = r.GetBoolean(5) ? r.GetString(4) : null,
                PayloadJson = r.GetString(6),
                Sequence = r.GetInt32(7),
                RecordedUtc = r.At(8)
            }, cancellationToken, ("instance", instanceId)).ConfigureAwait(false);
        return new AuditRecordDocument(roots[0], entries);
    }

    public async ValueTask<IReadOnlyList<AuditRecordRoot>> ListAsync(
        string workflowName, string? rootKey, string? status, int limit, CancellationToken cancellationToken)
    {
        await using NpgsqlConnection connection = await database.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using NpgsqlCommand command = PostgreSqlWorkflowDatabase.Command(connection,
            $"""
            SELECT {RootColumns} FROM prism_workflow.audit_records
            WHERE workflow_name = @workflow AND (@key IS NULL OR root_key = @key) AND (@status IS NULL OR lower(status) = lower(@status))
            ORDER BY opened_utc DESC, instance_id
            LIMIT @limit
            """,
            ("workflow", workflowName), ("key", rootKey), ("status", status), ("limit", Math.Max(1, limit)));
        command.Parameters["key"].NpgsqlDbType = NpgsqlDbType.Text;
        command.Parameters["status"].NpgsqlDbType = NpgsqlDbType.Text;
        return await PostgreSqlWorkflowDatabase.ReadAllAsync(command, MapRoot, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
    {
        await using NpgsqlConnection connection = await database.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using NpgsqlTransaction transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        int removed = 0;
        foreach (string table in new[] { "audit_record_entries", "audit_records" })
        {
            await using NpgsqlCommand delete = PostgreSqlWorkflowDatabase.Command(connection, transaction,
                $"DELETE FROM prism_workflow.{table} WHERE instance_id = @instance AND (tenant_id = @tenant OR tenant_id IS NULL)",
                ("instance", instanceId), ("tenant", tenantId));
            removed += await delete.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return removed;
    }

    public async ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
    {
        await using NpgsqlConnection connection = await database.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using NpgsqlTransaction transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        int removed = 0;
        foreach (string table in new[] { "audit_record_entries", "audit_records" })
        {
            await using NpgsqlCommand delete = PostgreSqlWorkflowDatabase.Command(connection, transaction,
                $"DELETE FROM prism_workflow.{table} WHERE tenant_id = @tenant", ("tenant", tenantId));
            removed += await delete.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return removed;
    }

    private static AuditRecordRoot MapRoot(NpgsqlDataReader r) => new()
    {
        InstanceId = r.GetString(0),
        TenantId = r.Text(1),
        WorkflowName = r.GetString(2),
        WorkflowVersion = r.GetString(3),
        RootKind = r.GetString(4),
        RootKey = r.GetString(5),
        Status = r.GetString(6),
        AttributesJson = r.GetString(7),
        OpenedUtc = r.At(8),
        ClosedUtc = r.AtOrNull(9)
    };
}
