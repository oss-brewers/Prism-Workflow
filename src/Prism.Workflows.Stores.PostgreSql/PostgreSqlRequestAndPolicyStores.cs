using System.Text.Json;
using Npgsql;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;

namespace Prism.Workflows.Stores.PostgreSql;

/// <summary>
/// Request-port requests on PostgreSQL (table <c>prism_workflow.requests</c>). Moved from Prism-RAG's host
/// plugin. A second raise keeps the first record; an answer is a compare-and-set on the pending state,
/// so of concurrent answers exactly one is accepted.
/// </summary>
public sealed class PostgreSqlExternalRequestStore(PostgreSqlWorkflowDatabase database) : IExternalRequestStore
{
    private const string Columns = "instance_id, request_id, tenant_id, port_id, request_json, response_type, state, response_json, answered_by, created_at, answered_at";

    public async ValueTask<ExternalRequestRecord> AddAsync(ExternalRequestRecord request, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        await database.ExecuteAsync(
            $"""
            INSERT INTO prism_workflow.requests ({Columns})
            VALUES (@instance, @request, @tenant, @port, @json, @type, @state, NULL, NULL, @created, NULL)
            ON CONFLICT (instance_id, request_id) DO NOTHING
            """,
            cancellationToken,
            ("instance", request.InstanceId), ("request", request.RequestId), ("tenant", request.TenantId), ("port", request.PortId),
            ("json", request.RequestJson), ("type", request.ResponseType), ("state", request.State.ToString()), ("created", request.CreatedAt)).ConfigureAwait(false);
        return await GetAsync(request.InstanceId, request.RequestId, cancellationToken).ConfigureAwait(false)
            ?? throw new InvalidOperationException($"Request '{request.RequestId}' of '{request.InstanceId}' could not be recorded.");
    }

    public async ValueTask<ExternalRequestRecord?> GetAsync(string instanceId, string requestId, CancellationToken cancellationToken)
        => (await ReadAsync("instance_id = @instance AND request_id = @request", cancellationToken, ("instance", instanceId), ("request", requestId))
            .ConfigureAwait(false)).SingleOrDefault();

    public async ValueTask<IReadOnlyList<ExternalRequestRecord>> ListForInstanceAsync(string instanceId, CancellationToken cancellationToken)
        => await ReadAsync("instance_id = @instance ORDER BY created_at, request_id", cancellationToken, ("instance", instanceId)).ConfigureAwait(false);

    public async ValueTask<bool> TryAnswerAsync(
        string instanceId, string requestId, string responseJson, string answeredBy, DateTimeOffset answeredAt, CancellationToken cancellationToken)
        => await database.ExecuteAsync(
            """
            UPDATE prism_workflow.requests SET state = 'Answered', response_json = @response, answered_by = @by, answered_at = @at
            WHERE instance_id = @instance AND request_id = @request AND state = 'Pending'
            """,
            cancellationToken, ("response", responseJson), ("by", answeredBy), ("at", answeredAt), ("instance", instanceId), ("request", requestId))
            .ConfigureAwait(false) > 0;

    public async ValueTask CancelForInstanceAsync(string instanceId, CancellationToken cancellationToken)
        => await database.ExecuteAsync("UPDATE prism_workflow.requests SET state = 'Cancelled' WHERE instance_id = @instance AND state = 'Pending'",
            cancellationToken, ("instance", instanceId)).ConfigureAwait(false);

    public async ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
        => await database.ExecuteAsync("DELETE FROM prism_workflow.requests WHERE instance_id = @instance AND tenant_id = @tenant",
            cancellationToken, ("instance", instanceId), ("tenant", tenantId)).ConfigureAwait(false);

    public async ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => await database.ExecuteAsync("DELETE FROM prism_workflow.requests WHERE tenant_id = @tenant", cancellationToken, ("tenant", tenantId)).ConfigureAwait(false);

    private Task<List<ExternalRequestRecord>> ReadAsync(string filter, CancellationToken cancellationToken, params (string Name, object? Value)[] parameters)
        => database.QueryAsync($"SELECT {Columns} FROM prism_workflow.requests WHERE {filter}", r => new ExternalRequestRecord
        {
            InstanceId = r.GetString(0),
            RequestId = r.GetString(1),
            TenantId = r.GetString(2),
            PortId = r.GetString(3),
            RequestJson = r.Text(4),
            ResponseType = r.Text(5),
            State = Enum.Parse<ExternalRequestState>(r.GetString(6)),
            ResponseJson = r.Text(7),
            AnsweredBy = r.Text(8),
            CreatedAt = r.At(9),
            AnsweredAt = r.AtOrNull(10)
        }, cancellationToken, parameters);
}

/// <summary>
/// Gate policies on PostgreSQL (table <c>prism_workflow.gate_policies</c>), keyed without regard to case by
/// tenant, workflow, version, instance and executor. Moved from Prism-RAG's host plugin. A host-wide policy
/// has the empty tenant and no instance, and every tenant reads it; it is written in the system scope only.
/// An instance override takes the tenant of the scope it is written in, or else the instance's.
/// Resolution order: the instance's override, the tenant's policy, the host-wide policy.
/// </summary>
public sealed class PostgreSqlGatePolicyStore(PostgreSqlWorkflowDatabase database) : IGatePolicyStore
{
    private const string ScopeFilter =
        "lower(tenant_id) = lower(@tenant) AND lower(workflow_name) = lower(@name) AND lower(workflow_version) = lower(@version) AND instance_id = ''";

    public async ValueTask<ApprovalGate?> FindAsync(
        string? tenantId, string workflowName, string workflowVersion, string executorId, string? instanceId, CancellationToken cancellationToken)
    {
        if (instanceId is { Length: > 0 }
            && await ReadAsync("lower(instance_id) = lower(@instance) AND lower(executor_id) = lower(@executor)", cancellationToken,
                ("instance", instanceId), ("executor", executorId)).ConfigureAwait(false) is [var (_, overridden), ..])
        {
            return overridden;
        }

        if (tenantId is { Length: > 0 } && !Tenancy.IsAllTenants(tenantId)
            && await ReadAsync(ScopeFilter + " AND lower(executor_id) = lower(@executor)", cancellationToken,
                Scope(tenantId, workflowName, workflowVersion, ("executor", executorId))).ConfigureAwait(false) is [var (_, tenantGate), ..])
        {
            return tenantGate;
        }

        return await ReadAsync(ScopeFilter + " AND lower(executor_id) = lower(@executor)", cancellationToken,
            Scope(null, workflowName, workflowVersion, ("executor", executorId))).ConfigureAwait(false) is [var (_, gate), ..] ? gate : null;
    }

    public async ValueTask<IReadOnlyDictionary<string, ApprovalGate>> ListAsync(
        string? tenantId, string workflowName, string workflowVersion, CancellationToken cancellationToken)
        => (await ReadAsync(ScopeFilter, cancellationToken, Scope(tenantId, workflowName, workflowVersion)).ConfigureAwait(false))
            .ToDictionary(policy => policy.ExecutorId, policy => policy.Gate, StringComparer.Ordinal);

    public async ValueTask SetAsync(
        string? tenantId, string workflowName, string workflowVersion, string executorId, ApprovalGate gate, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(gate);
        await database.ExecuteAsync(
            """
            INSERT INTO prism_workflow.gate_policies (tenant_id, workflow_name, workflow_version, instance_id, executor_id, gate_json)
            VALUES (@tenant, @name, @version, '', @executor, @gate)
            ON CONFLICT (lower(tenant_id), lower(workflow_name), lower(workflow_version), lower(instance_id), lower(executor_id))
            DO UPDATE SET gate_json = EXCLUDED.gate_json
            """,
            cancellationToken, ("tenant", Normalize(tenantId)), ("name", workflowName), ("version", workflowVersion), ("executor", executorId),
            ("gate", JsonSerializer.Serialize(gate))).ConfigureAwait(false);
    }

    public async ValueTask<bool> RemoveAsync(string? tenantId, string workflowName, string workflowVersion, string executorId, CancellationToken cancellationToken)
        => await database.ExecuteAsync($"DELETE FROM prism_workflow.gate_policies WHERE {ScopeFilter} AND lower(executor_id) = lower(@executor)",
            cancellationToken, Scope(tenantId, workflowName, workflowVersion, ("executor", executorId))).ConfigureAwait(false) > 0;

    public async ValueTask SetInstanceOverrideAsync(string instanceId, string executorId, ApprovalGate gate, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(gate);

        // The override belongs to the instance's tenant, so that it is isolated with the instance.
        await database.ExecuteAsync(
            """
            INSERT INTO prism_workflow.gate_policies (tenant_id, workflow_name, workflow_version, instance_id, executor_id, gate_json)
            VALUES (COALESCE(@scoped, (SELECT tenant_id FROM prism_workflow.instances WHERE instance_id = @instance), ''), '', '', @instance, @executor, @gate)
            ON CONFLICT (lower(tenant_id), lower(workflow_name), lower(workflow_version), lower(instance_id), lower(executor_id))
            DO UPDATE SET gate_json = EXCLUDED.gate_json
            """,
            cancellationToken, ("scoped", TenantScope.CurrentTenant), ("instance", instanceId), ("executor", executorId),
            ("gate", JsonSerializer.Serialize(gate))).ConfigureAwait(false);
    }

    public async ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
        => await database.ExecuteAsync(
            "DELETE FROM prism_workflow.gate_policies WHERE lower(instance_id) = lower(@instance) AND (tenant_id = @tenant OR tenant_id = '')",
            cancellationToken, ("instance", instanceId), ("tenant", tenantId)).ConfigureAwait(false);

    public async ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        return await database.ExecuteAsync("DELETE FROM prism_workflow.gate_policies WHERE tenant_id = @tenant",
            cancellationToken, ("tenant", tenantId)).ConfigureAwait(false);
    }

    private static string Normalize(string? tenantId) => Tenancy.Normalize(tenantId) ?? string.Empty;

    private static (string, object?)[] Scope(string? tenantId, string workflowName, string workflowVersion, params (string, object?)[] more)
        => [("tenant", Normalize(tenantId)), ("name", workflowName), ("version", workflowVersion), .. more];

    private Task<List<(string ExecutorId, ApprovalGate Gate)>> ReadAsync(string filter, CancellationToken cancellationToken, params (string Name, object? Value)[] parameters)
        => database.QueryAsync($"SELECT executor_id, gate_json FROM prism_workflow.gate_policies WHERE {filter}",
            r => (r.GetString(0), JsonSerializer.Deserialize<ApprovalGate>(r.GetString(1))!), cancellationToken, parameters);
}
