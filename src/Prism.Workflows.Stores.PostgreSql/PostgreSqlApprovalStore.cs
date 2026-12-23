using System.Text.Json;
using Npgsql;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;

namespace Prism.Workflows.Stores.PostgreSql;

/// <summary>
/// Approvals on PostgreSQL (tables <c>prism_workflow.approvals</c> and <c>prism_workflow.approval_decisions</c>).
/// Moved from Prism-RAG's host plugin. The record is kept whole as JSON, and what is queried — state,
/// tenant, instance, expiry, assignees, the claim and the idempotency key — as real columns with indexes,
/// so no query filters in memory. A vote is recorded under a lock on its approval; an expired approval is
/// claimed under a row lock with <c>SKIP LOCKED</c> and marked for a claim window (N6); a raise with a
/// used key returns the first approval (N17).
/// </summary>
public sealed class PostgreSqlApprovalStore(PostgreSqlWorkflowDatabase database) : IApprovalStore
{
    public async ValueTask<ApprovalRequest> CreateAsync(ApprovalRequest request, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        try
        {
            List<string> inserted = await database.QueryAsync(
                """
                INSERT INTO prism_workflow.approvals (approval_id, instance_id, tenant_id, executor_id, state, created_at, expires_at,
                    idempotency_key, escalated_once, assignees, request_json)
                VALUES (@id, @instance, @tenant, @executor, @state, @created, @expires, @key, @escalated, @assignees, @json)
                ON CONFLICT (instance_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
                RETURNING request_json
                """,
                r => r.GetString(0), cancellationToken,
                ("id", request.ApprovalId), ("instance", request.InstanceId), ("tenant", request.TenantId), ("executor", request.ExecutorId),
                ("state", request.State.ToString()), ("created", request.CreatedAt), ("expires", request.ExpiresAt),
                ("key", request.IdempotencyKey), ("escalated", request.EscalatedOnce), ("assignees", Lower(request.Assignees)),
                ("json", JsonSerializer.Serialize(request))).ConfigureAwait(false);

            if (inserted.Count == 1)
            {
                return request;
            }
        }
        catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.UniqueViolation)
        {
            throw new InvalidOperationException($"Approval '{request.ApprovalId}' already exists.", exception);
        }

        // The key was taken: by an earlier raise, or by the winner of a concurrent one, whose insert the
        // conflict waited for, so it is visible to this next statement.
        return await FindByIdempotencyKeyAsync(request.InstanceId, request.IdempotencyKey!, cancellationToken).ConfigureAwait(false)
            ?? throw new InvalidOperationException($"Approval '{request.ApprovalId}' collided on key '{request.IdempotencyKey}', and the holder of the key cannot be read.");
    }

    public async ValueTask<ApprovalRequest?> FindByIdempotencyKeyAsync(string instanceId, string idempotencyKey, CancellationToken cancellationToken)
        => (await RequestsAsync("instance_id = @instance AND idempotency_key = @key", null, null, cancellationToken,
            ("instance", instanceId), ("key", idempotencyKey)).ConfigureAwait(false)).SingleOrDefault();

    public async ValueTask<ApprovalRequest?> GetAsync(string approvalId, CancellationToken cancellationToken)
        => (await RequestsAsync("approval_id = @id", null, null, cancellationToken, ("id", approvalId)).ConfigureAwait(false)).SingleOrDefault();

    public async ValueTask<IReadOnlyList<ApprovalRequest>> ListForInstanceAsync(string instanceId, CancellationToken cancellationToken)
        => await RequestsAsync("instance_id = @instance", "created_at, approval_id", null, cancellationToken, ("instance", instanceId)).ConfigureAwait(false);

    public async ValueTask<IReadOnlyList<ApprovalRequest>> QueryPendingAsync(
        string? tenantId, IReadOnlyList<string>? assignees, int limit, CancellationToken cancellationToken)
    {
        var filters = new List<string> { "state = 'Pending'" };
        var parameters = new List<(string, object?)>();
        if (tenantId is { Length: > 0 })
        {
            filters.Add("tenant_id = @tenant");
            parameters.Add(("tenant", tenantId));
        }

        if (assignees is { Count: > 0 })
        {
            // An approval with no assignee is anyone's; one with assignees is found by any of them, through the GIN index.
            filters.Add("(assignees = '{}' OR assignees && @assignees)");
            parameters.Add(("assignees", Lower(assignees)));
        }

        return await RequestsAsync(string.Join(" AND ", filters), "expires_at, approval_id", Math.Clamp(limit, 1, 500), cancellationToken, [.. parameters])
            .ConfigureAwait(false);
    }

    public async ValueTask<IReadOnlyList<ApprovalRequest>> ClaimExpiredAsync(DateTimeOffset now, int max, CancellationToken cancellationToken)
    {
        if (max <= 0)
        {
            return [];
        }

        List<ApprovalRequest> claimed = await database.QueryAsync(
            """
            WITH due AS (
                SELECT approval_id FROM prism_workflow.approvals
                WHERE state = 'Pending' AND expires_at <= @now AND (claimed_until IS NULL OR claimed_until <= @now)
                ORDER BY expires_at, approval_id
                LIMIT @max
                FOR UPDATE SKIP LOCKED)
            UPDATE prism_workflow.approvals a SET claimed_until = @until
            FROM due WHERE a.approval_id = due.approval_id
            RETURNING a.request_json
            """,
            r => JsonSerializer.Deserialize<ApprovalRequest>(r.GetString(0))!, cancellationToken,
            ("now", now), ("max", max), ("until", now + database.Options.ApprovalClaimWindow)).ConfigureAwait(false);
        return [.. claimed.OrderBy(a => a.ExpiresAt).ThenBy(a => a.ApprovalId, StringComparer.Ordinal)];
    }

    public async ValueTask<bool> TryRecordDecisionAsync(string approvalId, ApprovalDecision decision, ApprovalState? newState, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(decision);
        await using NpgsqlConnection connection = await database.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using NpgsqlTransaction transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);

        ApprovalRequest? current = await LockAsync(connection, transaction, approvalId, cancellationToken).ConfigureAwait(false);
        if (current is not { State: ApprovalState.Pending })
        {
            return false;
        }

        await using (NpgsqlCommand vote = PostgreSqlWorkflowDatabase.Command(connection, transaction,
            """
            INSERT INTO prism_workflow.approval_decisions (approval_id, decider_key, tenant_id, decision_json)
            VALUES (@id, @decider, @tenant, @json)
            ON CONFLICT (approval_id, decider_key) DO NOTHING
            """,
            ("id", approvalId), ("decider", decision.DeciderId.ToUpperInvariant()), ("tenant", current.TenantId), ("json", JsonSerializer.Serialize(decision))))
        {
            if (await vote.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) == 0)
            {
                return false;
            }
        }

        if (newState is { } state)
        {
            await WriteAsync(connection, transaction, current with { State = state }, clearClaim: false, cancellationToken).ConfigureAwait(false);
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return true;
    }

    public async ValueTask<IReadOnlyList<ApprovalDecision>> GetDecisionsAsync(string approvalId, CancellationToken cancellationToken)
        => await database.QueryAsync(
            "SELECT decision_json FROM prism_workflow.approval_decisions WHERE approval_id = @id ORDER BY position",
            r => JsonSerializer.Deserialize<ApprovalDecision>(r.GetString(0))!, cancellationToken, ("id", approvalId)).ConfigureAwait(false);

    public async ValueTask<bool> TrySetStateAsync(string approvalId, ApprovalState state, CancellationToken cancellationToken)
        => await ChangeAsync(approvalId,
            current => current with { State = state, EscalatedOnce = current.EscalatedOnce || state == ApprovalState.Pending },
            clearClaim: false, cancellationToken).ConfigureAwait(false);

    public async ValueTask<bool> TryEscalateAsync(
        string approvalId, IReadOnlyList<string> assignees, DateTimeOffset expiresAt, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(assignees);
        return await ChangeAsync(approvalId,
            current => current is { State: ApprovalState.Pending, EscalatedOnce: false }
                ? current with { Assignees = [.. assignees], ExpiresAt = expiresAt, EscalatedOnce = true }
                : null,
            clearClaim: true, cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask CancelForInstanceAsync(string instanceId, CancellationToken cancellationToken)
    {
        foreach (ApprovalRequest request in await ListForInstanceAsync(instanceId, cancellationToken).ConfigureAwait(false))
        {
            if (request.State == ApprovalState.Pending)
            {
                // Pending ones only, checked again under the lock: one decided meanwhile keeps its decision.
                await ChangeAsync(request.ApprovalId,
                    current => current.State == ApprovalState.Pending ? current with { State = ApprovalState.Cancelled } : null,
                    clearClaim: false, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    public ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
        => DeleteAsync("instance_id = @instance AND tenant_id = @tenant", cancellationToken, ("instance", instanceId), ("tenant", tenantId));

    public ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => DeleteAsync("tenant_id = @tenant", cancellationToken, ("tenant", tenantId));

    private async ValueTask<int> DeleteAsync(string filter, CancellationToken cancellationToken, params (string, object?)[] parameters)
    {
        await using NpgsqlConnection connection = await database.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using NpgsqlTransaction transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        int removed;
        await using (NpgsqlCommand votes = PostgreSqlWorkflowDatabase.Command(connection, transaction,
            $"DELETE FROM prism_workflow.approval_decisions WHERE approval_id IN (SELECT approval_id FROM prism_workflow.approvals WHERE {filter})", parameters))
        {
            removed = await votes.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await using (NpgsqlCommand approvals = PostgreSqlWorkflowDatabase.Command(connection, transaction,
            $"DELETE FROM prism_workflow.approvals WHERE {filter}", parameters))
        {
            removed += await approvals.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return removed;
    }

    private async Task<bool> ChangeAsync(
        string approvalId, Func<ApprovalRequest, ApprovalRequest?> change, bool clearClaim, CancellationToken cancellationToken)
    {
        await using NpgsqlConnection connection = await database.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using NpgsqlTransaction transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        if (await LockAsync(connection, transaction, approvalId, cancellationToken).ConfigureAwait(false) is not { } current
            || change(current) is not { } changed)
        {
            return false;
        }

        await WriteAsync(connection, transaction, changed, clearClaim, cancellationToken).ConfigureAwait(false);
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return true;
    }

    private static async Task<ApprovalRequest?> LockAsync(NpgsqlConnection connection, NpgsqlTransaction transaction, string approvalId, CancellationToken cancellationToken)
    {
        await using NpgsqlCommand read = PostgreSqlWorkflowDatabase.Command(connection, transaction,
            "SELECT request_json FROM prism_workflow.approvals WHERE approval_id = @id FOR UPDATE", ("id", approvalId));
        return await read.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is string json
            ? JsonSerializer.Deserialize<ApprovalRequest>(json)
            : null;
    }

    private static async Task WriteAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, ApprovalRequest request, bool clearClaim, CancellationToken cancellationToken)
    {
        await using NpgsqlCommand write = PostgreSqlWorkflowDatabase.Command(connection, transaction,
            $"""
            UPDATE prism_workflow.approvals
            SET state = @state, expires_at = @expires, escalated_once = @escalated, assignees = @assignees, request_json = @json
                {(clearClaim ? ", claimed_until = NULL" : string.Empty)}
            WHERE approval_id = @id
            """,
            ("state", request.State.ToString()), ("expires", request.ExpiresAt), ("escalated", request.EscalatedOnce),
            ("assignees", Lower(request.Assignees)), ("json", JsonSerializer.Serialize(request)), ("id", request.ApprovalId));
        await write.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private Task<List<ApprovalRequest>> RequestsAsync(
        string filter, string? order, int? limit, CancellationToken cancellationToken, params (string Name, object? Value)[] parameters)
        => database.QueryAsync(
            $"SELECT request_json FROM prism_workflow.approvals WHERE {filter}{(order is null ? string.Empty : " ORDER BY " + order)}{(limit is null ? string.Empty : $" LIMIT {limit.Value}")}",
            r => JsonSerializer.Deserialize<ApprovalRequest>(r.GetString(0))!, cancellationToken, parameters);

    private static string[] Lower(IReadOnlyList<string> values) => [.. values.Select(v => v.ToLowerInvariant())];
}
