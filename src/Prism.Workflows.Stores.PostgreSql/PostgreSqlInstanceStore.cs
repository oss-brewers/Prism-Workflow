using System.Globalization;
using System.Text;
using Npgsql;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;

namespace Prism.Workflows.Stores.PostgreSql;

/// <summary>
/// Instances on PostgreSQL (table <c>prism_workflow.instances</c>). Moved from Prism-RAG's host plugin. A
/// transition is a compare-and-set on the status; a claim takes claimable rows with
/// <c>FOR UPDATE SKIP LOCKED</c>, so two claimers never take one instance; a lease is renewed and released
/// only by its owner; a terminal status is final unless the operator's revive asks otherwise. Every write
/// that moves the status keeps the active time: a spell in <c>Running</c> starts when the status enters
/// it and is added to <c>active_duration</c> when it leaves.
/// </summary>
public sealed class PostgreSqlInstanceStore(PostgreSqlWorkflowDatabase database, TimeProvider clock) : IInstanceStore
{
    private const string Columns = """
        instance_id, tenant_id, workflow_name, workflow_version, status, context_json, result_json, terminal_reason,
        attempt_count, max_attempts, next_retry_at, latest_checkpoint_id, lease_owner, lease_expires_at, correlation_id,
        idempotency_key, rerun_of_instance_id, cancellation_requested, created_at, started_at, completed_at, updated_at, version,
        initiator_id, max_lifetime, active_duration, running_since
        """;

    private const string Terminal = "('Completed', 'Failed', 'DeadStopped', 'Cancelled')";

    // Claims with a limit for each tenant are serialised, so that two replicas counting at once cannot
    // both take the tenant's last place.
    private const long LimitedClaimLock = 0x7072_6973_6d63_6c6d; // "prismclm"

    public async ValueTask<WorkflowInstance> CreateAsync(CreateInstanceRequest request, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        DateTimeOffset now = clock.GetUtcNow();
        try
        {
            return (await database.QueryAsync(
                $"""
                INSERT INTO prism_workflow.instances (instance_id, tenant_id, workflow_name, workflow_version, status, context_json, correlation_id,
                    idempotency_key, rerun_of_instance_id, max_attempts, initiator_id, max_lifetime, created_at, updated_at, version)
                VALUES (@id, @tenant, @name, @version, 'Pending', @context, @correlation, @key, @rerun, @attempts, @initiator, @lifetime, @now, @now, 1)
                RETURNING {Columns}
                """,
                Map, cancellationToken,
                ("id", request.InstanceId), ("tenant", request.TenantId), ("name", request.WorkflowName), ("version", request.WorkflowVersion),
                ("context", request.ContextJson), ("correlation", request.CorrelationId), ("key", request.IdempotencyKey),
                ("rerun", request.RerunOfInstanceId), ("attempts", request.MaxAttempts), ("initiator", request.InitiatorId),
                ("lifetime", request.MaxLifetime), ("now", now)).ConfigureAwait(false)).Single();
        }
        catch (PostgresException exception) when (exception.SqlState == PostgresErrorCodes.UniqueViolation)
        {
            throw new InvalidOperationException(
                $"Instance '{request.InstanceId}' already exists, or tenant '{request.TenantId}' already has an instance with idempotency key '{request.IdempotencyKey}'.",
                exception);
        }
    }

    public async ValueTask<WorkflowInstance?> GetAsync(string instanceId, CancellationToken cancellationToken)
        => (await database.QueryAsync($"SELECT {Columns} FROM prism_workflow.instances WHERE instance_id = @id", Map, cancellationToken,
            ("id", instanceId)).ConfigureAwait(false)).SingleOrDefault();

    public async ValueTask<WorkflowInstance?> FindByIdempotencyKeyAsync(string tenantId, string idempotencyKey, CancellationToken cancellationToken)
        => (await database.QueryAsync($"SELECT {Columns} FROM prism_workflow.instances WHERE tenant_id = @tenant AND idempotency_key = @key",
            Map, cancellationToken, ("tenant", tenantId), ("key", idempotencyKey)).ConfigureAwait(false)).SingleOrDefault();

    public async ValueTask<Page<WorkflowInstance>> QueryAsync(InstanceQuery query, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(query);
        var filters = new List<string>();
        var parameters = new List<(string, object?)>();
        void Filter(string clause, string name, object value)
        {
            filters.Add(clause);
            parameters.Add((name, value));
        }

        if (query.TenantId is { Length: > 0 } tenant) Filter("tenant_id = @tenant", "tenant", tenant);
        if (query.Statuses is { Count: > 0 } statuses) Filter("status = ANY(@statuses)", "statuses", statuses.Select(s => s.ToString()).ToArray());
        if (query.WorkflowName is { Length: > 0 } name) Filter("lower(workflow_name) = lower(@name)", "name", name);
        if (query.WorkflowVersion is { Length: > 0 } version) Filter("lower(workflow_version) = lower(@version)", "version", version);
        if (query.CorrelationId is { Length: > 0 } correlation) Filter("correlation_id = @correlation", "correlation", correlation);
        if (query.CreatedAfter is { } after) Filter("created_at >= @after", "after", after);
        if (query.CreatedBefore is { } before) Filter("created_at <= @before", "before", before);

        string where = filters.Count == 0 ? string.Empty : "WHERE " + string.Join(" AND ", filters);
        await using NpgsqlConnection connection = await database.OpenAsync(cancellationToken).ConfigureAwait(false);

        long total;
        await using (NpgsqlCommand count = PostgreSqlWorkflowDatabase.Command(connection, $"SELECT count(*) FROM prism_workflow.instances {where}", [.. parameters]))
        {
            total = Convert.ToInt64(await count.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture);
        }

        parameters.Add(("offset", Math.Max(0, query.Offset)));
        parameters.Add(("limit", Math.Max(0, query.Limit)));
        await using NpgsqlCommand page = PostgreSqlWorkflowDatabase.Command(connection,
            $"SELECT {Columns} FROM prism_workflow.instances {where} ORDER BY created_at DESC, instance_id OFFSET @offset LIMIT @limit", [.. parameters]);
        return new Page<WorkflowInstance>(await PostgreSqlWorkflowDatabase.ReadAllAsync(page, Map, cancellationToken).ConfigureAwait(false), (int)total);
    }

    public async ValueTask<bool> TryTransitionAsync(
        string instanceId, InstanceStatus from, InstanceStatus to, Action<InstanceMutation>? mutate, CancellationToken cancellationToken)
    {
        var mutation = new InstanceMutation { Status = to };
        mutate?.Invoke(mutation);
        (string set, List<(string, object?)> parameters) = SetClause(mutation, clock.GetUtcNow());
        parameters.Add(("id", instanceId));
        parameters.Add(("from", from.ToString()));
        return await database.ExecuteAsync(
            $"UPDATE prism_workflow.instances SET {set} WHERE instance_id = @id AND status = @from AND status NOT IN {Terminal}",
            cancellationToken, [.. parameters]).ConfigureAwait(false) > 0;
    }

    public async ValueTask<bool> UpdateAsync(string instanceId, Action<InstanceMutation> mutate, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(mutate);
        var mutation = new InstanceMutation();
        mutate(mutation);
        (string set, List<(string, object?)> parameters) = SetClause(mutation, clock.GetUtcNow());
        parameters.Add(("id", instanceId));
        string guard = string.Empty;

        // Terminal states are final: a late writer may not move one, unless the operator's revive asks to.
        if (mutation.Status is { } target && !mutation.AllowTerminalTransition)
        {
            guard = $" AND (status NOT IN {Terminal} OR status = @target)";
            parameters.Add(("target", target.ToString()));
        }

        return await database.ExecuteAsync($"UPDATE prism_workflow.instances SET {set} WHERE instance_id = @id{guard}",
            cancellationToken, [.. parameters]).ConfigureAwait(false) > 0;
    }

    public ValueTask<IReadOnlyList<WorkflowInstance>> ClaimAsync(
        string replicaId, int max, TimeSpan leaseDuration, DateTimeOffset now, CancellationToken cancellationToken)
        => ClaimAsync(replicaId, max, leaseDuration, now, new InstanceClaimOptions(), cancellationToken);

    public async ValueTask<IReadOnlyList<WorkflowInstance>> ClaimAsync(
        string replicaId, int max, TimeSpan leaseDuration, DateTimeOffset now, InstanceClaimOptions options, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (max <= 0)
        {
            return [];
        }

        int? limit = options.MaxConcurrentPerTenant;

        // An active instance whose lease ran out or was handed back is unowned and recoverable; a parked one only
        // when a replica died holding it, since a decision or an answer wakes it to Dispatchable first.
        string claimable = $"""
            status NOT IN {Terminal}
              AND (lease_expires_at IS NULL OR lease_expires_at <= @now)
              AND (status IN ('Pending', 'Dispatchable', 'Running')
                   OR (status = 'RetryScheduled' AND (next_retry_at IS NULL OR next_retry_at <= @now))
                   OR (status IN ('AwaitingInput', 'AwaitingApproval', 'Suspended') AND lease_expires_at IS NOT NULL))
            """;

        string candidates = limit is null
            ? $"""
              candidates AS (
                  SELECT instance_id FROM prism_workflow.instances
                  WHERE {claimable}
                  ORDER BY created_at, instance_id
                  LIMIT @max
                  FOR UPDATE SKIP LOCKED)
              """
            : $"""
              eligible AS (
                  SELECT instance_id, tenant_id, created_at FROM prism_workflow.instances
                  WHERE {claimable}
                  ORDER BY created_at, instance_id
                  LIMIT @scan
                  FOR UPDATE SKIP LOCKED),
              running AS (
                  SELECT tenant_id, count(*) AS n FROM prism_workflow.instances
                  WHERE status = 'Running' AND lease_expires_at > @now
                  GROUP BY tenant_id),
              ranked AS (
                  SELECT e.instance_id, e.created_at,
                         row_number() OVER (PARTITION BY e.tenant_id ORDER BY e.created_at, e.instance_id) + coalesce(r.n, 0) AS place
                  FROM eligible e LEFT JOIN running r ON r.tenant_id = e.tenant_id),
              candidates AS (
                  SELECT instance_id FROM ranked WHERE place <= @limit ORDER BY created_at, instance_id LIMIT @max)
              """;

        string sql = $"""
            WITH {candidates}
            UPDATE prism_workflow.instances i SET
                lease_owner = @replica,
                lease_expires_at = @until,
                status = CASE WHEN i.status IN ('Pending', 'RetryScheduled', 'Dispatchable') THEN 'Running' ELSE i.status END,
                running_since = CASE WHEN i.status IN ('Pending', 'RetryScheduled', 'Dispatchable') THEN @now ELSE i.running_since END,
                next_retry_at = CASE WHEN i.status IN ('RetryScheduled', 'Dispatchable') THEN NULL ELSE i.next_retry_at END,
                started_at = COALESCE(i.started_at, @now),
                updated_at = @now,
                version = i.version + 1
            FROM candidates c
            WHERE i.instance_id = c.instance_id
            RETURNING {Prefixed("i")}
            """;

        (string, object?)[] parameters = limit is null
            ? [("now", now), ("max", max), ("replica", replicaId), ("until", now + leaseDuration)]
            : [("now", now), ("max", max), ("replica", replicaId), ("until", now + leaseDuration), ("limit", (long)limit.Value), ("scan", Math.Max(max * 10, 100))];

        List<WorkflowInstance> claimed;
        if (limit is null)
        {
            claimed = await database.QueryAsync(sql, Map, cancellationToken, parameters).ConfigureAwait(false);
        }
        else
        {
            await using NpgsqlConnection connection = await database.OpenAsync(cancellationToken).ConfigureAwait(false);
            await using NpgsqlTransaction transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            await using (NpgsqlCommand gate = PostgreSqlWorkflowDatabase.Command(connection, transaction, $"SELECT pg_advisory_xact_lock({LimitedClaimLock})"))
            {
                await gate.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            await using (NpgsqlCommand claim = PostgreSqlWorkflowDatabase.Command(connection, transaction, sql, parameters))
            {
                claimed = await PostgreSqlWorkflowDatabase.ReadAllAsync(claim, Map, cancellationToken).ConfigureAwait(false);
            }

            await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        }

        return [.. claimed.OrderBy(i => i.CreatedAt).ThenBy(i => i.InstanceId, StringComparer.Ordinal)];
    }

    public async ValueTask<bool> RenewLeaseAsync(string instanceId, string replicaId, TimeSpan leaseDuration, CancellationToken cancellationToken)
    {
        DateTimeOffset now = clock.GetUtcNow();
        return await database.ExecuteAsync(
            "UPDATE prism_workflow.instances SET lease_expires_at = @until, updated_at = @now, version = version + 1 WHERE instance_id = @id AND lease_owner = @replica",
            cancellationToken, ("until", now + leaseDuration), ("now", now), ("id", instanceId), ("replica", replicaId)).ConfigureAwait(false) > 0;
    }

    public async ValueTask ReleaseLeaseAsync(string instanceId, string replicaId, CancellationToken cancellationToken)
        => await database.ExecuteAsync(
            "UPDATE prism_workflow.instances SET lease_owner = NULL, lease_expires_at = NULL, updated_at = @now, version = version + 1 WHERE instance_id = @id AND lease_owner = @replica",
            cancellationToken, ("now", clock.GetUtcNow()), ("id", instanceId), ("replica", replicaId)).ConfigureAwait(false);

    public async ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
        => await database.ExecuteAsync("DELETE FROM prism_workflow.instances WHERE instance_id = @id AND tenant_id = @tenant",
            cancellationToken, ("id", instanceId), ("tenant", tenantId)).ConfigureAwait(false);

    public async ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => await database.ExecuteAsync("DELETE FROM prism_workflow.instances WHERE tenant_id = @tenant",
            cancellationToken, ("tenant", tenantId)).ConfigureAwait(false);

    private static string Prefixed(string alias)
        => string.Join(", ", Columns.Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries).Select(c => $"{alias}.{c}"));

    // The SET list of a mutation: a null field is left as it is, as the in-memory store applies one.
    private static (string Set, List<(string Name, object? Value)> Parameters) SetClause(InstanceMutation mutation, DateTimeOffset now)
    {
        var set = new StringBuilder("updated_at = @now, version = version + 1");
        var parameters = new List<(string Name, object? Value)> { ("now", now) };

        void Add(string column, string name, object? value)
        {
            set.Append(CultureInfo.InvariantCulture, $", {column} = @{name}");
            parameters.Add((name, value));
        }

        if (mutation.Status is { } status)
        {
            Add("status", "status", status.ToString());

            // The right-hand side reads the row as it was, so this is the old status against the new one.
            set.Append("""
                , active_duration = CASE WHEN status = 'Running' AND @status <> 'Running'
                                         THEN active_duration + GREATEST(COALESCE(@now - running_since, interval '0'), interval '0')
                                         ELSE active_duration END
                , running_since = CASE WHEN @status <> 'Running' THEN NULL
                                       WHEN status = 'Running' THEN running_since
                                       ELSE @now END
                """);
        }

        if (mutation.ResultJson is { } result) Add("result_json", "result", result);
        if (mutation.TerminalReason is { } reason) Add("terminal_reason", "reason", reason);
        if (mutation.AttemptCount is { } attempts) Add("attempt_count", "attempts", attempts);

        if (mutation.ClearNextRetryAt) set.Append(", next_retry_at = NULL");
        else if (mutation.NextRetryAt is { } retry) Add("next_retry_at", "retry", retry);

        if (mutation.LatestCheckpointId is { } checkpoint) Add("latest_checkpoint_id", "checkpoint", checkpoint);

        if (mutation.ClearLease)
        {
            set.Append(", lease_owner = NULL, lease_expires_at = NULL");
        }
        else
        {
            if (mutation.LeaseOwner is { } owner) Add("lease_owner", "owner", owner);
            if (mutation.LeaseExpiresAt is { } expires) Add("lease_expires_at", "expires", expires);
        }

        if (mutation.StartedAt is { } started) Add("started_at", "started", started);

        if (mutation.ClearCompletedAt) set.Append(", completed_at = NULL");
        else if (mutation.CompletedAt is { } completed) Add("completed_at", "completed", completed);

        if (mutation.CancellationRequested is { } cancellation) Add("cancellation_requested", "cancellation", cancellation);

        return (set.ToString(), parameters);
    }

    private static WorkflowInstance Map(NpgsqlDataReader r) => new()
    {
        InstanceId = r.GetString(0),
        TenantId = r.GetString(1),
        WorkflowName = r.GetString(2),
        WorkflowVersion = r.GetString(3),
        Status = Enum.Parse<InstanceStatus>(r.GetString(4)),
        ContextJson = r.Text(5),
        ResultJson = r.Text(6),
        TerminalReason = r.Text(7),
        AttemptCount = r.GetInt32(8),
        MaxAttempts = r.GetInt32(9),
        NextRetryAt = r.AtOrNull(10),
        LatestCheckpointId = r.Text(11),
        LeaseOwner = r.Text(12),
        LeaseExpiresAt = r.AtOrNull(13),
        CorrelationId = r.Text(14),
        IdempotencyKey = r.Text(15),
        RerunOfInstanceId = r.Text(16),
        CancellationRequested = r.GetBoolean(17),
        CreatedAt = r.At(18),
        StartedAt = r.AtOrNull(19),
        CompletedAt = r.AtOrNull(20),
        UpdatedAt = r.At(21),
        Version = r.GetInt64(22),
        InitiatorId = r.Text(23),
        MaxLifetime = r.SpanOrNull(24),
        ActiveDuration = r.GetFieldValue<TimeSpan>(25),
        RunningSince = r.AtOrNull(26)
    };
}
