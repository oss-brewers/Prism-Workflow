using System.Globalization;
using System.Runtime.CompilerServices;
using Npgsql;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;

namespace Prism.Workflows.Stores.PostgreSql;

/// <summary>
/// The event log on PostgreSQL (table <c>prism_workflow.events</c>), keyed by instance and sequence. Moved
/// from Prism-RAG's host plugin. The store assigns each event the next sequence of its instance, in one
/// transaction under an advisory lock on the instance, so two writers — a runner and a control action on
/// another replica — never take the same number (N5), and the log stays gapless. The sequence a caller
/// supplies is ignored.
/// </summary>
public sealed class PostgreSqlEventStore(PostgreSqlWorkflowDatabase database) : IEventStore
{
    private const string Columns = "instance_id, sequence, tenant_id, event_type, executor_id, superstep, payload_json, trace_id, workflow_name, occurred_at";

    public async ValueTask AppendBatchAsync(IReadOnlyList<EventEnvelope> events, CancellationToken cancellationToken)
        => await AppendAndAssignAsync(events, cancellationToken).ConfigureAwait(false);

    public async ValueTask<IReadOnlyList<EventEnvelope>> AppendAndAssignAsync(IReadOnlyList<EventEnvelope> events, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(events);
        if (events.Count == 0)
        {
            return [];
        }

        await using NpgsqlConnection connection = await database.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using NpgsqlTransaction transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);

        // Locks taken in one order, so two batches over the same instances cannot deadlock.
        var next = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (string instance in events.Select(e => e.InstanceId).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal))
        {
            await using NpgsqlCommand command = PostgreSqlWorkflowDatabase.Command(connection, transaction,
                """
                SELECT pg_advisory_xact_lock(hashtextextended('prism_workflow.events:' || @instance, 0));
                SELECT COALESCE(MAX(sequence), 0) FROM prism_workflow.events WHERE instance_id = @instance;
                """,
                ("instance", instance));
            await using NpgsqlDataReader reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            await reader.NextResultAsync(cancellationToken).ConfigureAwait(false);
            await reader.ReadAsync(cancellationToken).ConfigureAwait(false);
            next[instance] = reader.GetInt64(0);
        }

        var stored = new EventEnvelope[events.Count];
        for (int i = 0; i < events.Count; i++)
        {
            EventEnvelope envelope = events[i];
            long sequence = ++next[envelope.InstanceId];

            // An event written without a tenant takes the scope's, so that it is isolated with its instance.
            EventEnvelope row = envelope with { Sequence = sequence, TenantId = envelope.TenantId ?? TenantScope.CurrentTenant };
            await using NpgsqlCommand insert = PostgreSqlWorkflowDatabase.Command(connection, transaction,
                $"INSERT INTO prism_workflow.events ({Columns}) VALUES (@instance, @sequence, @tenant, @type, @executor, @superstep, @payload, @trace, @workflow, @at)",
                ("instance", row.InstanceId), ("sequence", sequence), ("tenant", row.TenantId), ("type", row.EventType),
                ("executor", row.ExecutorId), ("superstep", row.Superstep), ("payload", row.PayloadJson), ("trace", row.TraceId),
                ("workflow", row.WorkflowName), ("at", row.OccurredAt));
            await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            stored[i] = row;
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
        return stored;
    }

    public async ValueTask<Page<EventEnvelope>> QueryAsync(EventQuery query, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(query);
        string filters = "instance_id = @instance AND sequence > @from";
        var parameters = new List<(string, object?)> { ("instance", query.InstanceId), ("from", query.FromExclusive) };
        if (query.ToInclusive is { } to)
        {
            filters += " AND sequence <= @to";
            parameters.Add(("to", to));
        }

        if (query.Types is { Count: > 0 } types)
        {
            filters += " AND event_type = ANY(@types)";
            parameters.Add(("types", types.ToArray()));
        }

        parameters.Add(("limit", Math.Clamp(query.Limit, 1, 1000)));
        await using NpgsqlConnection connection = await database.OpenAsync(cancellationToken).ConfigureAwait(false);

        int total;
        await using (NpgsqlCommand count = PostgreSqlWorkflowDatabase.Command(connection, $"SELECT count(*) FROM prism_workflow.events WHERE {filters}", [.. parameters]))
        {
            total = Convert.ToInt32(await count.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false), CultureInfo.InvariantCulture);
        }

        await using NpgsqlCommand page = PostgreSqlWorkflowDatabase.Command(connection,
            $"SELECT {Columns} FROM prism_workflow.events WHERE {filters} ORDER BY sequence LIMIT @limit", [.. parameters]);
        List<EventEnvelope> items = await PostgreSqlWorkflowDatabase.ReadAllAsync(page, Map, cancellationToken).ConfigureAwait(false);
        string? cursor = items.Count < total ? items[^1].Sequence.ToString(CultureInfo.InvariantCulture) : null;
        return new Page<EventEnvelope>(items, total, cursor);
    }

    public async IAsyncEnumerable<EventEnvelope> ReadAsync(string instanceId, long fromExclusive, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        long after = fromExclusive;
        while (true)
        {
            Page<EventEnvelope> page = await QueryAsync(new EventQuery(instanceId, after, Limit: 500), cancellationToken).ConfigureAwait(false);
            foreach (EventEnvelope envelope in page.Items)
            {
                yield return envelope;
                after = envelope.Sequence;
            }

            if (page.NextCursor is null)
            {
                yield break;
            }
        }
    }

    public async ValueTask<long> MaxSequenceAsync(string instanceId, CancellationToken cancellationToken)
        => Convert.ToInt64(await database.ScalarAsync("SELECT COALESCE(MAX(sequence), 0) FROM prism_workflow.events WHERE instance_id = @instance",
            cancellationToken, ("instance", instanceId)).ConfigureAwait(false), CultureInfo.InvariantCulture);

    public async ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
        => await database.ExecuteAsync("DELETE FROM prism_workflow.events WHERE instance_id = @instance AND (tenant_id = @tenant OR tenant_id IS NULL)",
            cancellationToken, ("instance", instanceId), ("tenant", tenantId)).ConfigureAwait(false);

    public async ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => await database.ExecuteAsync("DELETE FROM prism_workflow.events WHERE tenant_id = @tenant", cancellationToken, ("tenant", tenantId)).ConfigureAwait(false);

    private static EventEnvelope Map(NpgsqlDataReader r) => new()
    {
        InstanceId = r.GetString(0),
        Sequence = r.GetInt64(1),
        TenantId = r.Text(2),
        EventType = r.GetString(3),
        ExecutorId = r.Text(4),
        Superstep = r.IntOrNull(5),
        PayloadJson = r.GetString(6),
        TraceId = r.Text(7),
        WorkflowName = r.Text(8),
        OccurredAt = r.At(9)
    };
}
