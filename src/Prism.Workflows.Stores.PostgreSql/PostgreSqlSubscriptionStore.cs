using Npgsql;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;

namespace Prism.Workflows.Stores.PostgreSql;

/// <summary>
/// Domain-event subscriptions on PostgreSQL (table <c>prism_workflow.subscriptions</c>): triggers that start
/// workflows, and waits that park an instance until a message arrives. One wait for each instance and
/// executor; one delivery wins a wait; an expired wait is claimed under a row lock with <c>SKIP LOCKED</c>
/// and marked in the same statement, so two sweepers never expire one instance twice. A subscription with
/// no tenant is a host-level listener, read in every scope.
/// </summary>
public sealed class PostgreSqlSubscriptionStore(PostgreSqlWorkflowDatabase database) : IDomainEventSubscriptionStore
{
    private const string Columns = """
        subscription_id, kind, topic_filter, correlation_key, tenant_id, scope, instance_id, executor_id, delivered_payload_json,
        delivered_message_id, expires_at, on_expiry, expired, workflow_name, workflow_version, created_at
        """;

    private const string Open = "(kind = 'Trigger' OR (delivered_message_id IS NULL AND NOT expired))";

    public async ValueTask<DomainEventSubscription> RegisterAsync(DomainEventSubscription subscription, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(subscription);
        TopicPattern.ValidatePattern(subscription.TopicFilter);

        if (subscription.Kind == DomainSubscriptionKind.Wait && (subscription.InstanceId is null || subscription.ExecutorId is null))
        {
            throw new ArgumentException("A Wait subscription must name the instance and executor it parks.", nameof(subscription));
        }

        if (subscription.Kind == DomainSubscriptionKind.Trigger && subscription.WorkflowName is null)
        {
            throw new ArgumentException("A Trigger subscription must name the workflow it starts.", nameof(subscription));
        }

        // Re-registering the same wait is a resumed instance replaying its executor: the existing row, with
        // any delivery recorded against it, is the answer.
        string conflict = subscription.Kind == DomainSubscriptionKind.Wait
            ? "ON CONFLICT (instance_id, executor_id) WHERE kind = 'Wait' DO NOTHING"
            : string.Empty;
        await database.ExecuteAsync(
            $"""
            INSERT INTO prism_workflow.subscriptions ({Columns})
            VALUES (@id, @kind, @filter, @correlation, @tenant, @scope, @instance, @executor, @payload, @message, @expires, @onExpiry, @expired,
                    @workflow, @version, @created)
            {conflict}
            """,
            cancellationToken,
            ("id", subscription.SubscriptionId), ("kind", subscription.Kind.ToString()), ("filter", subscription.TopicFilter),
            ("correlation", subscription.CorrelationKey), ("tenant", subscription.TenantId), ("scope", subscription.Scope?.ToString()),
            ("instance", subscription.InstanceId), ("executor", subscription.ExecutorId), ("payload", subscription.DeliveredPayloadJson),
            ("message", subscription.DeliveredMessageId), ("expires", subscription.ExpiresAt), ("onExpiry", subscription.OnExpiry.ToString()),
            ("expired", subscription.Expired), ("workflow", subscription.WorkflowName), ("version", subscription.WorkflowVersion),
            ("created", subscription.CreatedAt)).ConfigureAwait(false);

        return subscription.Kind == DomainSubscriptionKind.Wait
            ? await FindWaitAsync(subscription.InstanceId!, subscription.ExecutorId!, cancellationToken).ConfigureAwait(false) ?? subscription
            : subscription;
    }

    public async ValueTask<IReadOnlyList<DomainEventSubscription>> MatchAsync(DomainEventMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);

        // The tenant is narrowed in SQL; the topic pattern, which SQL cannot express exactly, in code.
        List<DomainEventSubscription> candidates = await ReadAsync(
            $"{Open} AND (tenant_id IS NULL OR tenant_id = @tenant) ORDER BY created_at, subscription_id",
            cancellationToken, ("tenant", message.TenantId ?? string.Empty)).ConfigureAwait(false);
        return [.. candidates.Where(s => DomainSubscriptionMatch.Matches(s, message))];
    }

    public async ValueTask<bool> TryDeliverAsync(string subscriptionId, DomainEventMessage message, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionId);
        ArgumentNullException.ThrowIfNull(message);
        return await database.ExecuteAsync(
            """
            UPDATE prism_workflow.subscriptions SET delivered_message_id = @message, delivered_payload_json = @payload
            WHERE subscription_id = @id AND kind = 'Wait' AND delivered_message_id IS NULL AND NOT expired
            """,
            cancellationToken, ("message", message.MessageId), ("payload", message.PayloadJson), ("id", subscriptionId)).ConfigureAwait(false) > 0;
    }

    public async ValueTask<DomainEventSubscription?> FindWaitAsync(string instanceId, string executorId, CancellationToken cancellationToken)
        => (await ReadAsync("kind = 'Wait' AND instance_id = @instance AND executor_id = @executor", cancellationToken,
            ("instance", instanceId), ("executor", executorId)).ConfigureAwait(false)).SingleOrDefault();

    public async ValueTask<IReadOnlyList<DomainEventSubscription>> ClaimExpiredAsync(DateTimeOffset now, int max, CancellationToken cancellationToken)
    {
        List<DomainEventSubscription> claimed = await database.QueryAsync(
            $"""
            WITH due AS (
                SELECT subscription_id FROM prism_workflow.subscriptions
                WHERE kind = 'Wait' AND delivered_message_id IS NULL AND NOT expired AND expires_at IS NOT NULL AND expires_at <= @now
                ORDER BY expires_at, subscription_id
                LIMIT @max
                FOR UPDATE SKIP LOCKED)
            UPDATE prism_workflow.subscriptions s SET expired = true
            FROM due WHERE s.subscription_id = due.subscription_id
            RETURNING {string.Join(", ", Columns.Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries).Select(c => "s." + c))}
            """,
            Map, cancellationToken, ("now", now), ("max", Math.Max(1, max))).ConfigureAwait(false);
        return [.. claimed.OrderBy(s => s.ExpiresAt)];
    }

    public async ValueTask<IReadOnlyList<DomainEventSubscription>> QueryAsync(DomainSubscriptionQuery query, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(query);
        var filters = new List<string> { "true" };
        var parameters = new List<(string, object?)>();
        if (query.InstanceId is { } instanceId)
        {
            filters.Add("instance_id = @instance");
            parameters.Add(("instance", instanceId));
        }

        if (query.Kind is { } kind)
        {
            filters.Add("kind = @kind");
            parameters.Add(("kind", kind.ToString()));
        }

        if (query.TenantId is { } tenantId)
        {
            filters.Add("tenant_id = @tenant");
            parameters.Add(("tenant", tenantId));
        }

        if (query.PendingOnly)
        {
            filters.Add(Open);
        }

        List<DomainEventSubscription> rows = await ReadAsync($"{string.Join(" AND ", filters)} ORDER BY created_at, subscription_id",
            cancellationToken, [.. parameters]).ConfigureAwait(false);
        IEnumerable<DomainEventSubscription> filtered = query.Topic is { } topic ? rows.Where(s => TopicPattern.IsMatch(s.TopicFilter, topic)) : rows;
        return [.. filtered.Take(Math.Clamp(query.Limit, 1, 1000))];
    }

    public async ValueTask RemoveForInstanceAsync(string instanceId, CancellationToken cancellationToken)
        => await database.ExecuteAsync("DELETE FROM prism_workflow.subscriptions WHERE instance_id = @instance", cancellationToken, ("instance", instanceId))
            .ConfigureAwait(false);

    public async ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
        => await database.ExecuteAsync(
            "DELETE FROM prism_workflow.subscriptions WHERE instance_id = @instance AND (tenant_id = @tenant OR tenant_id IS NULL)",
            cancellationToken, ("instance", instanceId), ("tenant", tenantId)).ConfigureAwait(false);

    public async ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => await database.ExecuteAsync("DELETE FROM prism_workflow.subscriptions WHERE tenant_id = @tenant", cancellationToken, ("tenant", tenantId))
            .ConfigureAwait(false);

    private Task<List<DomainEventSubscription>> ReadAsync(string filter, CancellationToken cancellationToken, params (string Name, object? Value)[] parameters)
        => database.QueryAsync($"SELECT {Columns} FROM prism_workflow.subscriptions WHERE {filter}", Map, cancellationToken, parameters);

    private static DomainEventSubscription Map(NpgsqlDataReader r) => new()
    {
        SubscriptionId = r.GetString(0),
        Kind = Enum.Parse<DomainSubscriptionKind>(r.GetString(1)),
        TopicFilter = r.GetString(2),
        CorrelationKey = r.Text(3),
        TenantId = r.Text(4),
        Scope = r.Text(5) is { } scope ? Enum.Parse<DeliveryScope>(scope) : null,
        InstanceId = r.Text(6),
        ExecutorId = r.Text(7),
        DeliveredPayloadJson = r.Text(8),
        DeliveredMessageId = r.Text(9),
        ExpiresAt = r.AtOrNull(10),
        OnExpiry = Enum.Parse<WaitExpiryAction>(r.GetString(11)),
        Expired = r.GetBoolean(12),
        WorkflowName = r.Text(13),
        WorkflowVersion = r.Text(14),
        CreatedAt = r.At(15)
    };
}
