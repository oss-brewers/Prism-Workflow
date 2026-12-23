using System.Collections.Concurrent;
using System.Text.Json;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;
using Prism.Workflows.Messaging;
using Prism.Workflows.Stores.PostgreSql;

namespace Prism.Workflows.Messaging.PostgreSql;

/// <summary>
/// A domain-event broker for a fleet of replicas that share one PostgreSQL database.
/// </summary>
/// <remarks>
/// <para>
/// A <see cref="DeliveryScope.Local"/> message never leaves the process: it is delivered by an in-process
/// broker, as without this package. A <see cref="DeliveryScope.Distributed"/> message is kept in
/// <c>domain_messages</c> and announced by <c>NOTIFY</c>; each replica reads what is new — on the
/// notification, after a reconnection, and on a short poll that covers a notification lost in between.
/// </para>
/// <para>
/// A broadcast subscriber in every replica gets its own copy. A consumer group's delivery is claimed with a
/// row in <c>domain_deliveries</c>, so exactly one member of the group, on whichever replica, handles each
/// message. A handler that asks for a retry is called again with backoff, up to <see cref="MaxAttempts"/>;
/// one that dead-letters, or runs out of attempts, leaves its message's delivery marked dead with the reason.
/// A subscription that starts at <see cref="SubscriptionStart.Earliest"/> reads every message kept.
/// </para>
/// </remarks>
public sealed class PostgreSqlDomainEventBroker : IDomainEventBroker, IAsyncDisposable
{
    public const string Channel = "prism_workflow_domain";

    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    private readonly PostgreSqlWorkflowDatabase _database;
    private readonly InProcessDomainEventBroker _local;
    private readonly ILogger _logger;
    private readonly TimeProvider _clock;
    private readonly ConcurrentDictionary<string, DistributedSubscription> _subscriptions = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim _pumping = new(1, 1);
    private readonly CancellationTokenSource _stop = new();
    private int _disposed;
    private readonly Task _poll;

    public PostgreSqlDomainEventBroker(
        PostgreSqlWorkflowDatabase database, PostgreSqlListener listener, ILoggerFactory? loggers = null, TimeProvider? clock = null)
    {
        _database = database ?? throw new ArgumentNullException(nameof(database));
        _clock = clock ?? TimeProvider.System;
        _logger = loggers?.CreateLogger<PostgreSqlDomainEventBroker>() ?? (ILogger)NullLogger.Instance;
        _local = new InProcessDomainEventBroker(loggers?.CreateLogger<InProcessDomainEventBroker>(), _clock);
        ArgumentNullException.ThrowIfNull(listener);
        listener.On(Channel, _ => Kick());
        listener.OnReconnected(() => PumpAsync(CancellationToken.None));
        _poll = Task.Run(() => PollAsync(_stop.Token));
    }

    /// <summary>How often a replica reads new messages when no notification arrives.</summary>
    public TimeSpan PollInterval { get; init; } = TimeSpan.FromSeconds(2);

    /// <summary>How many times a handler is called for one message before its delivery is dead-lettered.</summary>
    public int MaxAttempts { get; init; } = 5;

    public DomainEventBrokerCapabilities Capabilities { get; } = new()
    {
        SupportsDistributed = true,
        SupportsCompetingConsumers = true,
        SupportsReplay = true,
        SupportsDeadLetter = true
    };

    public ValueTask PublishAsync(DomainEventMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        return PublishBatchAsync([message], cancellationToken);
    }

    public async ValueTask PublishBatchAsync(IReadOnlyList<DomainEventMessage> messages, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(messages);
        foreach (DomainEventMessage message in messages)
        {
            if (!TopicPattern.IsValidTopic(message.Topic, out string? error))
            {
                throw new ArgumentException(error, nameof(messages));
            }
        }

        DomainEventMessage[] local = [.. messages.Where(m => m.Scope == DeliveryScope.Local)];
        if (local.Length > 0)
        {
            await _local.PublishBatchAsync(local, cancellationToken).ConfigureAwait(false);
        }

        DomainEventMessage[] distributed = [.. messages.Where(m => m.Scope == DeliveryScope.Distributed)];
        if (distributed.Length == 0)
        {
            return;
        }

        using IDisposable scope = TenantScope.BeginSystem("distributed domain event");
        await using NpgsqlConnection connection = await _database.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using NpgsqlTransaction transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        foreach (DomainEventMessage message in distributed)
        {
            // A message id is the deduplication key: publishing it again is a no-op.
            await using NpgsqlCommand insert = PostgreSqlWorkflowDatabase.Command(connection, transaction,
                """
                INSERT INTO prism_workflow.domain_messages (message_id, topic, tenant_id, message_json, published_at)
                VALUES (@id, @topic, @tenant, @json, @at)
                ON CONFLICT (message_id) DO NOTHING
                """,
                ("id", message.MessageId), ("topic", message.Topic), ("tenant", message.TenantId),
                ("json", JsonSerializer.Serialize(message, Json)), ("at", _clock.GetUtcNow()));
            await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await using (NpgsqlCommand notify = PostgreSqlWorkflowDatabase.Command(connection, transaction, "SELECT pg_notify(@channel, '')", ("channel", Channel)))
        {
            await notify.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<IAsyncDisposable> SubscribeAsync(
        DomainEventSubscriptionOptions options,
        Func<DomainEventDelivery, CancellationToken, ValueTask<DeliveryResult>> handler,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(handler);
        TopicPattern.ValidatePattern(options.TopicFilter);

        // Local messages through the in-process broker, which never sees a distributed one.
        IAsyncDisposable? local = options.Scope == DeliveryScope.Distributed
            ? null
            : await _local.SubscribeAsync(options with { Scope = DeliveryScope.Local, Start = SubscriptionStart.Now }, handler, cancellationToken)
                .ConfigureAwait(false);

        DistributedSubscription? distributed = null;
        if (options.Scope != DeliveryScope.Local)
        {
            long from = options.Start == SubscriptionStart.Earliest ? 0 : await MaxPositionAsync(cancellationToken).ConfigureAwait(false);
            distributed = new DistributedSubscription(this, IdGenerator.NewId("sub"), options, handler, from);
            _subscriptions[distributed.Id] = distributed;
            distributed.Start();
            if (from == 0)
            {
                Kick();
            }
        }

        return new Composite(local, distributed, () => { if (distributed is not null) _subscriptions.TryRemove(distributed.Id, out _); });
    }

    private void Kick() => _ = Task.Run(() => PumpAsync(_stop.Token));

    private async Task PollAsync(CancellationToken stop)
    {
        while (!stop.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(PollInterval, _clock, stop).ConfigureAwait(false);
                await PumpAsync(stop).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Reading distributed domain events failed; retrying at the next poll.");
            }
        }
    }

    /// <summary>Reads what is new since the furthest-behind subscription, and hands each message to the subscriptions it matches.</summary>
    private async Task PumpAsync(CancellationToken cancellationToken)
    {
        if (_subscriptions.IsEmpty || !await _pumping.WaitAsync(0, cancellationToken).ConfigureAwait(false))
        {
            return;
        }

        try
        {
            while (true)
            {
                DistributedSubscription[] subscriptions = [.. _subscriptions.Values];
                if (subscriptions.Length == 0)
                {
                    return;
                }

                long from = subscriptions.Min(s => s.Position);
                List<(long Position, DomainEventMessage Message)> page;
                using (TenantScope.BeginSystem("distributed domain event delivery"))
                {
                    page = await _database.QueryAsync(
                        "SELECT position, message_json FROM prism_workflow.domain_messages WHERE position > @from ORDER BY position LIMIT 500",
                        r => (r.GetInt64(0), JsonSerializer.Deserialize<DomainEventMessage>(r.GetString(1), Json)!),
                        cancellationToken, ("from", from)).ConfigureAwait(false);
                }

                foreach ((long position, DomainEventMessage message) in page)
                {
                    foreach (DistributedSubscription subscription in subscriptions.Where(s => s.Position < position))
                    {
                        if (Matches(subscription.Options, message))
                        {
                            subscription.Offer(message);
                        }

                        subscription.Position = position;
                    }
                }

                if (page.Count < 500)
                {
                    return;
                }
            }
        }
        finally
        {
            _pumping.Release();
        }
    }

    private async Task<long> MaxPositionAsync(CancellationToken cancellationToken)
    {
        using IDisposable scope = TenantScope.BeginSystem("distributed domain event subscription");
        return Convert.ToInt64(await _database.ScalarAsync("SELECT COALESCE(MAX(position), 0) FROM prism_workflow.domain_messages", cancellationToken)
            .ConfigureAwait(false), System.Globalization.CultureInfo.InvariantCulture);
    }

    private static bool Matches(DomainEventSubscriptionOptions options, DomainEventMessage message)
        => (options.TenantId is null || string.Equals(options.TenantId, message.TenantId, StringComparison.Ordinal))
           && (options.CorrelationKey is null || string.Equals(options.CorrelationKey, message.CorrelationKey, StringComparison.Ordinal))
           && TopicPattern.IsMatch(options.TopicFilter, message.Topic);

    /// <summary>Takes a consumer group's delivery of a message. Exactly one caller, across replicas, gets true.</summary>
    private async Task<bool> ClaimAsync(string group, DomainEventMessage message, CancellationToken cancellationToken)
    {
        using IDisposable scope = TenantScope.BeginSystem("domain event claim");
        return await _database.ExecuteAsync(
            """
            INSERT INTO prism_workflow.domain_deliveries (message_id, consumer_group, tenant_id, state, attempts, claimed_at)
            VALUES (@message, @group, @tenant, 'Claimed', 1, @at)
            ON CONFLICT (message_id, consumer_group) DO NOTHING
            """,
            cancellationToken, ("message", message.MessageId), ("group", group), ("tenant", message.TenantId), ("at", _clock.GetUtcNow()))
            .ConfigureAwait(false) == 1;
    }

    private async Task RecordAsync(string group, string messageId, string state, int attempts, string? reason)
    {
        using IDisposable scope = TenantScope.BeginSystem("domain event outcome");
        await _database.ExecuteAsync(
            "UPDATE prism_workflow.domain_deliveries SET state = @state, attempts = @attempts, reason = @reason WHERE message_id = @message AND consumer_group = @group",
            CancellationToken.None, ("state", state), ("attempts", attempts), ("reason", reason), ("message", messageId), ("group", group)).ConfigureAwait(false);
    }

    /// <summary>The state of a consumer group's delivery of a message, for tests and diagnostics; null when nobody took it.</summary>
    public async Task<(string State, int Attempts, string? Reason)?> DeliveryOfAsync(string messageId, string consumerGroup, CancellationToken cancellationToken = default)
    {
        using IDisposable scope = TenantScope.BeginSystem("domain event diagnostics");
        List<(string, int, string?)> rows = await _database.QueryAsync(
            "SELECT state, attempts, reason FROM prism_workflow.domain_deliveries WHERE message_id = @message AND consumer_group = @group",
            r => (r.GetString(0), r.GetInt32(1), r.IsDBNull(2) ? null : r.GetString(2)), cancellationToken,
            ("message", messageId), ("group", consumerGroup)).ConfigureAwait(false);
        return rows.Count == 0 ? null : rows[0];
    }

    /// <summary>
    /// Stops the broker. Safe to call more than once: the container disposes it as itself and again
    /// through the messaging adapter that hands it out.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await _stop.CancelAsync().ConfigureAwait(false);
        try
        {
            await _poll.ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }

        foreach (DistributedSubscription subscription in _subscriptions.Values)
        {
            await subscription.DisposeAsync().ConfigureAwait(false);
        }

        await _local.DisposeAsync().ConfigureAwait(false);
        _stop.Dispose();
    }

    private sealed class DistributedSubscription(
        PostgreSqlDomainEventBroker broker,
        string id,
        DomainEventSubscriptionOptions options,
        Func<DomainEventDelivery, CancellationToken, ValueTask<DeliveryResult>> handler,
        long position) : IAsyncDisposable
    {
        private readonly Channel<DomainEventMessage> _queue = System.Threading.Channels.Channel.CreateUnbounded<DomainEventMessage>();
        private readonly CancellationTokenSource _stop = new();
        private Task? _workers;

        public string Id { get; } = id;
        public DomainEventSubscriptionOptions Options { get; } = options;

        /// <summary>The last message position this subscription has been offered; only the pump moves it.</summary>
        public long Position { get; set; } = position;

        public void Start()
            => _workers = Task.WhenAll(Enumerable.Range(0, Math.Max(1, Options.MaxConcurrency)).Select(_ => Task.Run(() => DrainAsync(_stop.Token))));

        public void Offer(DomainEventMessage message) => _queue.Writer.TryWrite(message);

        private async Task DrainAsync(CancellationToken cancellationToken)
        {
            try
            {
                await foreach (DomainEventMessage message in _queue.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
                {
                    await HandleAsync(message, cancellationToken).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException)
            {
            }
        }

        private async Task HandleAsync(DomainEventMessage message, CancellationToken cancellationToken)
        {
            string? group = Options.ConsumerGroup;
            if (group is not null && !await broker.ClaimAsync(group, message, cancellationToken).ConfigureAwait(false))
            {
                return;   // another member of the group, on this replica or another, has it
            }

            for (int attempt = 1; ; attempt++)
            {
                DeliveryResult result;
                try
                {
                    result = await handler(new DomainEventDelivery
                    {
                        Message = message,
                        SubscriptionId = Id,
                        Attempt = attempt,
                        TransportToken = message.MessageId
                    }, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    broker._logger.LogError(ex, "Subscription {SubscriptionId} threw handling message {MessageId}.", Id, message.MessageId);
                    result = DeliveryResult.Retry(ex.Message);
                }

                if (result.Outcome == DeliveryOutcome.Ack)
                {
                    if (group is not null) await broker.RecordAsync(group, message.MessageId, "Acked", attempt, null).ConfigureAwait(false);
                    return;
                }

                if (result.Outcome == DeliveryOutcome.DeadLetter || attempt >= broker.MaxAttempts)
                {
                    string reason = result.Outcome == DeliveryOutcome.DeadLetter
                        ? result.Reason!
                        : $"Gave up after {attempt} attempts: {result.Reason ?? "the handler asked for a retry"}";
                    broker._logger.LogWarning("Message {MessageId} dead-lettered by subscription {SubscriptionId}: {Reason}", message.MessageId, Id, reason);
                    if (group is not null) await broker.RecordAsync(group, message.MessageId, "DeadLettered", attempt, reason).ConfigureAwait(false);
                    return;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(Math.Min(100 * (1 << Math.Min(attempt, 6)), 5_000)), broker._clock, cancellationToken)
                    .ConfigureAwait(false);
            }
        }

        public async ValueTask DisposeAsync()
        {
            _queue.Writer.TryComplete();
            if (_workers is not null)
            {
                try
                {
                    await _workers.WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
                }
                catch (TimeoutException)
                {
                }
            }

            await _stop.CancelAsync().ConfigureAwait(false);
            _stop.Dispose();
        }
    }

    private sealed class Composite(IAsyncDisposable? local, IAsyncDisposable? distributed, Action remove) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            remove();
            if (local is not null) await local.DisposeAsync().ConfigureAwait(false);
            if (distributed is not null) await distributed.DisposeAsync().ConfigureAwait(false);
        }
    }
}
