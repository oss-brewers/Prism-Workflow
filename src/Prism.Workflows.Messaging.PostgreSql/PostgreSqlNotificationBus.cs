using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Threading.Channels;
using Npgsql;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;
using Prism.Workflows.Stores.PostgreSql;

namespace Prism.Workflows.Messaging.PostgreSql;

/// <summary>
/// The live-event backplane over PostgreSQL <c>LISTEN</c> and <c>NOTIFY</c>.
/// </summary>
/// <remarks>
/// <para>
/// A durable event is in the event store already, so its notification carries only the instance and the
/// sequence, and a subscriber reads the event from the store. A transient event — a streamed token — has no
/// row, so its notification carries the event itself, split in chunks below the 8000-byte limit of a
/// notification and put back together on arrival.
/// </para>
/// <para>
/// A subscriber keeps the last sequence it delivered. A notification for a later one makes it read every
/// event after its last from the store, so a gap — a notification lost while the listener reconnected, or
/// dropped because the subscriber fell behind — is filled, and events reach it in order. A subscriber's
/// queue is bounded and written without waiting: a slow subscriber falls behind and catches up from the
/// store; it never holds up the listener, and so never another subscriber or a publisher.
/// </para>
/// </remarks>
public sealed class PostgreSqlNotificationBus : INotificationBus
{
    public const string Channel = "prism_workflow_events";

    /// <summary>The most bytes of payload one notification carries, under PostgreSQL's limit of 8000 with room for the envelope.</summary>
    public const int ChunkBytes = 6000;

    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    private readonly PostgreSqlWorkflowDatabase _database;
    private readonly IEventStore _events;
    private readonly int _capacity;
    private readonly ConcurrentDictionary<string, List<Subscriber>> _subscribers = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, string?[]> _chunks = new(StringComparer.Ordinal);
    private readonly Lock _sync = new();

    public PostgreSqlNotificationBus(PostgreSqlWorkflowDatabase database, IEventStore events, PostgreSqlListener listener, int subscriberCapacity = 1_000)
    {
        _database = database ?? throw new ArgumentNullException(nameof(database));
        _events = events ?? throw new ArgumentNullException(nameof(events));
        _capacity = subscriberCapacity;
        ArgumentNullException.ThrowIfNull(listener);
        listener.On(Channel, OnNotification);
        listener.OnReconnected(() =>
        {
            foreach (Subscriber subscriber in _subscribers.Values.SelectMany(s => s.ToArray()))
            {
                subscriber.Nudge();
            }

            return Task.CompletedTask;
        });
    }

    public async ValueTask PublishBatchAsync(IReadOnlyList<EventEnvelope> events, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(events);
        if (events.Count == 0)
        {
            return;
        }

        var payloads = new List<string>();
        foreach (EventEnvelope envelope in events)
        {
            if (envelope.Delivery != EventDeliveryMode.StreamOnly && envelope.Sequence > 0)
            {
                payloads.Add(JsonSerializer.Serialize(new Notice("d", envelope.InstanceId, Sequence: envelope.Sequence), Json));
                continue;
            }

            // Each transient notice has an id of its own: PostgreSQL folds identical payloads sent in one
            // transaction into one, and two equal tokens are two tokens.
            string id = Guid.NewGuid().ToString("N");
            string body = JsonSerializer.Serialize(envelope, Json);
            string[] parts = Split(body);
            for (int i = 0; i < parts.Length; i++)
            {
                payloads.Add(JsonSerializer.Serialize(new Notice("t", envelope.InstanceId, Id: id, Part: i, Parts: parts.Length, Data: parts[i]), Json));
            }
        }

        using IDisposable? scope = TenantScope.Current is null ? TenantScope.BeginSystem("live event fan-out") : null;
        await using NpgsqlConnection connection = await _database.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using NpgsqlTransaction transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await using (NpgsqlCommand notify = PostgreSqlWorkflowDatabase.Command(connection, transaction,
            "SELECT pg_notify(@channel, payload) FROM unnest(@payloads) WITH ORDINALITY AS p(payload, n) ORDER BY n",
            ("channel", Channel), ("payloads", payloads.ToArray())))
        {
            await notify.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        // Notifications are sent at commit, in the order they were raised.
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    public async IAsyncEnumerable<EventEnvelope> SubscribeAsync(string instanceId, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(instanceId);
        var subscriber = new Subscriber(_capacity);
        lock (_sync)
        {
            _subscribers.GetOrAdd(instanceId, _ => []).Add(subscriber);
        }

        try
        {
            // From the store's last event on: history is the event store's to serve, the bus carries what follows.
            long last = await MaxSequenceAsync(instanceId, cancellationToken).ConfigureAwait(false);
            while (true)
            {
                Item item = await subscriber.Queue.Reader.ReadAsync(cancellationToken).ConfigureAwait(false);

                // A pointer past the last delivered, a nudge after a reconnection, or a subscriber that fell
                // behind and lost items: read everything after the last delivered, which fills any gap in order.
                bool lagged = subscriber.Lagging;
                if (lagged || item.Sequence is { } sequence && sequence > last)
                {
                    subscriber.Lagging = false;
                    await foreach (EventEnvelope stored in ReadAfterAsync(instanceId, last, cancellationToken).ConfigureAwait(false))
                    {
                        last = stored.Sequence;
                        yield return stored;
                    }
                }

                if (item.Transient is { } transient)
                {
                    yield return transient;
                }
            }
        }
        finally
        {
            lock (_sync)
            {
                if (_subscribers.TryGetValue(instanceId, out List<Subscriber>? list))
                {
                    list.Remove(subscriber);
                    if (list.Count == 0)
                    {
                        _subscribers.TryRemove(instanceId, out _);
                    }
                }
            }
        }
    }

    private void OnNotification(string payload)
    {
        Notice? notice = JsonSerializer.Deserialize<Notice>(payload, Json);
        if (notice is null || !_subscribers.ContainsKey(notice.InstanceId))
        {
            return;
        }

        if (notice.Kind == "d")
        {
            Route(notice.InstanceId, new Item(notice.Sequence, null));
            return;
        }

        string? body = notice.Parts <= 1 ? notice.Data : Assemble(notice);
        if (body is not null && JsonSerializer.Deserialize<EventEnvelope>(body, Json) is { } transient)
        {
            Route(notice.InstanceId, new Item(null, transient));
        }
    }

    private string? Assemble(Notice notice)
    {
        string?[] parts = _chunks.GetOrAdd(notice.Id!, _ => new string?[notice.Parts]);
        lock (parts)
        {
            parts[notice.Part] = notice.Data;
            if (parts.Any(p => p is null))
            {
                return null;
            }
        }

        _chunks.TryRemove(notice.Id!, out _);
        return string.Concat(parts);
    }

    private void Route(string instanceId, Item item)
    {
        Subscriber[] targets;
        lock (_sync)
        {
            targets = _subscribers.TryGetValue(instanceId, out List<Subscriber>? list) ? [.. list] : [];
        }

        foreach (Subscriber subscriber in targets)
        {
            subscriber.Offer(item);
        }
    }

    private async ValueTask<long> MaxSequenceAsync(string instanceId, CancellationToken cancellationToken)
    {
        using IDisposable scope = TenantScope.BeginSystem("live event subscription");
        return await _events.MaxSequenceAsync(instanceId, cancellationToken).ConfigureAwait(false);
    }

    private async IAsyncEnumerable<EventEnvelope> ReadAfterAsync(string instanceId, long after, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        List<EventEnvelope> page;
        using (TenantScope.BeginSystem("live event gap fill"))
        {
            page = [];
            await foreach (EventEnvelope envelope in _events.ReadAsync(instanceId, after, cancellationToken).ConfigureAwait(false))
            {
                page.Add(envelope);
            }
        }

        foreach (EventEnvelope envelope in page)
        {
            yield return envelope;
        }
    }

    /// <summary>Splits text into parts of at most <see cref="ChunkBytes"/> bytes of UTF-8, never inside a surrogate pair.</summary>
    internal static string[] Split(string text)
    {
        var parts = new List<string>();
        var current = new StringBuilder();
        int bytes = 0;
        for (int i = 0; i < text.Length; i++)
        {
            int width = char.IsHighSurrogate(text[i]) && i + 1 < text.Length ? 2 : 1;
            int size = Encoding.UTF8.GetByteCount(text.AsSpan(i, width));
            if (bytes + size > ChunkBytes && current.Length > 0)
            {
                parts.Add(current.ToString());
                current.Clear();
                bytes = 0;
            }

            current.Append(text, i, width);
            bytes += size;
            i += width - 1;
        }

        parts.Add(current.ToString());
        return [.. parts];
    }

    private sealed record Notice(string Kind, string InstanceId, long? Sequence = null, string? Id = null, int Part = 0, int Parts = 1, string? Data = null);

    private sealed record Item(long? Sequence, EventEnvelope? Transient);

    private sealed class Subscriber(int capacity)
    {
        public Channel<Item> Queue { get; } = System.Threading.Channels.Channel.CreateBounded<Item>(new BoundedChannelOptions(capacity)
        {
            SingleReader = true,
            FullMode = BoundedChannelFullMode.Wait
        });

        /// <summary>Set when an item could not be queued: the reader catches up from the store.</summary>
        public volatile bool Lagging;

        public void Offer(Item item)
        {
            if (!Queue.Writer.TryWrite(item))
            {
                Lagging = true;
            }
        }

        public void Nudge() => Offer(new Item(long.MaxValue, null));
    }
}
