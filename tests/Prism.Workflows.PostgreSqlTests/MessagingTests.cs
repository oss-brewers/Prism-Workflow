using System.Collections.Concurrent;
using Npgsql;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;
using Prism.Workflows.Messaging.PostgreSql;
using Prism.Workflows.Stores.PostgreSql;
using Xunit;

namespace Prism.Workflows.PostgreSqlTests;

/// <summary>One replica's messaging: its own pool, its own listener.</summary>
internal sealed class Replica : IAsyncDisposable
{
    private Replica(PostgreSqlWorkflowDatabase database)
    {
        Database = database;
        Listener = new PostgreSqlListener(database);
        Control = new PostgreSqlControlChannel(database, Listener);
        Events = new PostgreSqlEventStore(database);
        Bus = new PostgreSqlNotificationBus(database, Events, Listener, subscriberCapacity: 64);
        Broker = new PostgreSqlDomainEventBroker(database, Listener) { PollInterval = TimeSpan.FromMilliseconds(500) };
    }

    public PostgreSqlWorkflowDatabase Database { get; }
    public PostgreSqlListener Listener { get; }
    public PostgreSqlControlChannel Control { get; }
    public PostgreSqlEventStore Events { get; }
    public PostgreSqlNotificationBus Bus { get; }
    public PostgreSqlDomainEventBroker Broker { get; }

    public static async Task<Replica> StartAsync(PostgreSqlStoreOptions options)
    {
        var replica = new Replica(new PostgreSqlWorkflowDatabase(options));
        await replica.Listener.StartAsync();
        return replica;
    }

    public async ValueTask DisposeAsync()
    {
        await Broker.DisposeAsync();
        await Listener.DisposeAsync();
        await Database.DisposeAsync();
    }
}

[Collection(PostgreSqlCollection.Name)]
public class MessagingTests(PostgreSqlFixture fx)
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(15);

    private async Task<(Replica A, Replica B, PostgreSqlStoreOptions Options)> TwoReplicasAsync()
    {
        await using PostgreSqlWorkflowDatabase db = await fx.NewMigratedDatabaseAsync();
        return (await Replica.StartAsync(db.Options), await Replica.StartAsync(db.Options), db.Options);
    }

    [RequiresDockerFact]
    public async Task A_cancel_and_a_suspend_published_on_one_replica_reach_the_runner_on_another()
    {
        (Replica a, Replica b, _) = await TwoReplicasAsync();
        await using (a)
        await using (b)
        {
            var received = new ConcurrentQueue<ControlSignal>();
            await using IAsyncDisposable _ = await b.Control.SubscribeAsync("inst-1", s => { received.Enqueue(s); return Task.CompletedTask; }, default);

            await a.Control.PublishAsync(new ControlSignal("inst-1", ControlActions.Suspend, "operator", DateTimeOffset.UtcNow), default);
            await a.Control.PublishAsync(new ControlSignal("inst-1", ControlActions.Cancel, "operator", DateTimeOffset.UtcNow), default);
            await a.Control.PublishAsync(new ControlSignal("inst-2", ControlActions.Cancel, "not for b", DateTimeOffset.UtcNow), default);

            await Eventually(() => received.Count >= 2);
            Assert.Equal([ControlActions.Suspend, ControlActions.Cancel], received.Select(s => s.Action));
        }
    }

    [RequiresDockerFact]
    public async Task A_signal_sent_while_nobody_listens_is_found_at_the_next_subscription()
    {
        (Replica a, Replica b, _) = await TwoReplicasAsync();
        await using (a)
        await using (b)
        {
            await a.Control.PublishAsync(new ControlSignal("inst-parked", ControlActions.Cancel, "while parked", DateTimeOffset.UtcNow), default);
            await Task.Delay(300);

            var received = new ConcurrentQueue<ControlSignal>();
            await using IAsyncDisposable _ = await b.Control.SubscribeAsync("inst-parked", s => { received.Enqueue(s); return Task.CompletedTask; }, default);

            await Eventually(() => received.Count == 1);
            Assert.Equal("while parked", received.Single().Reason);

            var later = new ConcurrentQueue<ControlSignal>();
            await using IAsyncDisposable __ = await a.Control.SubscribeAsync("inst-parked", s => { later.Enqueue(s); return Task.CompletedTask; }, default);
            await Task.Delay(300);
            Assert.Empty(later);   // consumed once
        }
    }

    [RequiresDockerFact]
    public async Task A_dropped_listening_connection_is_re_established_and_nothing_is_lost()
    {
        (Replica a, Replica b, PostgreSqlStoreOptions options) = await TwoReplicasAsync();
        await using (a)
        await using (b)
        {
            var received = new ConcurrentQueue<ControlSignal>();
            await using IAsyncDisposable _ = await b.Control.SubscribeAsync("inst-drop", s => { received.Enqueue(s); return Task.CompletedTask; }, default);

            int pid = b.Listener.BackendProcessId!.Value;
            await using (var admin = new NpgsqlConnection(options.ConnectionString))
            {
                await admin.OpenAsync();
                await using var kill = new NpgsqlCommand($"SELECT pg_terminate_backend({pid})", admin);
                await kill.ExecuteNonQueryAsync();
            }

            await a.Control.PublishAsync(new ControlSignal("inst-drop", ControlActions.Cancel, "during the drop", DateTimeOffset.UtcNow), default);

            await Eventually(() => received.Count == 1 && b.Listener.Connections >= 2);
            Assert.Equal("during the drop", received.Single().Reason);
        }
    }

    [RequiresDockerFact]
    public async Task The_durable_and_transient_events_of_a_run_held_elsewhere_arrive_in_order()
    {
        (Replica a, Replica b, _) = await TwoReplicasAsync();
        await using (a)
        await using (b)
        {
            using IDisposable scope = TenantScope.Begin("tenant-bus");
            var received = new ConcurrentQueue<EventEnvelope>();
            using var stop = new CancellationTokenSource();
            Task reader = ReadAsync(b.Bus, "inst-bus", received, stop.Token);
            await Task.Delay(500);

            for (int i = 1; i <= 5; i++)
            {
                IReadOnlyList<EventEnvelope> stored = await a.Events.AppendAndAssignAsync([Event("inst-bus", $"step{i}")], default);
                await a.Bus.PublishBatchAsync([stored[0], Transient("inst-bus", $"token{i}a"), Transient("inst-bus", $"token{i}a")], default);
            }

            await Eventually(() => received.Count >= 15);
            stop.Cancel();
            Assert.Equal([1L, 2, 3, 4, 5], received.Where(e => !e.IsStreamOnly).Select(e => e.Sequence));
            Assert.Equal(10, received.Count(e => e.IsStreamOnly));   // two equal tokens are two tokens
            Assert.Equal(
                Enumerable.Range(1, 5).SelectMany(i => new[] { $"token{i}a", $"token{i}a" }),
                received.Where(e => e.IsStreamOnly).Select(e => e.EventType));
        }
    }

    [RequiresDockerFact]
    public async Task A_payload_above_the_limit_of_a_notification_arrives_whole()
    {
        (Replica a, Replica b, _) = await TwoReplicasAsync();
        await using (a)
        await using (b)
        {
            using IDisposable scope = TenantScope.Begin("tenant-big");
            var received = new ConcurrentQueue<EventEnvelope>();
            using var stop = new CancellationTokenSource();
            Task reader = ReadAsync(b.Bus, "inst-big", received, stop.Token);
            await Task.Delay(500);

            string text = string.Concat(Enumerable.Repeat("Grüße 日本語 🚀 ", 3_000));
            EventEnvelope big = Transient("inst-big", "llm.delta") with { PayloadJson = System.Text.Json.JsonSerializer.Serialize(new { delta = text }) };
            await a.Bus.PublishBatchAsync([big], default);

            await Eventually(() => received.Count == 1);
            stop.Cancel();
            Assert.Equal(big.PayloadJson, received.Single().PayloadJson);
            Assert.True(PostgreSqlNotificationBus.Split(big.PayloadJson).Length > 5);
        }
    }

    [RequiresDockerFact]
    public async Task A_gap_is_filled_from_the_store()
    {
        (Replica a, Replica b, _) = await TwoReplicasAsync();
        await using (a)
        await using (b)
        {
            using IDisposable scope = TenantScope.Begin("tenant-gap");
            var received = new ConcurrentQueue<EventEnvelope>();
            using var stop = new CancellationTokenSource();
            Task reader = ReadAsync(b.Bus, "inst-gap", received, stop.Token);
            await Task.Delay(500);

            // Two events whose notifications were lost, then one that is announced.
            await a.Events.AppendAndAssignAsync([Event("inst-gap", "one"), Event("inst-gap", "two")], default);
            IReadOnlyList<EventEnvelope> third = await a.Events.AppendAndAssignAsync([Event("inst-gap", "three")], default);
            await a.Bus.PublishBatchAsync(third, default);

            await Eventually(() => received.Count == 3);
            stop.Cancel();
            Assert.Equal(["one", "two", "three"], received.Select(e => e.EventType));
        }
    }

    [RequiresDockerFact]
    public async Task A_distributed_message_reaches_every_broadcast_subscriber_and_one_member_of_a_group()
    {
        (Replica a, Replica b, _) = await TwoReplicasAsync();
        await using (a)
        await using (b)
        {
            var broadcast = new ConcurrentBag<string>();
            var group = new ConcurrentBag<string>();
            var local = new ConcurrentBag<string>();
            foreach ((Replica replica, string name) in new[] { (a, "a"), (b, "b") })
            {
                await replica.Broker.SubscribeAsync(new DomainEventSubscriptionOptions { TopicFilter = "orders.#" },
                    (d, _) => { broadcast.Add(name); return ValueTask.FromResult(DeliveryResult.Ack); }, default);
                for (int member = 0; member < 2; member++)
                {
                    await replica.Broker.SubscribeAsync(new DomainEventSubscriptionOptions { TopicFilter = "orders.#", ConsumerGroup = "dispatch" },
                        (d, _) => { group.Add($"{name}:{d.Message.MessageId}"); return ValueTask.FromResult(DeliveryResult.Ack); }, default);
                }
            }

            await b.Broker.SubscribeAsync(new DomainEventSubscriptionOptions { TopicFilter = "local.#", Scope = DeliveryScope.Local },
                (d, _) => { local.Add("b"); return ValueTask.FromResult(DeliveryResult.Ack); }, default);

            for (int i = 0; i < 10; i++)
            {
                await a.Broker.PublishAsync(new DomainEventMessage
                {
                    MessageId = $"msg-{i}", Topic = "orders.placed", PayloadJson = "{}", Scope = DeliveryScope.Distributed
                }, default);
            }

            await a.Broker.PublishAsync(new DomainEventMessage { MessageId = "local-1", Topic = "local.only", PayloadJson = "{}" }, default);

            await Eventually(() => broadcast.Count == 20 && group.Count == 10);
            await Task.Delay(1_500);
            Assert.Equal(10, broadcast.Count(x => x == "a"));
            Assert.Equal(10, broadcast.Count(x => x == "b"));
            Assert.Equal(10, group.Count);
            Assert.Equal(10, group.Select(x => x.Split(':')[1]).Distinct().Count());
            Assert.Empty(local);   // a local message never leaves the replica that published it
            Assert.Equal("Acked", (await a.Broker.DeliveryOfAsync("msg-3", "dispatch"))?.State);
        }
    }

    [RequiresDockerFact]
    public async Task A_dead_letter_is_recorded_and_a_late_subscriber_can_replay()
    {
        (Replica a, Replica b, _) = await TwoReplicasAsync();
        await using (a)
        await using (b)
        {
            await a.Broker.SubscribeAsync(new DomainEventSubscriptionOptions { TopicFilter = "bad.#", ConsumerGroup = "strict" },
                (_, _) => ValueTask.FromResult(DeliveryResult.DeadLetter("malformed")), default);
            await a.Broker.PublishAsync(new DomainEventMessage { MessageId = "bad-1", Topic = "bad.thing", PayloadJson = "{}", Scope = DeliveryScope.Distributed }, default);

            await Eventually(async () => (await a.Broker.DeliveryOfAsync("bad-1", "strict"))?.State == "DeadLettered");
            Assert.Equal("malformed", (await a.Broker.DeliveryOfAsync("bad-1", "strict"))?.Reason);

            var replayed = new ConcurrentBag<string>();
            await b.Broker.SubscribeAsync(new DomainEventSubscriptionOptions { TopicFilter = "bad.#", Start = SubscriptionStart.Earliest },
                (d, _) => { replayed.Add(d.Message.MessageId); return ValueTask.FromResult(DeliveryResult.Ack); }, default);
            await Eventually(() => replayed.Contains("bad-1"));
        }
    }

    private static async Task ReadAsync(INotificationBus bus, string instanceId, ConcurrentQueue<EventEnvelope> into, CancellationToken stop)
    {
        try
        {
            await foreach (EventEnvelope e in bus.SubscribeAsync(instanceId, stop))
            {
                into.Enqueue(e);
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    private static EventEnvelope Event(string instanceId, string type) => new()
    {
        InstanceId = instanceId, Sequence = 0, EventType = type, PayloadJson = "{}", OccurredAt = DateTimeOffset.UtcNow
    };

    private static EventEnvelope Transient(string instanceId, string type) => Event(instanceId, type) with { Delivery = EventDeliveryMode.StreamOnly };

    private static Task Eventually(Func<bool> condition) => Eventually(() => Task.FromResult(condition()));

    private static async Task Eventually(Func<Task<bool>> condition)
    {
        DateTimeOffset until = DateTimeOffset.UtcNow + Patience;
        while (!await condition())
        {
            if (DateTimeOffset.UtcNow > until)
            {
                Assert.Fail("The condition did not hold in time.");
            }

            await Task.Delay(50);
        }
    }
}
