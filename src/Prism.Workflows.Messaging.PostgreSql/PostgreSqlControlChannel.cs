using System.Collections.Concurrent;
using System.Text.Json;
using Npgsql;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Stores.PostgreSql;

namespace Prism.Workflows.Messaging.PostgreSql;

/// <summary>
/// Control signals between replicas over PostgreSQL: a signal is a row in <c>control_signals</c> and a
/// <c>NOTIFY</c> in the same transaction. The replica that runs the instance acts on the notification and
/// consumes the row; a replica that was not listening — not yet running it, or reconnecting — consumes the
/// row when it next subscribes to the instance, which it does when it claims it.
/// </summary>
/// <remarks>
/// The instance row stays the authority: a signal is an optimisation that saves the runner a look. A row
/// older than <see cref="SignalRetention"/> is never delivered, so that a stale suspend cannot reach a run
/// that was resumed since.
/// </remarks>
public sealed class PostgreSqlControlChannel : IControlChannel
{
    public const string Channel = "prism_workflow_control";

    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    private readonly PostgreSqlWorkflowDatabase _database;
    private readonly TimeProvider _clock;
    private readonly ConcurrentDictionary<string, List<Subscription>> _subscribers = new(StringComparer.Ordinal);
    private readonly Lock _sync = new();

    public PostgreSqlControlChannel(PostgreSqlWorkflowDatabase database, PostgreSqlListener listener, TimeProvider? clock = null)
    {
        _database = database ?? throw new ArgumentNullException(nameof(database));
        _clock = clock ?? TimeProvider.System;
        ArgumentNullException.ThrowIfNull(listener);
        listener.On(Channel, OnNotification);
        listener.OnReconnected(CatchUpAllAsync);
    }

    /// <summary>How old a recorded signal may be and still be delivered to a later subscriber.</summary>
    public TimeSpan SignalRetention { get; init; } = TimeSpan.FromHours(1);

    public async ValueTask PublishAsync(ControlSignal signal, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(signal);
        using IDisposable? scope = TenantScope.Current is null ? TenantScope.BeginSystem("control signal") : null;

        await using NpgsqlConnection connection = await _database.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using NpgsqlTransaction transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        long id;
        await using (NpgsqlCommand insert = PostgreSqlWorkflowDatabase.Command(connection, transaction,
            """
            INSERT INTO prism_workflow.control_signals (instance_id, tenant_id, action, reason, signalled_at)
            VALUES (@instance, COALESCE(@tenant, (SELECT tenant_id FROM prism_workflow.instances WHERE instance_id = @instance)), @action, @reason, @at)
            RETURNING id
            """,
            ("instance", signal.InstanceId), ("tenant", TenantScope.CurrentTenant), ("action", signal.Action), ("reason", signal.Reason), ("at", signal.At)))
        {
            id = (long)(await insert.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false))!;
        }

        string payload = JsonSerializer.Serialize(new Notice(id, signal.InstanceId, signal.Action, signal.Reason, signal.At), Json);
        await using (NpgsqlCommand notify = PostgreSqlWorkflowDatabase.Command(connection, transaction, "SELECT pg_notify(@channel, @payload)",
            ("channel", Channel), ("payload", payload)))
        {
            await notify.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task<IAsyncDisposable> SubscribeAsync(string instanceId, Func<ControlSignal, Task> handler, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(instanceId);
        ArgumentNullException.ThrowIfNull(handler);

        var subscription = new Subscription(handler, () => Remove(instanceId, handler));
        lock (_sync)
        {
            _subscribers.GetOrAdd(instanceId, _ => []).Add(subscription);
        }

        // What was signalled while nobody here listened.
        await CatchUpAsync(instanceId, cancellationToken).ConfigureAwait(false);
        return subscription;
    }

    private void OnNotification(string payload)
    {
        Notice? notice = JsonSerializer.Deserialize<Notice>(payload, Json);
        if (notice is null || !_subscribers.ContainsKey(notice.InstanceId))
        {
            return;
        }

        _ = Task.Run(async () =>
        {
            // Consumed here, so that a later subscriber does not act on it again; delivered whether or not
            // the consume found the row, since the notification itself is the signal.
            using IDisposable scope = TenantScope.BeginSystem("control signal delivery");
            try
            {
                await _database.ExecuteAsync("DELETE FROM prism_workflow.control_signals WHERE id = @id", CancellationToken.None, ("id", notice.Id))
                    .ConfigureAwait(false);
            }
            catch
            {
                // The row is pruned by age if it cannot be consumed now.
            }

            Deliver(new ControlSignal(notice.InstanceId, notice.Action, notice.Reason, notice.At));
        });
    }

    private async Task CatchUpAsync(string instanceId, CancellationToken cancellationToken)
    {
        using IDisposable scope = TenantScope.BeginSystem("control signal catch-up");
        DateTimeOffset cutoff = _clock.GetUtcNow() - SignalRetention;
        List<(long Id, ControlSignal Signal)> pending = await _database.QueryAsync(
            """
            DELETE FROM prism_workflow.control_signals WHERE instance_id = @instance
            RETURNING id, instance_id, action, reason, signalled_at
            """,
            r => (r.GetInt64(0), new ControlSignal(r.GetString(1), r.GetString(2), r.IsDBNull(3) ? null : r.GetString(3), r.GetFieldValue<DateTimeOffset>(4))),
            cancellationToken, ("instance", instanceId)).ConfigureAwait(false);

        foreach ((long _, ControlSignal signal) in pending.Where(p => p.Signal.At >= cutoff).OrderBy(p => p.Id))
        {
            Deliver(signal);
        }
    }

    private async Task CatchUpAllAsync()
    {
        foreach (string instanceId in _subscribers.Keys.ToArray())
        {
            await CatchUpAsync(instanceId, CancellationToken.None).ConfigureAwait(false);
        }
    }

    private void Deliver(ControlSignal signal)
    {
        Subscription[] targets;
        lock (_sync)
        {
            targets = _subscribers.TryGetValue(signal.InstanceId, out List<Subscription>? list) ? [.. list] : [];
        }

        foreach (Subscription subscription in targets)
        {
            _ = subscription.InvokeAsync(signal);
        }
    }

    private void Remove(string instanceId, Func<ControlSignal, Task> handler)
    {
        lock (_sync)
        {
            if (_subscribers.TryGetValue(instanceId, out List<Subscription>? list))
            {
                list.RemoveAll(s => s.Handler == handler);
                if (list.Count == 0)
                {
                    _subscribers.TryRemove(instanceId, out _);
                }
            }
        }
    }

    private sealed record Notice(long Id, string InstanceId, string Action, string? Reason, DateTimeOffset At);

    private sealed class Subscription(Func<ControlSignal, Task> handler, Action remove) : IAsyncDisposable
    {
        public Func<ControlSignal, Task> Handler { get; } = handler;

        public async Task InvokeAsync(ControlSignal signal)
        {
            try
            {
                await Handler(signal).ConfigureAwait(false);
            }
            catch
            {
                // The row is the authority; a failed reaction does not undo the instruction.
            }
        }

        public ValueTask DisposeAsync()
        {
            remove();
            return ValueTask.CompletedTask;
        }
    }
}
