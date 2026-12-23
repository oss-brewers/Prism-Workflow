using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using Prism.Workflows.Stores.PostgreSql;

namespace Prism.Workflows.Messaging.PostgreSql;

/// <summary>
/// One dedicated listening connection for the process. It <c>LISTEN</c>s on every channel a component asked
/// for, hands each notification to that channel's handlers, and when the connection drops opens another
/// with backoff and tells every component to catch up from the database, since a notification sent while
/// nobody listened is gone.
/// </summary>
/// <remarks>
/// Handlers run on the listener's own loop, so they must return quickly: queue the work and return.
/// </remarks>
public sealed class PostgreSqlListener : IAsyncDisposable
{
    private readonly PostgreSqlWorkflowDatabase _database;
    private readonly ILogger _logger;
    private readonly ConcurrentDictionary<string, List<Action<string>>> _handlers = new(StringComparer.Ordinal);
    private readonly List<Func<Task>> _reconnected = [];
    private readonly CancellationTokenSource _stop = new();
    private int _disposed;
    private readonly TaskCompletionSource _listening = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Lock _sync = new();
    private Task? _loop;
    private volatile NpgsqlConnection? _connection;

    public PostgreSqlListener(PostgreSqlWorkflowDatabase database, ILogger<PostgreSqlListener>? logger = null)
    {
        _database = database ?? throw new ArgumentNullException(nameof(database));
        _logger = (ILogger?)logger ?? NullLogger.Instance;
    }

    /// <summary>The longest wait between two attempts to reconnect.</summary>
    public TimeSpan MaxBackoff { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>How many times the connection has been established; one after the first.</summary>
    public int Connections { get; private set; }

    /// <summary>The server process of the listening connection, for tests that drop it.</summary>
    internal int? BackendProcessId => _connection?.ProcessID;

    /// <summary>Registers a handler for a channel. Call before <see cref="StartAsync"/>.</summary>
    public void On(string channel, Action<string> handler)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(channel);
        ArgumentNullException.ThrowIfNull(handler);
        lock (_sync)
        {
            _handlers.GetOrAdd(channel, _ => []).Add(handler);
        }
    }

    /// <summary>Registers what to do after the connection was re-established: a catch-up read.</summary>
    public void OnReconnected(Func<Task> catchUp)
    {
        ArgumentNullException.ThrowIfNull(catchUp);
        lock (_sync)
        {
            _reconnected.Add(catchUp);
        }
    }

    /// <summary>Starts listening, and returns once the first <c>LISTEN</c> is in place.</summary>
    public Task StartAsync(CancellationToken cancellationToken = default)
    {
        lock (_sync)
        {
            _loop ??= Task.Run(() => RunAsync(_stop.Token));
        }

        return _listening.Task.WaitAsync(cancellationToken);
    }

    private async Task RunAsync(CancellationToken stop)
    {
        TimeSpan backoff = TimeSpan.FromMilliseconds(100);
        while (!stop.IsCancellationRequested)
        {
            try
            {
                await using NpgsqlConnection connection = await _database.DataSource.OpenConnectionAsync(stop).ConfigureAwait(false);
                connection.Notification += (_, e) => Dispatch(e.Channel, e.Payload);
                foreach (string channel in _handlers.Keys)
                {
                    await using var listen = new NpgsqlCommand($"LISTEN \"{channel}\"", connection);
                    await listen.ExecuteNonQueryAsync(stop).ConfigureAwait(false);
                }

                _connection = connection;
                Connections++;
                backoff = TimeSpan.FromMilliseconds(100);
                if (!_listening.TrySetResult())
                {
                    await CatchUpAsync().ConfigureAwait(false);
                }

                while (!stop.IsCancellationRequested)
                {
                    await connection.WaitAsync(stop).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex)
            {
                _connection = null;
                _logger.LogWarning(ex, "The PostgreSQL listening connection dropped; reconnecting in {Backoff}.", backoff);
                try
                {
                    await Task.Delay(backoff, stop).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return;
                }

                backoff = TimeSpan.FromTicks(Math.Min(backoff.Ticks * 2, MaxBackoff.Ticks));
            }
        }
    }

    private void Dispatch(string channel, string payload)
    {
        if (!_handlers.TryGetValue(channel, out List<Action<string>>? handlers))
        {
            return;
        }

        foreach (Action<string> handler in handlers.ToArray())
        {
            try
            {
                handler(payload);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "A handler of PostgreSQL channel {Channel} failed.", channel);
            }
        }
    }

    private async Task CatchUpAsync()
    {
        Func<Task>[] catchUps;
        lock (_sync)
        {
            catchUps = [.. _reconnected];
        }

        foreach (Func<Task> catchUp in catchUps)
        {
            try
            {
                await catchUp().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "A catch-up after the PostgreSQL listener reconnected failed.");
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;   // disposed as itself and through whatever holds it
        }

        await _stop.CancelAsync().ConfigureAwait(false);
        if (_loop is not null)
        {
            try
            {
                await _loop.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }

        _stop.Dispose();
    }
}
