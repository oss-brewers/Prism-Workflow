using Npgsql;
using Prism.Workflows.Core;

namespace Prism.Workflows.Stores.PostgreSql;

/// <summary>
/// A mutex shared by every replica on one database: a session advisory lock (<c>pg_try_advisory_lock</c>),
/// held on a connection of its own for as long as the handle lives. A replica that dies loses its session,
/// and the lock with it, so a crash never leaves the mutex held.
/// </summary>
public sealed class PostgreSqlHostMutex(PostgreSqlWorkflowDatabase database) : IHostMutex
{
    public async ValueTask<IAsyncDisposable?> TryAcquireAsync(string name, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        NpgsqlConnection connection = await database.DataSource.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await using NpgsqlCommand command = PostgreSqlWorkflowDatabase.Command(connection,
                "SELECT pg_try_advisory_lock(hashtextextended('prism_workflow.mutex:' || @name, 0))", ("name", name));
            if (await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false) is true)
            {
                return new Held(connection, name);
            }
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }

        await connection.DisposeAsync().ConfigureAwait(false);
        return null;
    }

    private sealed class Held(NpgsqlConnection connection, string name) : IAsyncDisposable
    {
        private int _released;

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _released, 1) != 0)
            {
                return;
            }

            try
            {
                await using NpgsqlCommand command = PostgreSqlWorkflowDatabase.Command(connection,
                    "SELECT pg_advisory_unlock(hashtextextended('prism_workflow.mutex:' || @name, 0))", ("name", name));
                await command.ExecuteNonQueryAsync().ConfigureAwait(false);
            }
            finally
            {
                // Closing the session releases the lock too, should the unlock have failed.
                await connection.DisposeAsync().ConfigureAwait(false);
            }
        }
    }
}
