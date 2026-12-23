using Npgsql;
using Prism.Workflows.Stores.PostgreSql;
using Testcontainers.PostgreSql;
using Xunit;

namespace Prism.Workflows.PostgreSqlTests;

/// <summary>
/// One PostgreSQL container for the assembly, with the schema made by <see cref="WorkflowMigrator"/> and
/// the stores acting as <c>prism_workflow_app</c>, as a deployment's do.
/// </summary>
/// <remarks>
/// The image is set by <c>PRISM_POSTGRES_IMAGE</c>, so a pipeline can run the suite on PostgreSQL 15 to 18;
/// the default run uses one version.
/// </remarks>
public sealed class PostgreSqlFixture : IAsyncLifetime
{
    public static string Image => Environment.GetEnvironmentVariable("PRISM_POSTGRES_IMAGE") is { Length: > 0 } image ? image : "postgres:17-alpine";

    private PostgreSqlContainer? _container;
    private int _databases;

    /// <summary>The admin connection to the database the stores use.</summary>
    public string ConnectionString { get; private set; } = string.Empty;

    /// <summary>The stores' access, as the application role, refusing calls outside a scope.</summary>
    public PostgreSqlWorkflowDatabase Database { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        if (!DockerProbe.ShouldStart)
        {
            return;
        }

        _container = new PostgreSqlBuilder(Image).Build();
        await _container.StartAsync();
        ConnectionString = _container.GetConnectionString();
        await new WorkflowMigrator(ConnectionString).MigrateAsync();
        Database = new PostgreSqlWorkflowDatabase(new PostgreSqlStoreOptions { ConnectionString = ConnectionString });
    }

    /// <summary>A database of its own on the same server, empty, for tests of the migrator.</summary>
    public async Task<string> NewDatabaseAsync()
    {
        string name = $"prism_test_{Interlocked.Increment(ref _databases)}_{Guid.NewGuid():N}"[..40];
        await using (var connection = new NpgsqlConnection(ConnectionString))
        {
            await connection.OpenAsync();
            await using var create = new NpgsqlCommand($"CREATE DATABASE {name}", connection);
            await create.ExecuteNonQueryAsync();
        }

        return new NpgsqlConnectionStringBuilder(ConnectionString) { Database = name }.ConnectionString;
    }

    /// <summary>A database of its own, migrated, with the stores' access over it.</summary>
    public async Task<PostgreSqlWorkflowDatabase> NewMigratedDatabaseAsync(Action<PostgreSqlStoreOptions>? configure = null)
    {
        string connectionString = await NewDatabaseAsync();
        await new WorkflowMigrator(connectionString).MigrateAsync();
        var options = new PostgreSqlStoreOptions { ConnectionString = connectionString };
        configure?.Invoke(options);
        return new PostgreSqlWorkflowDatabase(options);
    }

    public async Task DisposeAsync()
    {
        if (Database is not null)
        {
            await Database.DisposeAsync();
        }

        if (_container is not null)
        {
            await _container.DisposeAsync();
        }
    }
}

[CollectionDefinition(Name)]
public sealed class PostgreSqlCollection : ICollectionFixture<PostgreSqlFixture>
{
    public const string Name = "PostgreSQL";
}
