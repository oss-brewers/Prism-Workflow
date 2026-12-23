using Microsoft.Extensions.Hosting;
using Npgsql;
using Prism.Workflows.Abstractions;

namespace Prism.Workflows.Stores.PostgreSql;

/// <summary>The database's schema is not the version these stores are written for.</summary>
public sealed class UnsupportedSchemaVersionException(string message) : InvalidOperationException(message);

/// <summary>Refuses to let a host start against a schema version its stores do not support.</summary>
public sealed class PostgreSqlSchemaGuard(PostgreSqlWorkflowDatabase database)
{
    /// <summary>The version the database is at; zero when it was never migrated.</summary>
    public async Task<int> ReadVersionAsync(CancellationToken cancellationToken = default)
    {
        using IDisposable scope = TenantScope.BeginSystem("schema version check");
        try
        {
            object? version = await database.ScalarAsync("SELECT max(version) FROM prism_workflow.schema_info", cancellationToken).ConfigureAwait(false);
            return version is null ? 0 : Convert.ToInt32(version, System.Globalization.CultureInfo.InvariantCulture);
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.InvalidSchemaName)
        {
            return 0;
        }
    }

    /// <summary>Throws <see cref="UnsupportedSchemaVersionException"/> unless the database is at <see cref="PostgreSqlSchema.CurrentVersion"/>.</summary>
    public async Task VerifyAsync(CancellationToken cancellationToken = default)
    {
        int version = await ReadVersionAsync(cancellationToken).ConfigureAwait(false);
        if (version == PostgreSqlSchema.CurrentVersion)
        {
            return;
        }

        throw new UnsupportedSchemaVersionException(version == 0
            ? $"The schema {PostgreSqlSchema.Name} has not been created. Run WorkflowMigrator.MigrateAsync before the host starts."
            : version < PostgreSqlSchema.CurrentVersion
                ? $"The schema {PostgreSqlSchema.Name} is at version {version}; these stores need {PostgreSqlSchema.CurrentVersion}. Run WorkflowMigrator.MigrateAsync."
                : $"The schema {PostgreSqlSchema.Name} is at version {version}, newer than the {PostgreSqlSchema.CurrentVersion} these stores support. Upgrade the host.");
    }
}

/// <summary>Runs the <see cref="PostgreSqlSchemaGuard"/> when the host starts.</summary>
internal sealed class PostgreSqlSchemaGuardService(PostgreSqlSchemaGuard guard) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken) => guard.VerifyAsync(cancellationToken);

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
