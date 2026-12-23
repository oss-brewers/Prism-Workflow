using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;

namespace Prism.Workflows.Stores.PostgreSql;

/// <summary>One versioned script of the schema.</summary>
public sealed record MigrationScript(int Version, string Name, string Sql)
{
    /// <summary>SHA-256 of the script's text, as recorded when it was applied.</summary>
    public string Checksum => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(Sql.ReplaceLineEndings("\n"))));
}

/// <summary>What a run of the migrator did.</summary>
public sealed record MigrationResult(int FromVersion, int ToVersion, IReadOnlyList<string> Applied);

/// <summary>A script already applied to the database differs from the one this package carries.</summary>
public sealed class MigrationChecksumException(string message) : InvalidOperationException(message);

/// <summary>
/// Creates and upgrades the schema <c>prism_workflow</c> from the scripts embedded in this package.
/// </summary>
/// <remarks>
/// <para>
/// Run it at deployment, with a login that may create roles and schemas, before the hosts start. It takes
/// a session advisory lock, so two migrators at once apply each script once: the second waits and then
/// finds nothing left to do. Each script runs in its own transaction, as <c>prism_workflow_owner</c>, and
/// is recorded in <c>schema_info</c> with its checksum in the same transaction. A script that was applied
/// and has since changed is refused rather than run again, because a database can only be in one of the
/// two states the two texts describe.
/// </para>
/// <para>
/// It creates the roles <c>prism_workflow_owner</c> and <c>prism_workflow_app</c> when they do not exist.
/// Grant <c>prism_workflow_app</c> to the login the hosts use; the stores <c>SET ROLE</c> to it.
/// </para>
/// </remarks>
public sealed class WorkflowMigrator
{
    private const long LockKey = 0x7072_6973_6d77_6631; // "prismwf1"

    private readonly string _connectionString;
    private readonly ILogger _logger;
    private readonly IReadOnlyList<MigrationScript> _scripts;

    public WorkflowMigrator(string connectionString, ILogger<WorkflowMigrator>? logger = null)
        : this(connectionString, EmbeddedScripts(), logger)
    {
    }

    /// <summary>For tests: a migrator over scripts other than the embedded ones.</summary>
    internal WorkflowMigrator(string connectionString, IReadOnlyList<MigrationScript> scripts, ILogger<WorkflowMigrator>? logger = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        _connectionString = connectionString;
        _scripts = [.. scripts.OrderBy(s => s.Version)];
        _logger = (ILogger?)logger ?? NullLogger.Instance;
    }

    /// <summary>The scripts this package carries, oldest first.</summary>
    public static IReadOnlyList<MigrationScript> EmbeddedScripts()
    {
        Assembly assembly = typeof(WorkflowMigrator).Assembly;
        const string prefix = "Prism.Workflows.Stores.PostgreSql.Migrations.";
        var scripts = new List<MigrationScript>();
        foreach (string resource in assembly.GetManifestResourceNames().Where(n => n.StartsWith(prefix, StringComparison.Ordinal)))
        {
            string name = resource[prefix.Length..^".sql".Length];
            int version = int.Parse(name[..name.IndexOf('_', StringComparison.Ordinal)], System.Globalization.CultureInfo.InvariantCulture);
            using Stream stream = assembly.GetManifestResourceStream(resource)!;
            using var reader = new StreamReader(stream, Encoding.UTF8);
            scripts.Add(new MigrationScript(version, name, reader.ReadToEnd()));
        }

        return [.. scripts.OrderBy(s => s.Version)];
    }

    /// <summary>Applies every script the database has not had, in order.</summary>
    public async Task<MigrationResult> MigrateAsync(CancellationToken cancellationToken = default)
    {
        await using var connection = new NpgsqlConnection(_connectionString);
        await connection.OpenAsync(cancellationToken).ConfigureAwait(false);

        await ExecuteAsync(connection, null, $"SELECT pg_advisory_lock({LockKey})", cancellationToken).ConfigureAwait(false);
        try
        {
            await BootstrapAsync(connection, cancellationToken).ConfigureAwait(false);

            // The owner is held to the row-level security it creates; the migrator acts in the system scope.
            await ExecuteAsync(connection, null,
                $"SELECT set_config('{PostgreSqlSchema.ScopeSetting}', '{PostgreSqlSchema.SystemScope}', false)", cancellationToken).ConfigureAwait(false);

            Dictionary<int, (string Name, string Checksum)> applied = await AppliedAsync(connection, cancellationToken).ConfigureAwait(false);
            int from = applied.Count == 0 ? 0 : applied.Keys.Max();
            var done = new List<string>();

            foreach (MigrationScript script in _scripts)
            {
                if (applied.TryGetValue(script.Version, out (string Name, string Checksum) recorded))
                {
                    if (!string.Equals(recorded.Checksum, script.Checksum, StringComparison.OrdinalIgnoreCase))
                    {
                        throw new MigrationChecksumException(
                            $"Script {script.Version} ('{recorded.Name}') was applied with checksum {recorded.Checksum}, and the script this " +
                            $"package carries now has {script.Checksum}. A script is never changed once released; add a new one.");
                    }

                    continue;
                }

                await using NpgsqlTransaction transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
                await ExecuteAsync(connection, transaction, $"SET LOCAL ROLE {PostgreSqlSchema.OwnerRole}", cancellationToken).ConfigureAwait(false);
                await ExecuteAsync(connection, transaction, script.Sql, cancellationToken).ConfigureAwait(false);
                await using (NpgsqlCommand record = PostgreSqlWorkflowDatabase.Command(connection, transaction,
                    "INSERT INTO prism_workflow.schema_info (version, name, checksum, applied_at) VALUES (@version, @name, @checksum, now())",
                    ("version", script.Version), ("name", script.Name), ("checksum", script.Checksum)))
                {
                    await record.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }

                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                _logger.LogInformation("Applied Prism AI Workflow schema script {Version} {Name}.", script.Version, script.Name);
                done.Add(script.Name);
            }

            int to = Math.Max(from, _scripts.Count == 0 ? 0 : _scripts.Max(s => s.Version));
            return new MigrationResult(from, to, done);
        }
        finally
        {
            await ExecuteAsync(connection, null, $"SELECT pg_advisory_unlock({LockKey})", CancellationToken.None).ConfigureAwait(false);
        }
    }

    private static async Task BootstrapAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using NpgsqlTransaction transaction = await connection.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
        await ExecuteAsync(connection, transaction, $"""
            DO $roles$
            BEGIN
                -- Roles belong to the cluster, so migrators of two databases can race here.
                BEGIN
                    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{PostgreSqlSchema.OwnerRole}') THEN
                        CREATE ROLE {PostgreSqlSchema.OwnerRole} NOLOGIN;
                    END IF;
                EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL;
                END;
                BEGIN
                    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{PostgreSqlSchema.ApplicationRole}') THEN
                        CREATE ROLE {PostgreSqlSchema.ApplicationRole} NOLOGIN;
                    END IF;
                EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL;
                END;
                IF NOT pg_has_role(current_user, '{PostgreSqlSchema.OwnerRole}', 'MEMBER') THEN
                    EXECUTE format('GRANT {PostgreSqlSchema.OwnerRole} TO %I', current_user);
                END IF;
            END
            $roles$;
            CREATE SCHEMA IF NOT EXISTS {PostgreSqlSchema.Name} AUTHORIZATION {PostgreSqlSchema.OwnerRole};
            SET LOCAL ROLE {PostgreSqlSchema.OwnerRole};
            CREATE TABLE IF NOT EXISTS {PostgreSqlSchema.Name}.schema_info (
                version integer PRIMARY KEY,
                name text NOT NULL,
                checksum text NOT NULL,
                applied_at timestamptz NOT NULL DEFAULT now()
            );
            """, cancellationToken).ConfigureAwait(false);
        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task<Dictionary<int, (string, string)>> AppliedAsync(NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        await using NpgsqlCommand command = PostgreSqlWorkflowDatabase.Command(connection, "SELECT version, name, checksum FROM prism_workflow.schema_info");
        var applied = new Dictionary<int, (string, string)>();
        await using NpgsqlDataReader reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            applied[reader.GetInt32(0)] = (reader.GetString(1), reader.GetString(2));
        }

        return applied;
    }

    private static async Task ExecuteAsync(NpgsqlConnection connection, NpgsqlTransaction? transaction, string sql, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand(sql, connection, transaction);
        await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }
}
