using System.Text.RegularExpressions;
using Npgsql;
using Prism.Workflows.Abstractions;

namespace Prism.Workflows.Stores.PostgreSql;

/// <summary>
/// The stores' connections. Each connection, before it is used, takes the application role and says the
/// tenant of the current <see cref="TenantScope"/>, or that it runs in the system scope, so that
/// row-level security shows it that tenant's rows alone.
/// </summary>
/// <remarks>
/// The settings are made at session level as the connection is opened. Npgsql resets a pooled
/// connection (<c>DISCARD ALL</c>) before it is used again, so nothing leaks from one operation to the next.
/// </remarks>
public sealed partial class PostgreSqlWorkflowDatabase : IAsyncDisposable, IDisposable
{
    private readonly NpgsqlDataSource _source;
    private readonly string? _role;
    private readonly bool _requireScope;
    private volatile bool _killed;

    public PostgreSqlWorkflowDatabase(PostgreSqlStoreOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.ConnectionString);

        _source = NpgsqlDataSource.Create(options.ConnectionString);
        _role = string.IsNullOrWhiteSpace(options.ApplicationRole) ? null : options.ApplicationRole;
        if (_role is not null && !Identifier().IsMatch(_role))
        {
            throw new ArgumentException($"'{_role}' is not a role name.", nameof(options));
        }

        _requireScope = options.RequireTenantScope;
        Options = options;
    }

    public PostgreSqlStoreOptions Options { get; }

    /// <summary>The data source, for a component of this package's family that needs its own connection (the listener of the messaging package).</summary>
    internal NpgsqlDataSource DataSource => _source;

    /// <summary>A connection that acts for the current scope.</summary>
    /// <exception cref="InvalidOperationException">There is no scope and the options require one.</exception>
    public async Task<NpgsqlConnection> OpenAsync(CancellationToken cancellationToken)
    {
        if (_killed)
        {
            throw new InvalidOperationException("This replica's database access was stopped, as a process that died stops.");
        }

        TenantScopeValue? scope = TenantScope.Current;
        if (scope is null && _requireScope)
        {
            throw new InvalidOperationException(
                "A Prism AI Workflow store was called outside any TenantScope. Every entry point sets one: " +
                "TenantScope.Begin(tenant) for one tenant's work, TenantScope.BeginSystem(reason) for work that spans tenants. " +
                "Set PostgreSqlStoreOptions.RequireTenantScope to false only for a single-tenant host.");
        }

        // No scope, when allowed, is the system scope: a single-tenant host that never sets one.
        string tenant = scope?.TenantId ?? string.Empty;
        string mode = scope is null || scope.IsSystem ? PostgreSqlSchema.SystemScope : string.Empty;

        NpgsqlConnection connection = await _source.OpenConnectionAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            string settings =
                $"SELECT set_config('{PostgreSqlSchema.TenantSetting}', @tenant, false), set_config('{PostgreSqlSchema.ScopeSetting}', @scope, false)";
            await using var command = new NpgsqlCommand(_role is null ? settings : $"SET ROLE {_role}; {settings}", connection);
            command.Parameters.AddWithValue("tenant", tenant);
            command.Parameters.AddWithValue("scope", mode);
            await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>A command on the connection with the parameters given; a null value is sent as SQL NULL.</summary>
    public static NpgsqlCommand Command(NpgsqlConnection connection, string sql, params (string Name, object? Value)[] parameters)
    {
        ArgumentNullException.ThrowIfNull(parameters);
        var command = new NpgsqlCommand(sql, connection);
        foreach ((string name, object? value) in parameters)
        {
            command.Parameters.AddWithValue(name, value ?? DBNull.Value);
        }

        return command;
    }

    /// <summary>A command inside a transaction.</summary>
    public static NpgsqlCommand Command(NpgsqlConnection connection, NpgsqlTransaction transaction, string sql, params (string Name, object? Value)[] parameters)
    {
        NpgsqlCommand command = Command(connection, sql, parameters);
        command.Transaction = transaction;
        return command;
    }

    /// <summary>Runs a statement on a connection of its own and returns the number of rows it changed.</summary>
    public async Task<int> ExecuteAsync(string sql, CancellationToken cancellationToken, params (string Name, object? Value)[] parameters)
    {
        await using NpgsqlConnection connection = await OpenAsync(cancellationToken).ConfigureAwait(false);
        await using NpgsqlCommand command = Command(connection, sql, parameters);
        return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Runs a query on a connection of its own and maps each row.</summary>
    public async Task<List<T>> QueryAsync<T>(
        string sql, Func<NpgsqlDataReader, T> map, CancellationToken cancellationToken, params (string Name, object? Value)[] parameters)
    {
        await using NpgsqlConnection connection = await OpenAsync(cancellationToken).ConfigureAwait(false);
        await using NpgsqlCommand command = Command(connection, sql, parameters);
        return await ReadAllAsync(command, map, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Runs a query that returns one value.</summary>
    public async Task<object?> ScalarAsync(string sql, CancellationToken cancellationToken, params (string Name, object? Value)[] parameters)
    {
        await using NpgsqlConnection connection = await OpenAsync(cancellationToken).ConfigureAwait(false);
        await using NpgsqlCommand command = Command(connection, sql, parameters);
        object? value = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return value is DBNull ? null : value;
    }

    public static async Task<List<T>> ReadAllAsync<T>(NpgsqlCommand command, Func<NpgsqlDataReader, T> map, CancellationToken cancellationToken)
    {
        var rows = new List<T>();
        await using NpgsqlDataReader reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            rows.Add(map(reader));
        }

        return rows;
    }

    /// <summary>Refuses every further connection, as a process that died makes none: for tests that kill a replica.</summary>
    internal void Kill() => _killed = true;

    public ValueTask DisposeAsync() => _source.DisposeAsync();

    public void Dispose() => _source.Dispose();

    [GeneratedRegex("^[a-z_][a-z0-9_]*$")]
    private static partial Regex Identifier();
}

/// <summary>Reading helpers for nullable columns.</summary>
internal static class Read
{
    public static string? Text(this NpgsqlDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal);

    public static DateTimeOffset At(this NpgsqlDataReader reader, int ordinal) => reader.GetFieldValue<DateTimeOffset>(ordinal);

    public static DateTimeOffset? AtOrNull(this NpgsqlDataReader reader, int ordinal)
        => reader.IsDBNull(ordinal) ? null : reader.GetFieldValue<DateTimeOffset>(ordinal);

    public static int? IntOrNull(this NpgsqlDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetInt32(ordinal);

    public static TimeSpan? SpanOrNull(this NpgsqlDataReader reader, int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetFieldValue<TimeSpan>(ordinal);
}
