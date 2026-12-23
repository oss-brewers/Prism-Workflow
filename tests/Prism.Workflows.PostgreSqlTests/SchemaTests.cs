using Npgsql;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Stores.PostgreSql;
using Xunit;

namespace Prism.Workflows.PostgreSqlTests;

[Collection(PostgreSqlCollection.Name)]
public class MigrationTests(PostgreSqlFixture fx)
{
    [RequiresDockerFact]
    public async Task An_empty_database_reaches_the_current_version()
    {
        string db = await fx.NewDatabaseAsync();

        MigrationResult result = await new WorkflowMigrator(db).MigrateAsync();

        Assert.Equal(0, result.FromVersion);
        Assert.Equal(PostgreSqlSchema.CurrentVersion, result.ToVersion);
        Assert.Equal(WorkflowMigrator.EmbeddedScripts().Select(s => s.Name), result.Applied);
        Assert.Equal(PostgreSqlSchema.Tables.Order(), (await TablesAsync(db)).Order());
    }

    [RequiresDockerFact]
    public async Task A_second_run_changes_nothing()
    {
        string db = await fx.NewDatabaseAsync();
        await new WorkflowMigrator(db).MigrateAsync();

        MigrationResult again = await new WorkflowMigrator(db).MigrateAsync();

        Assert.Empty(again.Applied);
        Assert.Equal(PostgreSqlSchema.CurrentVersion, again.FromVersion);
    }

    [RequiresDockerFact]
    public async Task Two_migrators_at_once_apply_each_script_once()
    {
        string db = await fx.NewDatabaseAsync();

        MigrationResult[] results = await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => new WorkflowMigrator(db).MigrateAsync()));

        Assert.Equal(WorkflowMigrator.EmbeddedScripts().Count, results.Sum(r => r.Applied.Count));
        await using var connection = new NpgsqlConnection(db);
        await connection.OpenAsync();
        await using var count = new NpgsqlCommand("SELECT count(*) FROM prism_workflow.schema_info", connection);
        Assert.Equal((long)WorkflowMigrator.EmbeddedScripts().Count, (long)(await count.ExecuteScalarAsync())!);
    }

    [RequiresDockerFact]
    public async Task A_changed_script_is_detected()
    {
        string db = await fx.NewDatabaseAsync();
        await new WorkflowMigrator(db).MigrateAsync();
        MigrationScript[] changed = [.. WorkflowMigrator.EmbeddedScripts().Select((s, i) => i == 0 ? s with { Sql = s.Sql + "\n-- edited" } : s)];

        await Assert.ThrowsAsync<MigrationChecksumException>(() => new WorkflowMigrator(db, changed).MigrateAsync());
    }

    [RequiresDockerFact]
    public async Task The_schema_guard_refuses_a_database_at_another_version()
    {
        string db = await fx.NewDatabaseAsync();
        var options = new PostgreSqlStoreOptions { ConnectionString = db };
        await using var access = new PostgreSqlWorkflowDatabase(options);
        var guard = new PostgreSqlSchemaGuard(access);

        await Assert.ThrowsAsync<UnsupportedSchemaVersionException>(() => guard.VerifyAsync());

        await new WorkflowMigrator(db).MigrateAsync();
        await guard.VerifyAsync();

        await using (var connection = new NpgsqlConnection(db))
        {
            await connection.OpenAsync();
            await using var future = new NpgsqlCommand(
                "SELECT set_config('prism_workflow.scope', 'system', false); INSERT INTO prism_workflow.schema_info (version, name, checksum) VALUES (99, '0099_future', 'x')",
                connection);
            await future.ExecuteNonQueryAsync();
        }

        UnsupportedSchemaVersionException newer = await Assert.ThrowsAsync<UnsupportedSchemaVersionException>(() => guard.VerifyAsync());
        Assert.Contains("newer", newer.Message, StringComparison.Ordinal);
    }

    private static async Task<List<string>> TablesAsync(string db)
    {
        await using var connection = new NpgsqlConnection(db);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand("SELECT tablename FROM pg_tables WHERE schemaname = 'prism_workflow'", connection);
        var tables = new List<string>();
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            tables.Add(reader.GetString(0));
        }

        return tables;
    }
}

[Collection(PostgreSqlCollection.Name)]
public class DatabaseRoleTests(PostgreSqlFixture fx)
{
    [RequiresDockerTheory]
    [InlineData("CREATE TABLE prism_workflow.intruder (id int)")]
    [InlineData("ALTER TABLE prism_workflow.instances ADD COLUMN intruder int")]
    [InlineData("DROP TABLE prism_workflow.events")]
    [InlineData("ALTER TABLE prism_workflow.instances DISABLE ROW LEVEL SECURITY")]
    [InlineData("DROP POLICY tenant_select ON prism_workflow.instances")]
    [InlineData("TRUNCATE prism_workflow.audit")]
    public async Task The_application_role_cannot_change_the_schema(string ddl)
    {
        await using var connection = new NpgsqlConnection(fx.ConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand($"SET ROLE {PostgreSqlSchema.ApplicationRole}; {ddl}", connection);

        PostgresException refused = await Assert.ThrowsAsync<PostgresException>(() => command.ExecuteNonQueryAsync());
        Assert.Contains(refused.SqlState, new[] { PostgresErrorCodes.InsufficientPrivilege, "42501" });
    }
}

[Collection(PostgreSqlCollection.Name)]
public class RowLevelSecurityTests(PostgreSqlFixture fx)
{
    /// <summary>A table added without its policies fails here, before any data can leak through it.</summary>
    [RequiresDockerFact]
    public async Task Every_table_of_the_schema_forces_row_level_security_with_four_policies()
    {
        await using var connection = new NpgsqlConnection(fx.ConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            """
            SELECT c.relname, c.relrowsecurity, c.relforcerowsecurity,
                   (SELECT array_agg(p.cmd ORDER BY p.cmd) FROM pg_policies p WHERE p.schemaname = n.nspname AND p.tablename = c.relname)
            FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'prism_workflow' AND c.relkind = 'r'
            """, connection);
        var seen = new List<string>();
        await using var reader = await command.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            string table = reader.GetString(0);
            seen.Add(table);
            Assert.True(reader.GetBoolean(1), $"{table} has row-level security enabled");
            Assert.True(reader.GetBoolean(2), $"{table} forces row-level security on its owner");
            string[] commands = reader.IsDBNull(3) ? [] : reader.GetFieldValue<string[]>(3);
            Assert.Equal(["DELETE", "INSERT", "SELECT", "UPDATE"], commands);
        }

        Assert.Equal(PostgreSqlSchema.Tables.Order(), seen.Order());
    }

    /// <summary>
    /// With the application role and one tenant's setting, raw SQL with no WHERE clause reads, changes and
    /// deletes that tenant's rows alone, whatever table.
    /// </summary>
    [RequiresDockerFact]
    public async Task Raw_sql_as_the_application_role_never_reaches_another_tenants_rows()
    {
        string a = $"tenant-{Guid.NewGuid():N}";
        string b = $"tenant-{Guid.NewGuid():N}";
        var stores = Scoped.All(fx.Database, new Testing.StoreContractContext("rls"));
        foreach (string tenant in new[] { a, b })
        {
            using (TenantScope.Begin(tenant))
            {
                var instance = await stores.Instances!.CreateAsync(new CreateInstanceRequest
                {
                    InstanceId = $"inst-{Guid.NewGuid():N}", TenantId = tenant, WorkflowName = "rls", WorkflowVersion = "1"
                }, default);
                await stores.Events!.AppendAndAssignAsync([new EventEnvelope
                {
                    InstanceId = instance.InstanceId, Sequence = 0, EventType = "rls", TenantId = tenant, PayloadJson = "{}", OccurredAt = DateTimeOffset.UtcNow
                }], default);
                await stores.Audit!.WriteAsync(new Core.AuditEntry { Action = "rls", InstanceId = instance.InstanceId, ActorId = "x", OccurredAt = DateTimeOffset.UtcNow }, default);
                await stores.Cache!.SetAsync($"rls-{tenant}", 1, null, default);
            }
        }

        await using var connection = new NpgsqlConnection(fx.ConnectionString);
        await connection.OpenAsync();
        await Exec(connection, $"SET ROLE {PostgreSqlSchema.ApplicationRole}; SELECT set_config('prism_workflow.tenant_id', '{a}', false)");

        foreach (string table in new[] { "instances", "events", "audit", "cache" })
        {
            Assert.Equal(0L, await Count(connection, $"SELECT count(*) FROM prism_workflow.{table} WHERE tenant_id = '{b}'"));
            Assert.True(await Count(connection, $"SELECT count(*) FROM prism_workflow.{table} WHERE tenant_id = '{a}'") >= 1);
        }

        await Exec(connection, "UPDATE prism_workflow.instances SET status = 'Cancelled'");
        await Exec(connection, "DELETE FROM prism_workflow.events");
        await Exec(connection, "DELETE FROM prism_workflow.cache");
        await Assert.ThrowsAsync<PostgresException>(() => Exec(connection,
            $"INSERT INTO prism_workflow.audit (tenant_id, action, actor_id, occurred_at) VALUES ('{b}', 'forged', 'x', now())"));

        // A connection that says no tenant and no scope sees nothing at all.
        await Exec(connection, "SELECT set_config('prism_workflow.tenant_id', '', false)");
        Assert.Equal(0L, await Count(connection, "SELECT count(*) FROM prism_workflow.instances"));

        using (TenantScope.BeginSystem("check"))
        {
            Assert.Equal(1L, await fx.Database.ScalarAsync($"SELECT count(*) FROM prism_workflow.instances WHERE tenant_id = '{b}' AND status = 'Pending'", default));
            Assert.Equal(1L, await fx.Database.ScalarAsync($"SELECT count(*) FROM prism_workflow.events WHERE tenant_id = '{b}'", default));
            Assert.Equal(1L, await fx.Database.ScalarAsync($"SELECT count(*) FROM prism_workflow.cache WHERE tenant_id = '{b}'", default));
            Assert.Equal(0L, await fx.Database.ScalarAsync($"SELECT count(*) FROM prism_workflow.events WHERE tenant_id = '{a}'", default));
            await fx.Database.ExecuteAsync($"UPDATE prism_workflow.instances SET status = 'Cancelled' WHERE tenant_id IN ('{a}', '{b}')", default);
        }
    }

    [RequiresDockerFact]
    public async Task A_store_call_outside_any_scope_is_refused()
    {
        var store = new PostgreSqlInstanceStore(fx.Database, TimeProvider.System);

        InvalidOperationException refused = await Assert.ThrowsAsync<InvalidOperationException>(() => store.GetAsync("anything", default).AsTask());
        Assert.Contains("TenantScope", refused.Message, StringComparison.Ordinal);
    }

    private static async Task Exec(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<long> Count(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return (long)(await command.ExecuteScalarAsync())!;
    }
}
