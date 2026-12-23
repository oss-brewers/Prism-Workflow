# PrismAI.Workflow.Stores.PostgreSql

PostgreSQL implementations of every Prism AI Workflow store, over Npgsql.

```csharp
// Once, at deployment, with a login that may create roles and schemas:
await new WorkflowMigrator(adminConnectionString).MigrateAsync();

// In the host:
services.AddWorkflowHost(configuration)
        .AddPostgreSqlStores(connectionString);
```

- **Schema.** `prism_workflow`, created and changed only by `WorkflowMigrator`, from versioned scripts embedded in
  this package and recorded with their checksums in `prism_workflow.schema_info`. A changed script is refused. The
  host refuses to start against a schema version it does not support. There is no `EnsureCreated`.
- **Roles.** `prism_workflow_owner` owns the schema; `prism_workflow_app` may read and write rows and nothing else.
  Each connection the stores open takes the application role (`PostgreSqlStoreOptions.ApplicationRole`).
- **Tenancy.** Every table has row-level security enabled and forced. A connection says the tenant of the current
  `TenantScope`, or that it runs in the system scope; a tenant sees and changes its own rows only. A store call made
  outside any scope is refused (`PostgreSqlStoreOptions.RequireTenantScope`).
- **Sequences and claims.** Event sequences are assigned in the store under a lock on the instance. Instances,
  expired approvals and expired waits are claimed with `FOR UPDATE SKIP LOCKED`.
- **Erasure.** Every store deletes by instance and by tenant.
