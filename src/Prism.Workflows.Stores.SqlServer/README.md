# Prism AI Workflow - SQL Server stores

SQL Server stores for [Prism AI Workflow](https://github.com/oss-brewers/Prism-Workflow), over EF Core.

`PrismAI.Workflow` ships in-memory stores so that it runs on its own. This package replaces them with
durable ones: instances, events, logs, approvals, request-port requests, gate policies, audit, blobs and
workflow checkpoints. The stores pass the same contract suite as the in-memory ones
(`PrismAI.Workflow.Testing`), so the runtime cannot tell them apart.

```bash
dotnet add package PrismAI.Workflow.Stores.SqlServer
```

## Use

Register the stores after the workflow host. They displace the in-memory defaults, and a second call
replaces the first:

```csharp
using Prism.Workflows.Stores.SqlServer;

builder.Services
    .AddWorkflowHost(builder.Configuration)
    .AddBackgroundServices();

builder.Services.AddSqlServerStores(
    builder.Configuration.GetConnectionString("PrismAIWorkflow")!,
    ensureDatabaseCreated: false);
```

`ensureDatabaseCreated: true` creates the database and its tables at startup, which suits development
and tests. In production, create the schema ahead of the deployment.

The host must not run in invariant globalization mode: `Microsoft.Data.SqlClient` refuses to open a
connection there. Set `<InvariantGlobalization>false</InvariantGlobalization>` in the host's project file.
`AddSqlServerStores` checks this at startup and says so, rather than failing on the first query.
