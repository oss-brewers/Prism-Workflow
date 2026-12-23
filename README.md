# <img src="assets/icon.png" alt="" width="40" height="40" align="top"/> Prism AI Workflow

[![CI](https://github.com/oss-brewers/Prism-Workflow/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/oss-brewers/Prism-Workflow/actions/workflows/ci.yml)
[![Container](https://github.com/oss-brewers/Prism-Workflow/actions/workflows/container.yml/badge.svg?branch=master)](https://github.com/oss-brewers/Prism-Workflow/actions/workflows/container.yml)
[![NuGet](https://img.shields.io/nuget/vpre/PrismAI.Workflow?logo=nuget&label=nuget)](https://www.nuget.org/packages/PrismAI.Workflow)
[![.NET 11](https://img.shields.io/badge/.NET-11.0-512BD4?logo=dotnet)](https://dotnet.microsoft.com/download/dotnet/11.0)
[![Agent Framework 1.29.0](https://img.shields.io/badge/Agent%20Framework-1.29.0-0078D4)](https://www.nuget.org/packages/Microsoft.Agents.AI.Workflows/1.29.0)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)

Prism AI Workflow is a .NET workflow runtime and HTTP host for durable, observable workflow instances. It provides workflow version resolution, bounded concurrency, retries, checkpoints, approvals, event history, server-sent events, a topic event broker for event-driven pipelines, cancellation, reruns, and redacted audit/logging surfaces.

The runtime is built on Microsoft Agent Framework workflows. Stores are exposed through interfaces so the in-memory implementation can be replaced by durable persistence without changing workflow definitions.

The solution is split in two. `Prism.Workflows` is the reusable, headless framework: runtime, dispatch, executors, middleware, in-memory store defaults, and the HTTP API. `Prism.Workflows.Service` is the deployable host: the control-plane UI and the startup wiring that selects the infrastructure adapters — `Prism.Workflows.Stores.SqlServer`, `Prism.Workflows.Cache.Redis` and `Prism.Workflows.Messaging.RabbitMQ`, each a project of its own beside the framework. Referencing the library alone gives a working API host with no UI and no infrastructure dependencies. `Prism.Workflows.Testing` holds the store contracts every implementation is held to, so a new provider can prove itself against the same cases the in-memory and SQL Server stores pass.

## Install

`PrismAI.Workflow`, the framework library, is published to nuget.org. Its assemblies and namespaces are `Prism.Workflows`. No feed configuration and no credential are needed:

```bash
dotnet add package PrismAI.Workflow
```

A storage provider's own tests can use the store contracts, published alongside:

```bash
dotnet add package PrismAI.Workflow.Testing
```

The infrastructure adapters are published too, one package each, so a host can swap the in-memory defaults for durable, shared infrastructure without building them itself:

```bash
dotnet add package PrismAI.Workflow.Stores.PostgreSql   # PostgreSQL stores, migrations, row-level security
dotnet add package PrismAI.Workflow.Messaging.PostgreSql # control channel, SSE backplane, broker over LISTEN/NOTIFY
dotnet add package PrismAI.Workflow.Stores.SqlServer    # SQL Server stores over EF Core
dotnet add package PrismAI.Workflow.Cache.Redis         # cache, SSE backplane, control channel
dotnet add package PrismAI.Workflow.Messaging.RabbitMQ  # topic-exchange event broker
```

All seven packages share one version. With the two PostgreSQL packages, a deployment of several replicas needs PostgreSQL and nothing else. `Prism.Workflows.Service`, the reference host, is not published.

| Workflow | Trigger | What it does |
| --- | --- | --- |
| `CI (Build, Test and Pack)` | every push and pull request | Builds, tests, and packs every package as a `<gitversion>-ci.<run>` workflow artifact. Never publishes |
| `Package (Publish to nuget.org)` | `v*` tag or manual dispatch | Tests, then publishes every package and its symbols to nuget.org through trusted publishing |

nuget.org versions are permanent, so nothing is published per commit. A prerelease for integration work is a prerelease tag (`v1.1.0-beta.1`).

## Requirements

- .NET 11 SDK
- Access to the configured NuGet feeds in `nuget.config`

## Quick Start

Build and test the repository from its root:

```bash
dotnet restore Prism.Workflows.slnx
dotnet build Prism.Workflows.slnx
dotnet test Prism.Workflows.slnx
```

Start the HTTP host:

```bash
dotnet run --project src/Prism.Workflows.Service/Prism.Workflows.Service.csproj
```

### Run the container

Build and run the API image locally:

```bash
docker build -t prism-workflow .
docker run --rm -p 8080:8080 prism-workflow
```

The `Container (Publish to GHCR)` workflow publishes `ghcr.io/oss-brewers/prism-workflow` on pushes to `master`, `v*` tags, and manual workflow dispatch. It uses the workflow's `GITHUB_TOKEN`; no additional registry secret is required. Pull the published image with:

```bash
docker pull ghcr.io/oss-brewers/prism-workflow:latest
```

The host exposes liveness and readiness probes:

```bash
curl http://localhost:5000/health/live
curl http://localhost:5000/health/ready
```

The API project is intentionally a host shell. Register one or more workflow definitions in the application's service configuration before starting instances:

```csharp
builder.Services
  .AddPrism(builder.Configuration)
  .AddWorkflow<OrderWorkflow>();
```

`OrderWorkflow` must implement `IWorkflowDefinition` or `IWorkflowDefinition<TContext, TResult>`. Use `WorkflowBuildContext.Node(...)` to attach host executors and declare approval gates.

There are two ways to author a workflow, and both produce an `IWorkflowDefinition` on the same
runtime: **in C#**, as above, or **as a JSON document** ([Authoring with the DSL](#authoring-with-the-dsl)
below). Code computes, documents compose; a host can run both at once. The wiki covers both:
[Authoring a workflow](docs/wiki.md#authoring-a-workflow) and
[Authoring with the DSL](docs/wiki.md#authoring-with-the-dsl).

### Declaring executor gates

A node attached with no gate block runs autonomously. Pass a gate block to require a human decision, either always or under a predicate:

```csharp
public ValueTask<Workflow> BuildAsync(WorkflowBuildContext context, CancellationToken cancellationToken)
{
    ExecutorBinding validate = context.Node(new Validate("validate"));           // autonomous

    ExecutorBinding notify = context.Node(new Notify("notify"), gate => gate
        .Mode(ExecutionMode.RequireApproval)
        .AssignTo("group:ops")
        .ExpiresAfter(TimeSpan.FromHours(4)));

    ExecutorBinding settle = context.Node(new Settle("settle"), gate => gate
        .When<OrderContext>(order => order.Amount > 25_000m)
        .Reason("RegulatedSettlement")
        .RequireApprovers(2)
        .Locked());                                                              // tenants may not weaken this

    // ...
}
```

Every gated node is configurable per tenant at run time unless the author calls `.Locked()`. A locked gate is a floor, not a freeze: a tenant may still tighten it. `RawNode(...)` bindings run outside the executor pipeline and cannot be gated at all.

## Hosting the framework in your own service

`Prism.Workflows` is a library, not an application. It brings the runtime, dispatcher, executors, middleware, in-memory store defaults, and the whole HTTP API — but no UI, no database, and no `Program.cs`. `src/Prism.Workflows.Service` is the reference host that wraps it, and is the pattern to copy.

### API only

Reference the package, register the framework, and map the API:

```csharp
WebApplicationBuilder builder = WebApplication.CreateBuilder(args);

builder.Services
    .AddWorkflowHost(builder.Configuration)   // runtime, stores, API services
    .AddBuiltInMiddleware()                   // OpenTelemetry, request logging (LLM drift: frozen, off by default)
    .AddBackgroundServices()                  // dispatcher, expiry sweeper, retention, drain
    .AddWorkflow<OrderWorkflow>();

WebApplication app = builder.Build();
app.UseAuthentication();
app.UseAuthorization();
app.MapWorkflowApi(WorkflowApiGroups.All, authorizationPolicy: "workflow-callers");
app.Run();
```

The component adds no authentication: the host authenticates and names the policy every route requires, and
mapping with no policy is refused unless `WorkflowApiOptions.AllowAnonymous` says the host is a development host.
The caller's tenant is its `tenant_id` claim, and every route that takes an identifier answers 404 for another
tenant's instance or approval. Map only the groups you want — `WorkflowApiGroups.Approvals | WorkflowApiGroups.Instances`
exposes the approval queue and instance reads without start, rerun, diagnostics or subscriptions.

For a shared database, add `.AddPostgreSqlStores(connectionString)` and `.AddPostgreSqlMessaging()`, and run
`WorkflowMigrator` once per release under an owner role. Every store call then needs a tenant scope, which the
runtime sets on every path it takes; code of your own that calls a store directly enters `TenantScope.Begin(tenant)`.

`AddWorkflowHost` registers every store behind `TryAdd`, so anything you register first wins. `AddBackgroundServices` is what actually executes instances — without it, instances are created and stay `Pending`, unless a start sets `ClaimImmediately`. `AddBackgroundServices(s => s.Retention = false)` and the like switch single services off, for processes with roles.

### Embedding it beneath your own platform

A platform that keeps workflows in its own database, compiles them from a canvas, and owns its
tenants can embed Prism AI Workflow as the engine. Prism AI Workflow still owns the run, but the platform decides which
workflows exist and who may use them.

```csharp
builder.Services
    .AddWorkflowHost(builder.Configuration)
    .AddBackgroundServices()
    .AddWorkflowSource<CanvasCatalog>();   // IWorkflowDefinitionSource: asked for what was not registered

// In a definition, or in the graph a canvas compiler produces:
ExecutorBinding review  = context.Node(compiledExecutor, gate => gate.Mode(ExecutionMode.RequireApproval));
ExecutorBinding approve = context.Gate<OrderContext>("approve", gate => gate.Mode(ExecutionMode.RequireApproval));
ExecutorBinding agent   = context.RawNode(myAgent.BindAsExecutor());
```

- **Run-time sources.** A source answers for any workflow the host was not composed with. It can
  mark a definition private to one tenant, and other tenants are then told the workflow does not
  exist. Its runs resume and retry on any replica.
- **Framework executors.** `Node(Executor)` gives any Agent Framework executor a gate, executor
  middleware and an unchanged event stream. `Gate<T>` gates what cannot be wrapped (agents, ports,
  sub-workflows) from in front.
- **Engine events.** Every engine event is recorded: agent output streams as `agent.update` (stored
  too, with sequences, when a workflow sets `NotificationPolicy.LogAgentUpdates`), and responses are
  stored as `agent.response`. An executor's own event keeps its public properties.
- **Request ports.** A request parks the instance with no process holding it. `IInstanceControl.RespondAsync`
  answers it on any replica, and the run resumes from the checkpoint that holds the request.
- **Resumption.** Every continuation — an approval, an answer, a retry, a lost lease — resumes from
  the last checkpoint the run recorded, not from its input.
- **Interactive starts and roles.** `StartInstanceRequest.ClaimImmediately` claims a new instance on
  the replica that accepted it; `AddBackgroundServices(select)` runs only the background services a
  process's role needs.
- **Your own stores.** `PrismAI.Workflow.Testing` proves them against the same contracts the
  in-memory and SQL Server stores pass.

The wiki chapter [Embedding Prism Workflow](docs/wiki.md#embedding-prism-workflow) has the contract and its limits.

### The run-time registry

The registry resolves a workflow by name, and optionally version, for the tenant a request acts
for. A source only has to answer one question:

```csharp
public sealed class CanvasCatalog(ICanvasStore canvases, ICanvasCompiler compiler) : IWorkflowDefinitionSource
{
    public async ValueTask<ResolvedWorkflow?> FindAsync(WorkflowLookup lookup, CancellationToken ct)
        => await canvases.FindPublishedAsync(lookup.Name, lookup.Version, lookup.TenantId, ct) is { } canvas
            ? new ResolvedWorkflow(compiler.Compile(canvas)) { TenantId = canvas.OwnerTenantId }  // null = shared
            : null;                                                                                // null = no such workflow
}
```

| Behaviour | What happens |
| --- | --- |
| Resolution order | A definition registered at start-up wins, then a definition already held, then the sources in registration order |
| No version asked | Goes to the source every time, because only it knows when "current" moves; that version is then served from the registry's copy |
| Tenant-private | A definition with a `TenantId` is held apart and never served to another tenant; to them it does not exist (`404`) |
| Caching | Up to `Prism:Workflow:Registry:ResolvedCapacity` definitions per replica (default 1,024), least recently used out. Concurrent first lookups share one trip to the source |
| Source returns null | Start returns `404`; a run whose version has gone is dead-stopped |
| Source throws | Start fails with nothing created; a run is rescheduled with the ordinary retry backoff |
| Refused answers | A wrong name, a wrong or missing version, an invalid notification name, or a domain-event trigger (triggers are start-up only) |
| Not changed | `GET /workflows` lists start-up registrations only, and gate policies apply to sourced workflows unchanged |

A source promises that a version never changes, and that it answers after a restart on any replica.
An instance re-resolves its definition on every resume, retry and claim, which is why this is a pull
contract rather than a run-time `Register` call. `IWorkflowRegistry.Invalidate` forgets held
definitions on one replica, for withdrawing a draft.

### Adding a control plane UI

A UI is a separate concern layered on top. `Prism.Workflows.Service` keeps that separation strictly: the control plane is Razor Pages in the host project — a dashboard, a workflow catalog, instance detail with a live graph and event stream, and an approval queue — and it reaches the runtime **only through the public HTTP API**, never by injecting `IInstanceStore` or the runner. That is what keeps the UI honest: anything the UI can do, an API client can do too.

Give the host a composition root that turns the framework on and then substitutes environment-specific infrastructure:

```csharp
public static WorkflowHostBuilder AddPrism(this IServiceCollection services, IConfiguration configuration)
{
    // 1. The framework, with its in-memory defaults.
    WorkflowHostBuilder host = services
        .AddWorkflowHost(configuration)
        .AddBuiltInMiddleware()
        .AddBackgroundServices();

    // 2. The UI, which belongs to the deployable rather than the framework.
    services.AddControlPlane();

    // 3. Concrete infrastructure, when configured, displacing the defaults.
    if (configuration["Prism:SqlServer:ConnectionString"] is { Length: > 0 } sql)
    {
        services.AddSqlServerStores(sql, ensureDatabaseCreated: false);
    }

    if (configuration["Prism:Redis:ConnectionString"] is { Length: > 0 } redis)
    {
        services.AddRedisCache(redis);      // cache adapter: general cache + SSE backplane
    }

    // Messaging is chosen independently of caching.
    if (configuration["Prism:RabbitMq:ConnectionString"] is { Length: > 0 } amqp)
    {
        services.AddRabbitMqMessaging(amqp);   // messaging adapter: domain events + control signals
    }

    return host;
}
```

Then map the API and the UI side by side:

```csharp
builder.Services.AddProblemDetails();
builder.Services.AddPrism(builder.Configuration).AddWorkflow<OrderWorkflow>();

WebApplication app = builder.Build();

app.UseExceptionHandler();
app.UseStatusCodePages();
app.UseStaticFiles();
app.UseRouting();

app.MapWorkflowApi();          // from the library
app.MapControlPlane("/control");  // your Razor Pages
app.MapGet("/health/live", () => Results.Ok(new { status = "live" }));
app.MapGet("/health/ready", () => Results.Ok(new { status = "ready" }));

app.Run();
```

`AddControlPlane` registers the Razor Pages plus a typed `WorkflowApiClient` whose base address defaults to the origin of the request currently being served, so the UI keeps working behind a container port mapping or TLS termination instead of being pinned to one developer machine. Override it with `Prism:ControlPlane:ApiBaseUrl` when the API is hosted separately from the UI.

### Where the line falls

| Concern | Lives in |
| --- | --- |
| Runtime, dispatch, executors, middleware, HTTP API, in-memory defaults, in-process event broker | `Prism.Workflows` |
| Redis Streams bus, Redis broker, control channel | `Prism.Workflows.Cache.Redis` |
| RabbitMQ topic-exchange broker | `Prism.Workflows.Messaging.RabbitMQ` |
| SQL Server stores (EF Core) | `Prism.Workflows.Stores.SqlServer` |
| The rules every store must keep, runnable against any implementation | `Prism.Workflows.Testing` |
| Razor Pages, the SQLite audit-record store, startup wiring that selects the above | your service (`Prism.Workflows.Service`) |

The library carries no Razor, MVC, Entity Framework, or Redis dependency, and an architecture test in the integration suite fails the build if one drifts back in. Splitting a UI host out later is therefore a matter of moving Razor and infrastructure projects, not of untangling the runtime.

With neither connection string set, the whole thing runs on in-memory stores — which is what keeps local development and the integration tests dependency-free, and why that configuration is not suitable for multiple replicas or process-loss recovery. See [Configuration](#configuration).

Note that the reference control plane does not yet expose the per-tenant node configuration described below; that surface is API-only today.

## API Surface

### Workflow catalog

- `GET /workflows`
- `GET /workflows/{name}`
- `POST /workflows/{name}/instances`

The start endpoint accepts an optional `version` query parameter and supports `Idempotency-Key` and `Prefer: wait=<seconds>` headers.

The two listing routes show workflows registered at start-up only. A workflow that comes from an `IWorkflowDefinitionSource` (see [Embedding it beneath your own platform](#embedding-it-beneath-your-own-platform)) is not listed, because a source cannot be enumerated. It still starts by name, and every other workflow and instance route works for it. A private workflow started by another tenant returns `404`, exactly as an unknown name does.

### Per-tenant executor configuration

- `GET /workflows/{name}/versions/{version}/nodes`
- `PUT /workflows/{name}/versions/{version}/nodes`
- `PUT /workflows/{name}/versions/{version}/nodes/{executorId}`
- `DELETE /workflows/{name}/versions/{version}/nodes/{executorId}`

Tenants configure whether each executor of a workflow runs autonomously or waits for approval, without a redeploy. The tenant comes from `X-Tenant-Id` or the `tenant_id` claim; `version` accepts a concrete version or `latest`.

`GET` lists the executor nodes the definition declares, each with its declared gate, the calling tenant's override, and the gate that will actually run:

```json
{
  "workflowName": "order", "workflowVersion": "1.0.0", "tenantId": "acme",
  "nodes": [{
    "executorId": "settle", "executorType": "Settle",
    "inputType": "OrderContext", "outputType": "OrderResult",
    "configurable": true, "locked": false,
    "declared":       { "mode": "autonomous",     "requiredApprovers": 1, "...": "..." },
    "tenantOverride": { "mode": "requireApproval", "assignees": ["group:finance"], "...": "..." },
    "effective":      { "mode": "requireApproval", "assignees": ["group:finance"], "...": "..." },
    "effectiveSource": "tenant"
  }]
}
```

`PUT` writes the calling tenant's policy for one node, or for several at once via `{ "nodes": { "<executorId>": { ... } } }`. Only `mode` is required; every other field inherits the declared gate, so the body below keeps the author's assignees and expiry:

```bash
curl -X PUT http://localhost:5000/workflows/order/versions/1.0.0/nodes/settle \
  -H 'X-Tenant-Id: acme' -H 'Content-Type: application/json' \
  -d '{"mode":"requireApproval","requiredApprovers":2}'
```

| Field | Notes |
| --- | --- |
| `mode` | `autonomous` or `requireApproval`. `conditional` is code-only — its predicate cannot be expressed in JSON |
| `reason` | Shown on the resulting approval request |
| `assignees`, `escalationAssignees` | Principal or group identifiers |
| `requiredApprovers` | Quorum; at least 1 |
| `expirySeconds` | Approval window; greater than zero |
| `onExpiry` | `deadStop`, `reject`, `autoApprove`, or `escalate` |
| `allowModification`, `requireSegregationOfDuties` | Booleans |

`DELETE` drops the override and restores the declared gate. A bulk `PUT` is all-or-nothing: if any node is unknown, not configurable, or refused, nothing is persisted.

At run time the runner resolves gates for the instance's own tenant, in this order: per-instance override, tenant policy, host-wide policy (a policy written with no tenant), then the definition, then autonomous. Responses report which one applied as `effectiveSource`.

A gate the author declared with `.Locked()` is a floor. Configuration may tighten it; an attempt to weaken it — downgrading `mode`, lowering `requiredApprovers`, enabling `allowModification`, disabling segregation of duties, or setting `onExpiry` to `autoApprove` — is refused with `409` and persists nothing. The runtime re-applies the floor on read as well, so a policy that reached the store by another route still cannot un-gate a locked executor.

Policies are keyed by workflow **version**, since executor ids and gates change between versions. A tenant's configuration therefore does not carry forward to a new version, and `POST /instances/{id}/rerun` in restart mode creates the new instance at the *current* version — so a restart after a version bump runs under that version's configuration, or under declared defaults if the tenant has none.

### Instance operations

- `GET /instances/{id}`
- `GET /instances`
- `GET /instances/{id}/graph`
- `GET /instances/{id}/logs`
- `GET /instances/{id}/checkpoints`
- `GET /instances/{id}/events/history`
- `GET /instances/{id}/events`
- `GET /v2/workflows/{name}/instances/{id}/events`
- `POST /instances/{id}/cancel`
- `POST /instances/{id}/retry`
- `POST /instances/{id}/rerun`
- `POST /instances/{id}/suspend`
- `POST /instances/{id}/resume`
- `GET /instances/{id}/requests`
- `POST /instances/{id}/requests/{requestId}/response`

`GET /instances/{id}/events` is an SSE stream. The last two list and answer the requests a run raised
through Agent Framework request ports; a second answer to one request is refused with `409`. Instance queries support status, workflow, correlation ID, limit, and offset filters.

### Instance state and audit records

- `GET /workflows/{name}/instances/{id}/state`

Returns the instance's lifecycle status alongside the audit record its own workflow declared. The
route is scoped by workflow name because the response shape comes from that workflow's declaration; a
mismatched name returns `404`. `?section=plan,output` narrows the response to named sections. See
[Audit records](#audit-records).

### Approvals

- `GET /approvals`
- `GET /approvals/{approvalId}`
- `GET /instances/{id}/approvals`
- `POST /approvals/{approvalId}/decision`

### Domain events

- `POST /events`
- `GET /subscriptions`

Publish a message to a topic, and list what is listening or waiting. See [Events](#events).

## Events

Two kinds of events share the word and almost nothing else.

A **notification** describes what a run is doing — keyed by instance, ordered by a gapless sequence,
delivered to whoever is watching. It never affects execution; lose one and a dashboard is briefly out
of date.

A **domain event** describes what happened in the business — keyed by topic, routed to whoever
declared interest, and it *causes* execution; lose one and work that should have happened never does.

That asymmetry is why they are built differently: notifications are best-effort fan-out over a
durable log, while broker delivery is a durable state transition. A domain event may cause a
notification; a notification may never cause work.

### Notifications from a node

`Runtime.Notify` puts a workflow-defined event on the instance's stream, and is nullable in the same
way `Runtime.Audit` is:

```csharp
if (Runtime.Notify is { } notify)
{
    await notify.NotifyAsync("documents.scanned", new { count = 3 }, cancellationToken);
}
// → event: custom.documents.scanned
```

The `custom.` prefix is applied by the runtime and cannot be opted out of, so a workflow can never
shadow a framework event, and a consumer can filter the whole class on the prefix.

A definition controls what its runs emit by implementing `INotifyingWorkflow` — `Minimal`,
`Lifecycle` or `Standard`, overridable per node in both directions, plus the custom names it declares
for the catalog API. Terminal events are never suppressible, and filtering happens before a sequence
number is taken, so the gapless sequence that `Last-Event-ID` catch-up depends on stays intact.

**The event log is not optional.** Every event a workflow emits is written to the durable log, and no
setting turns that off. The one delivery choice a workflow has is whether those same events are
*also* streamed live to SSE subscribers:

```csharp
public NotificationPolicy Notifications { get; } = new()
{
    StreamEvents = false   // still logged in full; simply not streamed
};
```

| `StreamEvents` | Durable log | Live SSE |
| --- | --- | --- |
| `true` *(default)* | Always | Yes |
| `false` | Always | No |

Observability is not reduced by turning it off, only its timeliness — events are still sequenced,
redacted, and carry the workflow name, and are read in full at
`GET /v2/workflows/{name}/instances/{id}/events`. The SSE endpoint then returns `409` pointing at
that route rather than holding open a stream that will never produce anything, because an empty
stream is indistinguishable from a stalled run.

An `LlmExecutor` emits one `llm.completed` per call carrying model, prompt version, tokens, cost,
latency and finish reason, the tokens and cost as Prism Gateway reported them (`usageSource: "gateway"`). Streamed tokens (`llm.delta`, opt-in per node via `StreamDeltas`) are
**transient**: fanned out live, never stored, and written without an SSE `id:`, so a reconnecting
client never waits for a chunk that no longer exists.

### Event-driven workflows

A workflow publishes to a topic, and another workflow either starts because of it or wakes up
because of it:

```csharp
// Publish, as a side effect on the way past
context.Node(new PublishDomainEventExecutor<OrderPlaced>(
    "publish", broker, topic: "orders.placed", correlationKey: o => o.OrderId));

// Start on a message
public IReadOnlyList<DomainEventTrigger> Triggers => [new DomainEventTrigger { TopicFilter = "orders.placed" }];

// Or park mid-run until one arrives
context.Node(new WaitForDomainEventExecutor<PaymentContext, PaymentSettled>(
    "await-settlement", subscriptions, "payment.settled", correlationKey: c => c.OrderId));
```

Delivery is a durable state transition, not a message: a trigger creates an instance row, a wait
writes the payload to a subscription row and marks the instance dispatchable. Nothing waits in
memory, so a pipeline survives a restart. A parked instance holds no execution slot and can wait for
days.

Topic filters use `*` for one segment and `#` for the remainder. Scope travels on the message —
`Local` by default, so the same publishing code is correct in one service and in a fleet.
`InProcessMessagingAdapter` is registered by default; `AddRabbitMqMessaging` replaces it for
cross-service pub/sub, and an impossible combination is rejected at composition time
rather than failing silently in production.

| Transport | Reach | Competing consumers | Replay | Dead letter |
| --- | --- | --- | --- | --- |
| `InProcessMessagingAdapter` *(default)* | This service | Yes | No | No |
| `RabbitMqMessagingAdapter` | Every service | Yes | No | Yes |

Redis filters client-side and can replay from a stream. RabbitMQ filters server-side at a topic
exchange, so a subscriber is never woken for a message it would discard, and reports
`SupportsReplay: false` rather than quietly behaving as `Now` — a queue holds what arrives after it
is bound. Both are verified against real servers in `tests/Prism.Workflows.BrokerTests`.

Full walkthrough: [Events, history, and SSE](docs/wiki.md#events-history-and-sse) and
[Event broker](docs/wiki.md#event-broker-and-event-driven-workflows).

## Authoring with the DSL

A workflow can be a **JSON document** instead of C#: validated against a published schema,
interpreted at build time, and registered exactly like a compiled definition. Same graph, same
executors, same gates, same events — the DSL is a second front end onto the runtime, not a fork.

The governing rule is that **the DSL composes but never computes**. A document declares which nodes
exist, how they connect, and when an edge is taken; it carries no behaviour. Every unit of work is a
capability the host already shipped, so the answer to "the DSL cannot express this" is always
*register a node*, never *embed a script*.

```json
{
  "dsl": "prism.workflow/1.0",
  "name": "order-settlement",
  "version": "1.0.0",
  "context": { "type": "object", "required": ["orderId", "amount"] },
  "start": "price",
  "output": ["settle"],
  "nodes": [
    { "id": "price", "kind": "transform", "set": { "total": "$ctx.amount * 1.2" } },
    { "id": "settle", "kind": "http",
      "method": "POST",
      "url": "https://ledger.internal/v1/settlements",
      "allowedHosts": ["ledger.internal"],
      "body": "{\"order\":\"{{ $ctx.orderId }}\",\"amount\":{{ $.total }}}",
      "gate": { "mode": "conditional", "when": "$.total > 25000", "reason": "RegulatedSettlement" } }
  ],
  "edges": [ { "from": "price", "to": "settle" } ]
}
```

```csharp
builder.Services.AddWorkflowHost(configuration)
    .AddWorkflow<ExampleOrderWorkflow>()          // compiled, unchanged
    .UseDsl()
    .AddDslNode(new RiskScoringNodeFactory())     // extend the vocabulary
    .AddDslWorkflowsFromDirectory("workflows/");  // compose it

app.MapDslApi();
```

Node kinds cover `transform`, `http`, `llm`, `delay`, `approval`, `publish`, `wait-event`, `fan-in`
and `custom`. Expressions are a closed, total language — absence is a value rather than an exception,
conditions are strictly boolean, and arithmetic is decimal. Validation runs in two phases, and every
diagnostic carries a JSON Pointer:

```
DSL0412  error  /nodes/3/gate/when   Unknown function 'lookupCustomer'.  Did you mean 'coalesce'?
DSL0207  error  /edges/5/to          Edge targets 'setle', which is not a node.  Did you mean 'settle'?
```

An invalid document fails startup. A published `(name, version)` is immutable, enforced by a
canonical hash of the document. Routes: `GET /dsl/schema`, `/dsl/nodes`, `/dsl/functions`,
`/dsl/documents`, and `POST /dsl/validate`. The ordinary catalog reports which front end authored
each version: `GET /workflows/{name}` carries `source` — `dsl` or `compiled` — and, for a document,
its `documentHash`.

Full walkthrough: [Authoring with the DSL](docs/wiki.md#authoring-with-the-dsl), with worked
documents for every shape listed in the wiki's [appendix](docs/wiki.md#appendix-worked-examples).
Schema: [docs/schema/prism-workflow-dsl-1.0.json](docs/schema/prism-workflow-dsl-1.0.json).

## Audit records

Events record what the runtime did. An audit record answers the separate question of why a run's
result is defensible — the plan a node formed, the input it worked from, the output it produced. That
is workflow-specific, so the framework supplies the hook and the storage, never the schema.

A definition opts in by implementing `IAuditedWorkflowDefinition` and declaring a root kind plus the
sections that may hang off it:

```csharp
public sealed class OrderWorkflow
    : IWorkflowDefinition<OrderContext, OrderResult>, IAuditedWorkflowDefinition
{
    public AuditRecordDefinition AuditRecord { get; } = new(
        "order",
        "One order, as processed.",
        [
            new AuditSectionDefinition("submission", "What was submitted.", Multiple: false),
            new AuditSectionDefinition("step", "One processing step."),
            new AuditSectionDefinition("outcome", "How the run settled.", Multiple: false)
        ]);
}
```

The runtime then hands every node a recorder bound to that declaration. Executors reach it through
`Runtime.Audit`; a definition wiring its own nodes reads `WorkflowBuildContext.Audit`. Both are
nullable, so a workflow that declares no record costs nothing:

```csharp
if (Runtime.Audit is { } audit)
{
    await audit.OpenAsync(input.OrderId, attributes: null, cancellationToken);
    await audit.RecordAsync("step", Id, new { accepted = true }, cancellationToken);
    await audit.CloseAsync(AuditRecordStatus.Completed, cancellationToken);
}
```

Storage stays workflow-agnostic: `IAuditRecordStore` keeps a root row plus entries whose section kind
is a string and whose payload is opaque JSON, so a new workflow needs no schema change. Recording is
best-effort by contract — a store failure is logged and swallowed, because failing work merely
because its explanation could not be filed trades a correct result for a missing one. Undeclared
section kinds are dropped, and re-recording the same `(section, key)` replaces the entry so a retried
executor corrects its record rather than contradicting it.

Read the record back through `GET /workflows/{name}/instances/{id}/state`. Every declared section
appears whether or not anything has been recorded into it, so a run in progress shows what is still
outstanding as readily as what is done.

The framework default is `InMemoryAuditRecordStore`. A store package displaces it with a store in its own
database — `AddPostgreSqlStores` and `AddSqlServerStores` both do — so one backup of one database holds
everything a host wrote.

A runnable example ships in the host at
[`src/Prism.Workflows.Service/Workflows/ExampleOrder`](src/Prism.Workflows.Service/Workflows/ExampleOrder) —
workflow `example-order`. It declares four sections, keys its per-line entries so a retry corrects
the record rather than doubling it, and records the failure before letting it propagate:

```bash
curl -X POST http://localhost:5000/workflows/example-order/instances \
  -H 'Content-Type: application/json' \
  -d '{"context":{"orderId":"ORD-1","lines":[{"sku":"SKU-A","quantity":2,"unitPrice":10.50}]}}'

curl http://localhost:5000/workflows/example-order/instances/{id}/state
```

Send `"failOnSku": "SKU-A"` in the context to see the failure path and the record it leaves behind.

Full walkthrough: [Workflow audit records](docs/wiki.md#workflow-audit-records).

## Configuration

Options are read from the `WorkflowHost` configuration section. For example:

```json
{
  "WorkflowHost": {
    "MaxConcurrentInstances": 100,
    "ClaimBatchSize": 10,
    "Retry": {
      "MaxAttempts": 5,
      "MaxLifetimeHours": 24
    },
    "Checkpoint": {
      "Cadence": "SuperStep"
    },
    "Sse": {
      "HeartbeatSeconds": 15
    },
    "Egress": {
      "Enforce": true,
      "AllowedHosts": ["api.example.com"]
    },
    "Registry": {
      "ResolvedCapacity": 1024
    }
  }
}
```

`Registry:ResolvedCapacity` bounds how many definitions from an `IWorkflowDefinitionSource` one
replica holds, least recently used first out.

The default host uses in-memory instance, event, log, approval, checkpoint, blob, audit, and audit-record stores. Treat this configuration as development-oriented until durable store implementations are supplied.

Set `Prism:SqlServer:ConnectionString` to enable the EF Core SQL Server stores and `Prism:Redis:ConnectionString` to enable Redis Streams, control messages, and the cross-service event broker. `AddPrism` keeps the in-memory stores and the in-process broker when these settings are absent.

`Prism:PostgreSql:ConnectionString` (or `Prism:SqlServer:ConnectionString`) puts every store of the
reference host, audit records included, in that database; `Prism:PostgreSql:MigrateOnStart` applies the
schema's migrations at start-up. Options bind from `Prism:Workflow:`; the old `WorkflowHost:` section and the
`Prism:Llm:` keys are still read for one major version, each with a warning.

### Models: Prism Gateway

The model node (`LlmExecutor`, and the `llm` node of a workflow document) takes its client from
[Prism Gateway](../Prism-Gateway/README.md): for each call it asks `IModelGateway` for a client for the
instance's tenant, the feature `workflow.node`, and the instance and the node as tags. The gateway holds the
model policy, quotas, prices and the usage ledger, so a workflow's model call is in the ledger under its
instance, and `llm.completed` carries the gateway's token counts and cost. A document names its model as a
model reference `connection/model`, or as a gateway route when the name has no slash.

```csharp
services.AddPrismGateway(configuration)   // PrismAI.Gateway: reads Prism:Gateway
    .AddOpenAI()                          // PrismAI.Gateway.Providers.OpenAI, .Anthropic, .Ollama
    .AddOllama();
services.AddWorkflowHost(configuration);  // the model node finds IModelGateway in the services
```

The library references `PrismAI.Gateway.Abstractions` only. The reference host registers the gateway and its
OpenAI, Anthropic, OpenAI-compatible and Ollama providers when the `Prism:Gateway` section is configured.
Until Prism Gateway is published its packages come from `../Prism-Gateway/build/local-feed`: run
`./build/gateway-feed.ps1` once on a clean clone, before the first restore.

With no gateway registered, a host that registers an `IChatClientResolver` or a single `IChatClient` keeps
working, with a warning at start-up, until the next major version; with none of the three, a document with a
model node stops the start with the fix in the message. The node's own price table
(`Prism:Workflow:Llm:Pricing`, formerly `Prism:Llm:Pricing`) is obsolete, receives no new entry, and is read
only on that resolver path; a configuration that sets it still starts, with a warning. The drift middleware is
frozen and off unless `Prism:Workflow:Drift:Enabled` is set; a governed model call is an agent node of
Prism-Agents. Both are removed in 2.0.0.

## Project Layout

| Project | Responsibility |
| --- | --- |
| `src/Prism.Workflows` | Headless framework: workflow runtime, dispatch, executors, middleware, in-memory store defaults, HTTP API endpoints, and the declarative DSL front end |
| `src/Prism.Workflows.Testing` | The store contracts: one class per store interface, framework-agnostic, packable for provider authors |
| `src/Prism.Workflows.Cache.Redis` | Redis adapters: Streams event bus, workflow event broker, cross-replica control channel |
| `src/Prism.Workflows.Messaging.RabbitMQ` | RabbitMQ adapter: topic-exchange workflow event broker |
| `src/Prism.Workflows.Stores.SqlServer` | SQL Server stores over EF Core: instances, events, logs, approvals, gate policies, audit, blobs, checkpoints |
| `src/Prism.Workflows.Service` | Deployable host: control-plane UI, the SQLite audit-record store, startup wiring, and the example workflow |
| `tests/Prism.Workflows.UnitTests` | Unit coverage for runtime behavior, and every store contract against the in-memory stores |
| `tests/Prism.Workflows.DslTests` | Expression, validation and interpreter coverage for the DSL |
| `tests/Prism.Workflows.IntegrationTests` | HTTP, control-plane, run-time source, package and architecture-boundary coverage against the real host and a library-only host |
| `tests/Prism.Workflows.ChaosTests` | Failure and lifecycle resilience coverage |
| `tests/Prism.Workflows.BrokerTests` | The distributed brokers against real Redis and RabbitMQ, via Testcontainers |
| `tests/Prism.Workflows.StoreTests` | Every store contract against the SQL Server stores on a real SQL Server, via Testcontainers |
| `tests/Prism.Workflows.LoadTests` | Load-oriented test project |
| `spikes/framework-executor-adapter` | The throw-away spike behind `Node(Executor)`, outside the solution; `REPORT.md` records what it established |

Folders inside each project:

```
src/Prism.Workflows/               src/Prism.Workflows.Service/
  Abstractions/                 ControlPlane/      Razor Pages backing services
  Api/                          Infrastructure/
  Core/                           Auditing/        SQLite audit-record store and migrations
  Dispatch/                     Pages/             control-plane Razor Pages
  Dsl/                          Workflows/         workflow definitions hosted here
    Expressions/                  ExampleOrder/    the audit-capable example workflow
    Hosting/                    wwwroot/           control-plane CSS and JS
    Interpretation/             Program.cs
    Model/                      PrismServiceCollectionExtensions.cs
    Validation/
  EventBus/
  Executors/
  Middlewares/
  Persistence/

src/Prism.Workflows.Cache.Redis/      src/Prism.Workflows.Messaging.RabbitMQ/
  RedisCacheAdapter.cs                  RabbitMqMessagingAdapter.cs
  RedisNotificationBus.cs               RabbitMqDomainEventBroker.cs
  RedisServiceCollectionExtensions.cs   RabbitMqServiceCollectionExtensions.cs

src/Prism.Workflows.Stores.SqlServer/       src/Prism.Workflows.Testing/
  SqlServerStores.cs                         StoreContractContext.cs, ContractCase.cs
  SqlServerInfrastructureStores.cs           InstanceStoreContract.cs, EventStoreContract.cs, …
  SqlServerServiceCollectionExtensions.cs    README.md   how a provider writes its test class
```

Each adapter references `Prism.Workflows` and its own client library — nothing else. It does not reference
the host, and the adapters do not reference each other, so choosing one never drags in another's
dependency. Architecture tests in the integration suite enforce all three rules, along with
the library carrying no Razor, MVC, Entity Framework, or transport dependency, and framework
extension points staying out of the host shell.

The SQL Server stores need culture data: `Microsoft.Data.SqlClient` does not run in invariant
globalization mode, so a host that uses them sets `<InvariantGlobalization>false</InvariantGlobalization>`
(the reference host does), and `AddSqlServerStores` refuses to register in a process that has not.

## Test Coverage

Run the full suite with:

```bash
dotnet test Prism.Workflows.slnx --no-restore
```

The integration tests exercise the real ASP.NET Core host and its HTTP endpoints; unit tests cover the runtime components and stores independently.

`Prism.Workflows.BrokerTests` and `Prism.Workflows.StoreTests` are the two suites with an external dependency, and deliberately so: a transport or storage claim that has never touched the real thing is not a verified claim. Testcontainers starts Redis, RabbitMQ and SQL Server itself, so there is nothing to run beforehand:

```bash
dotnet test tests/Prism.Workflows.BrokerTests/Prism.Workflows.BrokerTests.csproj
```

Without a container runtime these tests report as **skipped** rather than failed, so a machine or CI leg without Docker still gets a green suite. Watch for that in the output: a run reporting skips has verified nothing about the transports.

`Prism.Workflows.StoreTests` does the same for storage: every contract in `Prism.Workflows.Testing` against the SQL Server stores, on a SQL Server that Testcontainers starts, with the same skip rule. The same contracts run against the in-memory stores in the unit suite, so the two implementations are held to one set of cases:

```bash
dotnet test tests/Prism.Workflows.StoreTests/Prism.Workflows.StoreTests.csproj
```

CI sets `PRISM_REQUIRE_DOCKER`, which turns both suites' skips into failures.
