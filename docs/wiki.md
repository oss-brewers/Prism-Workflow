# Prism Workflow Wiki

Prism Workflow is a .NET 11 workflow runtime and HTTP host built on Microsoft Agent Framework workflows. It turns a graph-based workflow definition into a managed workflow instance with a lifecycle, ownership, retries, checkpoints, approvals, events, logs, and operator controls.

This page is the repository-level technical wiki. It documents the implementation in this repository. The product and technical design documents in this directory describe the broader target architecture; where the target and current implementation differ, this page calls out the difference.

## Contents

- [At a glance](#at-a-glance)
- [Current implementation status](#current-implementation-status)
- [Architecture](#architecture)
- [Project structure](#project-structure)
- [Getting started](#getting-started)
- [Authoring a workflow](#authoring-a-workflow) — **[two ways in](#two-ways-to-author-a-workflow)**
  - [What a definition can declare](#what-a-definition-can-declare)
  - [Nodes](#nodes) · [Built-in executors](#built-in-executors) · [Custom executors](#custom-executors)
  - [Edges](#edges) · [Approval gates on a node](#approval-gates-on-a-node) · [Events on a node](#events-on-a-node)
  - [Failure classification](#failure-classification) · [Engine context](#engine-context-inside-an-executor) · [Middleware](#middleware)
  - [A definition using all of it](#a-definition-using-all-of-it) · [Versioning rules](#versioning-rules-that-bite)
- [Authoring with the DSL](#authoring-with-the-dsl)
  - [Which one to reach for](#which-one-to-reach-for) · [The envelope](#the-envelope) · [PrEx](#prex-the-expression-language)
  - [Node kinds](#node-kinds) · [Custom nodes](#custom-nodes--the-extension-seam) · [Validation](#validation)
- [Workflow audit records](#workflow-audit-records)
- [Registering workflows and middleware](#registering-workflows-and-middleware)
- [Embedding Prism Workflow](#embedding-prism-workflow) — [sources](#workflows-the-host-was-not-composed-with) · [framework executors](#framework-executors-as-nodes) · [request ports](#answering-request-ports) · [interactive starts and roles](#interactive-starts-and-process-roles) · [proving a store](#proving-a-store)
- [Instance lifecycle](#instance-lifecycle)
- [Retries and failure classification](#retries-and-failure-classification)
- [Checkpoints and resumption](#checkpoints-and-resumption)
- [Human approval gates](#human-approval-gates)
- [Tenant executor configuration](#tenant-executor-configuration)
- [Events, history, and SSE](#events-history-and-sse)
- [Event broker and event-driven workflows](#event-broker-and-event-driven-workflows)
- [HTTP API](#http-api)
- [Configuration](#configuration)
- [Security and data handling](#security-and-data-handling)
- [Operations](#operations)
- [Containers and GHCR](#containers-and-ghcr)
- [Testing](#testing)
- [Extension points](#extension-points)
- [Design constraints](#design-constraints)
- [Troubleshooting](#troubleshooting)
- [Appendix: worked examples](#appendix-worked-examples)
- [Related documents](#related-documents)

## At a glance

| Concern | Current behavior |
| --- | --- |
| Runtime | .NET 11 / ASP.NET Core minimal API |
| Workflow engine | `Microsoft.Agents.AI.Workflows` |
| Workflow registration | Dependency injection through `AddWorkflow<T>()` or `AddWorkflow(IWorkflowDefinition)`, or resolved at run time from an `IWorkflowDefinitionSource` (see [Embedding Prism Workflow](#embedding-prism-workflow)) |
| Persistence | In-memory stores by default; SQL Server stores in `Prism.Workflows.Stores.SqlServer`; every store held to the contracts in `Prism.Workflows.Testing` |
| Checkpoint cadence | Superstep by default; `None`, `SuperStep`, and `Manual` are supported |
| Ownership | Dispatcher and lease abstractions are used by the host; the default stores are process-local |
| Events | Sequenced per-instance event store plus optional event bus and SSE relay; nodes emit their own via `Runtime.Notify`, and a definition sets its emission policy |
| Event broker | Topic pub/sub for event-driven pipelines: workflows start on a trigger or park on a wait. Local in-process by default; Redis Streams or RabbitMQ for cross-service |
| Approvals | Durable approval contracts and in-memory coordinator/store, with decision and expiry handling |
| Middleware | Workflow-level and executor-level pipelines, for host executors and for Agent Framework executors attached with `Node(Executor)` |
| Audit records | A workflow declares the shape of its own audit record; the runtime hands every node a recorder and stores entries generically |
| Library | `src/Prism.Workflows` — headless framework: runtime, dispatch, executors, middleware, in-memory stores, HTTP API |
| Infrastructure adapters | `src/Prism.Workflows.Stores.SqlServer`, `src/Prism.Workflows.Cache.Redis` and `src/Prism.Workflows.Messaging.RabbitMQ`. Each implements the framework's contracts over one technology and depends on nothing but the framework and its own client |
| Store contract | `src/Prism.Workflows.Testing`: one runnable contract per store interface, with no test-framework dependency, so any provider can prove its stores |
| Service host | `src/Prism.Workflows.Service` — control-plane UI, the SQLite audit-record store, and startup wiring that selects the adapters |
| Packages | `PrismAI.Workflow` and `PrismAI.Workflow.Testing` on nuget.org |
| Container | Multi-stage .NET 11 image listening on port 8080 |
| Image publishing | GitHub Actions publishes `ghcr.io/oss-brewers/prism-workflow` |

## Current implementation status

The repository contains a working runtime, API host, control plane, built-in executors, middleware, persistence abstractions, and test suites. The default host wiring in `Program.cs` uses in-memory infrastructure:

- `InMemoryInstanceStore`
- `InMemoryEventStore`
- `InMemoryLogStore`
- `InMemoryApprovalStore`
- `InMemoryExternalRequestStore`
- `InMemoryGatePolicyStore`
- `InMemoryAuditStore`
- `InMemoryAuditRecordStore`
- `InMemoryBlobStore`
- `OverflowCheckpointStore` over the blob abstraction
- `InMemoryNotificationBus`
- `InMemoryDomainEventSubscriptionStore`
- `InProcessDomainEventBroker`

The store interfaces are the substitution boundary for durable infrastructure. A production deployment must provide shared, durable implementations before relying on process loss recovery or multiple replicas. `Prism.Workflows.Stores.SqlServer` supplies them for SQL Server, and the service host selects it when `Prism:SqlServer:ConnectionString` is set. Both the in-memory and the SQL Server stores pass every contract in `Prism.Workflows.Testing`. See [Proving a store](#proving-a-store).

The runner records the checkpoint the engine commits after each superstep on the instance, and every continuation — after an approval, an answer to a request, a retry or a lost lease — resumes from it on whichever replica claims the instance. See [Checkpoints and resumption](#checkpoints-and-resumption).

## Architecture

```mermaid
flowchart TD
    Client[HTTP client] --> Api[ASP.NET Core API]
    Operator[Operator] --> Control[Control plane]
    Control --> Api
    Api --> Launcher[Instance launcher]
    Launcher --> InstanceStore[Instance store]
    Launcher --> Registry[Workflow registry]
    Dispatcher[Dispatcher service] --> InstanceStore
    Dispatcher --> Runner[Workflow runner]
    Registry --> Runner
    Runner --> Workflow[Agent Framework workflow graph]
    Runner --> Checkpoints[Checkpoint store]
    Runner --> Events[Event sink and event store]
    Runner --> Logs[Log store]
    Runner --> Approvals[Approval coordinator]
    Workflow --> Executors[Host executors]
    Executors --> Middleware[Executor middleware]
    Events --> SSE[SSE stream]
```

### Request path

1. A caller posts a typed JSON context to `/workflows/{name}/instances`.
2. The launcher resolves the requested workflow version and validates the context against its CLR type.
3. The launcher creates an instance record and returns `202 Accepted` with the instance location.
4. The dispatcher claims a claimable instance and invokes `WorkflowRunner`.
5. The runner rebuilds the workflow graph from the pinned workflow definition and starts or resumes an Agent Framework streaming run.
6. Framework events are translated into sequenced `EventEnvelope` records.
7. The runner updates instance state, checkpoints, logs, approvals, and terminal outcome as the run progresses.
8. Clients poll the instance, read event history, or subscribe to its SSE stream.

### Start and execution sequence

```mermaid
sequenceDiagram
  participant C as Client
  participant A as Workflow API
  participant L as Instance Launcher
  participant D as Dispatcher
  participant R as Workflow Runner
  participant S as Stores
  participant E as Event Stream

  C->>A: POST /workflows/{name}/instances
  A->>L: Resolve version and validate context
  L->>S: Create instance
  S-->>L: Instance id
  L-->>A: Accepted location
  A-->>C: 202 Accepted
  D->>S: Claim pending instance
  S-->>D: Lease granted
  D->>R: Run or resume instance
  R->>S: Read checkpoint and state
  R->>E: Publish sequenced progress events
  R->>S: Write state, logs, and checkpoint
  E-->>C: SSE event stream
  R->>S: Mark terminal status
```

### Ownership model

An instance is the unit of execution and is identified by a stable `InstanceId`. Its workflow name and version are recorded when it is created. A dispatcher should execute only instances it has successfully claimed. The instance store and lease implementation are responsible for preventing two host replicas from actively driving the same instance.

The default in-memory stores are suitable for development and tests. They do not provide cross-process coordination or durable recovery by themselves.

## Project structure

| Project | Responsibility |
| --- | --- |
| `src/Prism.Workflows` | Headless framework: workflow contracts, runtime, dispatch, executors, middleware, in-memory store defaults, the DSL, and the HTTP API endpoints. Packaged as `PrismAI.Workflow` |
| `src/Prism.Workflows.Testing` | The store contracts, one per store interface, runnable under any test framework. Packaged as `PrismAI.Workflow.Testing` |
| `src/Prism.Workflows.Stores.SqlServer` | SQL Server stores over EF Core: instances, events, logs, approvals, gate policies, audit, blobs and checkpoints |
| `src/Prism.Workflows.Cache.Redis` | Redis cache adapter: cache store, SSE backplane, cross-replica notifications |
| `src/Prism.Workflows.Messaging.RabbitMQ` | RabbitMQ messaging adapter: domain-event broker and control channel |
| `src/Prism.Workflows.Service` | Deployable host: control-plane UI, the SQLite audit-record store, service registration that selects the adapters, and the workflow definitions this deployment runs |
| `tests/Prism.Workflows.UnitTests` | Runtime tests, plus every store contract run against the in-memory stores; references the library only |
| `tests/Prism.Workflows.DslTests` | DSL parsing, validation, PrEx and interpretation |
| `tests/Prism.Workflows.IntegrationTests` | Real host, HTTP endpoint, control-plane, run-time source, package and architecture-boundary tests |
| `tests/Prism.Workflows.BrokerTests` | Redis and RabbitMQ adapters against real servers (Testcontainers) |
| `tests/Prism.Workflows.StoreTests` | Every store contract against the SQL Server stores on a Testcontainers SQL Server |
| `tests/Prism.Workflows.ChaosTests` | Failure and lifecycle resilience tests |
| `tests/Prism.Workflows.LoadTests` | Load-oriented test project |
| `spikes/framework-executor-adapter` | Throw-away spike behind `Node(Executor)`, outside the solution; its `REPORT.md` records the findings |

Folders inside each project:

```
src/Prism.Workflows/               src/Prism.Workflows.Service/
  Abstractions/                 ControlPlane/      Razor Pages backing services
  Api/                          Infrastructure/
  Core/                           Auditing/        SQLite audit-record store and migrations
  Dispatch/                     Pages/             control-plane Razor Pages
  EventBus/                     Workflows/         workflow definitions hosted here
  Executors/                      <Name>/          one self-contained folder per workflow
  Middlewares/                  wwwroot/           control-plane CSS and JS
  Persistence/                  Program.cs
                                PrismServiceCollectionExtensions.cs

src/Prism.Workflows.Cache.Redis/      src/Prism.Workflows.Messaging.RabbitMQ/
  RedisCacheAdapter.cs                  RabbitMqMessagingAdapter.cs
  RedisNotificationBus.cs               RabbitMqDomainEventBroker.cs
  RedisServiceCollectionExtensions.cs   RabbitMqServiceCollectionExtensions.cs

src/Prism.Workflows.Stores.SqlServer/      src/Prism.Workflows.Testing/
  SqlServerStores.cs                         <Store>Contract.cs    one per store interface
  SqlServerInfrastructureStores.cs           StoreContractContext.cs, ContractCase.cs
  SqlServerServiceCollectionExtensions.cs    README.md             writing a provider's test class
```

### Where the line falls

Three kinds of project, and the rule for each is different.

The **library** is headless. It serves the API and nothing else, so it takes no dependency on Razor,
MVC, Entity Framework, or any transport client, and a consumer that references it gets a working host
without inheriting a UI or a storage choice.

An **adapter** implements the framework's contracts over one technology. It references
`Prism.Workflows` and its own client library, and nothing else of ours. In particular it does not
reference a host — a transport that did would be tied to one deployment and reusable only by copying
it — and the adapters do not reference each other, so choosing Redis never drags in an AMQP client. The three are
`Prism.Workflows.Stores.SqlServer`, `Prism.Workflows.Cache.Redis` and `Prism.Workflows.Messaging.RabbitMQ`.

The **service** supplies what is specific to one deployment: the operator UI, the SQLite
audit-record store, and the startup code that selects an adapter. It references all three adapters so
an operator can switch infrastructure by configuration rather than by rebuild; none connects unless
its connection string is set.

`AddPrism` reads as two steps for this reason — register the framework with its in-memory defaults,
then displace those defaults when a connection string is configured. With neither
`Prism:SqlServer:ConnectionString` nor `Prism:Redis:ConnectionString` set, the host runs entirely
in memory, which is what keeps local development and the integration suite free of external
dependencies.

`ArchitectureBoundaryTests` in the integration suite enforces the split:

- the library must not reference the host, EF Core, Redis, or Razor Pages;
- SQL Server storage lives in its own adapter assembly, never in the host;
- each adapter depends on the framework and its own client library only;
- the only framework contract the host implements itself is the SQLite audit-record store;
- the host must define no framework extension points (workflow definitions, host executors,
  middleware) outside a declared `Prism.Workflows.Service.Workflows.<Name>` namespace.

That last carve-out is what lets a workflow ship inside the host assembly without the rule reading
as "the shell may grow behaviour of its own".

Workflow authors should normally reference the `PrismAI.Workflow` package and its `Prism.Workflows.Abstractions` namespace,
then register their definitions in the application host.

## Getting started

### Prerequisites

- .NET 11 SDK
- Access to the package feeds configured in `nuget.config`
- Docker Desktop for container work

### Build and test

```bash
dotnet restore Prism.Workflows.slnx
dotnet build Prism.Workflows.slnx
dotnet test Prism.Workflows.slnx
```

For the CI-equivalent Release coverage run:

```bash
dotnet build --configuration Release
dotnet test --configuration Release --no-build --collect:"XPlat Code Coverage"
```

### Run the API host

```bash
dotnet run --project src/Prism.Workflows.Service/Prism.Workflows.Service.csproj
```

The host exposes:

```bash
curl http://localhost:5000/health/live
curl http://localhost:5000/health/ready
```

The actual port can be changed with standard ASP.NET Core configuration, for example `ASPNETCORE_HTTP_PORTS=8080`.

## Authoring a workflow

### Two ways to author a workflow

A workflow reaches this runtime through one of two front ends. **Both produce an
`IWorkflowDefinition`**: the same registry, the same catalog, the same start route, the same
checkpoints, the same gates and events. Nothing downstream of registration knows which was used, and
one host can run both at once.

| | **1. In code (C#)** | **2. As a document (the DSL)** |
| --- | --- | --- |
| You write | A class implementing `IWorkflowDefinition<TContext, TResult>` | A JSON document validated against a published schema |
| A node is | Any C# you can write, in a `HostExecutor<TIn, TOut>` | A declared `kind`, or a registered custom node named in the document |
| Changing it needs | A build and a deploy | A file, validated at startup or through `POST /dsl/validate` |
| Reaches | Everything on this page | Everything except arbitrary code, raw/agent/sub-workflow bindings and iteration |
| Read next | The rest of this chapter: nodes, built-in and custom executors, edges, gates, events, failure classification, middleware, and [a definition using all of it](#a-definition-using-all-of-it) | [Authoring with the DSL](#authoring-with-the-dsl): the envelope, PrEx, node kinds, custom nodes, validation and limits |

The honest split: **code computes, documents compose.** Reach for C# when a node has real logic —
iterating a collection, aggregating, arithmetic over a domain model — and for the DSL when the change
is a threshold, a topic, an edge or a prompt, and you would rather not rebuild to make it. They mix:
domain logic in custom nodes written once, composed by a document that anyone can edit.
[Which one to reach for](#which-one-to-reach-for) compares them properly.

The rest of this chapter covers **path 1**: enough to write a definition and know what the surface
is. [Authoring with the DSL](#authoring-with-the-dsl) below covers path 2. Worked examples of every
shape, for both paths, are listed in the [appendix](#appendix-worked-examples).

---

A workflow definition supplies a stable name, a semantic version, a typed context/result contract, and a method that builds an Agent Framework workflow graph.

The generic contract is:

```csharp
public interface IWorkflowDefinition<TContext, TResult> : IWorkflowDefinition
    where TContext : notnull
{
    string Name { get; }
    string Version { get; }

    ValueTask<Workflow> BuildAsync(
        WorkflowBuildContext context,
        CancellationToken cancellationToken);

    FailureDisposition Classify(WorkflowFailure failure);
}
```

A minimal definition looks like this:

```csharp
using Prism.Workflows.Abstractions;
using Microsoft.Agents.AI.Workflows;

public sealed record GreetingContext(string Name);
public sealed record GreetingResult(string Message);

public sealed class GreetingWorkflow : IWorkflowDefinition<GreetingContext, GreetingResult>
{
    public string Name => "greeting";
    public string Version => "1.0.0";

    public ValueTask<Workflow> BuildAsync(
        WorkflowBuildContext context,
        CancellationToken cancellationToken)
    {
        var executor = context.Node(new GreetingExecutor("greet"));

        Workflow workflow = new WorkflowBuilder(executor)
            .WithName(Name)
            .WithOutputFrom(executor)
            .Build();

        return ValueTask.FromResult(workflow);
    }

    public FailureDisposition Classify(WorkflowFailure failure)
        => DefaultFailureClassifier.Instance.Classify(failure);
}
```

### What a definition can declare

`IWorkflowDefinition<TContext, TResult>` is the only required interface. Everything else is opt-in,
so a workflow pays for nothing it does not ask for.

| Interface | Declares | Section |
| --- | --- | --- |
| `IWorkflowDefinition<TContext, TResult>` | Name, version, context/result types, the graph | this section |
| `IAuditedWorkflowDefinition` | The shape of the workflow's own audit record | [Audit records](#workflow-audit-records) |
| `IDomainEventTriggeredWorkflow` | Topics that start an instance of this workflow | [Event broker](#event-broker-and-event-driven-workflows) |
| `INotifyingWorkflow` | Emission level, per-node overrides, SSE on/off, custom event names | [Events](#events-history-and-sse) |

Approval gates are not an interface — they are declared per node, inline in `BuildAsync`.

`WorkflowBuildContext` is what `BuildAsync` receives, and carries the run's identity as well as the
attachment methods:

| Member | Purpose |
| --- | --- |
| `InstanceId`, `TenantId` | This run's identity — useful for closures the executors capture |
| `WorkflowName`, `WorkflowVersion` | What the registry resolved |
| `Attempt` | 1 on the first run, higher after a retry |
| `Services` | The host's `IServiceProvider`; resolve brokers, clients, stores from it |
| `Audit` | The recorder, when the definition declares an audit record |
| `Node(executor, gate?)` | Attach a host executor, or wrap any Agent Framework `Executor`, optionally gated |
| `Gate<T>(id, gate)` | An approval gate standing in front of whatever is wired after it |
| `RawNode(binding)` | Attach a raw framework or agent binding |
| `Gates`, `Nodes` | What this build declared; read by the runtime and the catalog API |

`BuildAsync` is called **once per run attempt**, not once at startup, so it is free to resolve
per-instance services or vary the graph by context. Keep it cheap and deterministic: the same
instance rebuilding a different graph on resume will not match its own checkpoint.

### Nodes

`WorkflowBuildContext.Node(...)` attaches a host executor: it wires the middleware pipeline, the
approval gate, the audit recorder and the per-instance runtime, and returns the `ExecutorBinding` the
graph is built from.

```csharp
ExecutorBinding validate = context.Node(new Validate("validate"));
```

The **executor id** is the identity everything else hangs off: gate policies are keyed by it, node
state is projected by it, per-node notification overrides name it, and the graph endpoint reports it.
Renaming a node in a published version silently orphans any tenant policy written against the old id
— change the workflow version instead.

`Node(...)` also takes an Agent Framework `Executor` that was not written as a host executor, such as
a canvas node or a library's executor. It wraps the executor in an adapter with the same id and
protocol, so the executor is gated, runs inside the middleware pipeline, and produces the same events
it would bound raw. See [Framework executors as nodes](#framework-executors-as-nodes).

`RawNode(...)` is the escape hatch for bindings that are not executor instances: `AIAgent` bindings,
request ports, sub-workflows. Raw nodes participate in the graph but run outside the executor
middleware pipeline and **cannot be approval-gated** themselves. Passing a gate block to `RawNode`
throws rather than silently ignoring it, because a gate that quietly did nothing would be worse than
one that was refused. To require approval before one runs, wire `context.Gate<T>(id, gate)` in front
of it. The gate is an identity node that passes its message on once approved, or with an approver's
amendment when the gate allows one.

The framework supplies several ways to make a binding, and `ExecutorBinding` has implicit conversions
from `Executor`, `AIAgent`, `RequestPort` and `string`:

| Binding | From |
| --- | --- |
| `executor.BindExecutor()` | A raw framework `Executor` |
| `agent.BindAsExecutor(id)` | An `AIAgent` — the agent becomes a node |
| `workflow.BindAsExecutor(id)` | Another `Workflow`, as a **sub-workflow** node |
| `handler.BindAsExecutor<TIn>(id)` | A bare `Func<TIn, IWorkflowContext, CancellationToken, ValueTask>` |

Prefer `Node(...)` with a `HostExecutor<TIn, TOut>` whenever middleware, gates, audit or notifications
are wanted — a raw node gets none of them.

### Built-in executors

| Executor | Shape | Purpose |
| --- | --- | --- |
| `TransformExecutor<TIn, TOut>` | `(id, Func<TIn, TOut>)` | Pure mapping |
| `DelegateExecutor<TIn, TOut>` | `(id, handler)` | General-purpose async work |
| `ApiCallExecutor` | `(id, ApiCallOptions, clientFactory)` | Templated HTTP call with egress control and idempotency key |
| `LlmExecutor` | `(id, LlmOptions, IModelGateway)` | Chat model call through Prism Gateway, with structured output, streaming, and the gateway's usage and cost. `(id, LlmOptions, clientResolver, pricing?)` is obsolete |
| `DelayExecutor` | `(id, TimeSpan, ITimerService)` | Durable delay — checkpoints and halts rather than blocking |
| `HumanApprovalExecutor<T>` | `(id)` | Approval as an explicit node rather than node configuration |
| `FanInExecutor<TItem, TOut>` | `(id, aggregate)` | Aggregates a fan-in barrier's inputs |
| `PublishDomainEventExecutor<T>` | `(id, broker, topic, …)` | Publishes a domain message, passing input through |
| `WaitForDomainEventExecutor<TIn, TPayload>` | `(id, subscriptions, topicFilter, …)` | Parks until a matching message arrives |

Three of them behave in ways worth knowing before you reach for them:

- **`DelayExecutor` does not sleep.** It writes a timer row, checkpoints and halts, so the instance
  releases its lease. A 24-hour delay costs no execution capacity, and survives a restart. It needs
  an `ITimerService` from `context.Services`.
- **`PublishDomainEventExecutor<T>` passes its input through unchanged.** Publishing is a side effect on
  the way past, so the node drops into an existing edge without rewiring the graph around it.
- **`WaitForDomainEventExecutor` runs twice.** The first pass registers a durable subscription and parks;
  after delivery the runner resumes from the checkpoint, the executor runs again, finds its payload
  and returns it. Anything it does before parking therefore happens twice — keep it to registering
  the wait.

`ApiCallExecutor` and `LlmExecutor` bind their templates through the shared `TemplateEngine`, so
`{{ context.Field }}` resolves against the message the node received. `ApiCallExecutor` enforces the
egress allow-list, attaches an `Idempotency-Key`, and surfaces a non-success status as a typed
`ApiCallFailureException` rather than a generic HTTP error.

### Custom executors

Derive from `HostExecutor<TIn, TOut>` and implement `ExecuteCoreAsync`. `HandleAsync` is sealed
because gate evaluation and the middleware pipeline live there and must not be overridden away.

```csharp
public sealed class GreetingExecutor(string id) : HostExecutor<GreetingContext, GreetingResult>(id)
{
    protected override ValueTask<GreetingResult> ExecuteCoreAsync(
        GreetingContext input,
        IWorkflowContext context,
        CancellationToken cancellationToken)
        => ValueTask.FromResult(new GreetingResult($"Hello, {input.Name}!"));
}
```

`TOut` is constrained to a reference type because the pause path returns `null` and the engine only
auto-sends non-null handler results — that is exactly what lets a gated or waiting executor park
without emitting a bogus message downstream.

Inside an executor, `Runtime` carries the per-instance context: `Runtime.InstanceId`,
`Runtime.TenantId`, `Runtime.Attempt`, `Runtime.CurrentSuperstep`, and the nullable hooks
`Runtime.Audit`, `Runtime.Notify` and `Runtime.Services`. Override `Metadata` to describe the node
for the graph endpoint.

### Edges

Edges come from the Agent Framework's `WorkflowBuilder`. The constructor takes the start node, and
`WithOutputFrom` names the node whose result becomes the workflow's result.

```csharp
Workflow workflow = new WorkflowBuilder(validate)
    .AddEdge(validate, enrich)                      // sequential
    .AddEdge<Order>(enrich, escalate,               // conditional: only when the predicate holds
        condition: order => order is { Amount: > 10_000m })
    .AddEdge<Order>(enrich, settle,
        condition: order => order is { Amount: <= 10_000m })
    .AddFanOutEdge(settle, [notifyOps, notifyCustomer])          // both targets
    .AddFanInBarrierEdge([notifyOps, notifyCustomer], complete)  // waits for every source
    .WithOutputFrom(complete)
    .WithName(Name)
    .Build();
```

| Method | Behaviour |
| --- | --- |
| `AddEdge(source, target)` | Unconditional |
| `AddEdge<T>(source, target, condition)` | Traversed only when the predicate holds for the message |
| `AddEdge(source, target, label, idempotent)` | Labelled for the graph view; `idempotent` permits re-adding the same edge |
| `AddFanOutEdge(source, targets)` | Sends to every target |
| `AddFanOutEdge<T>(source, targets, targetSelector)` | Sends to the subset the selector picks by index |
| `AddFanInBarrierEdge(sources, target)` | Target runs once every source has delivered |
| `WithOutputFrom(executor, …)` | Binds the workflow result; accepts several nodes |
| `Build(validateOrphans: true)` | Throws on a node no edge reaches — a typo, not a design |

Two conditional edges out of one node is how a branch is expressed; there is no separate switch
construct. Make the predicates exhaustive, or a message matching neither simply stops there and the
run completes with no output.

`FanInExecutor<TItem, TOut>` is the natural target of `AddFanInBarrierEdge`, since the barrier
delivers a list.

### Approval gates on a node

A node attached with no gate block runs autonomously. Pass one to require a human decision:

```csharp
ExecutorBinding settle = context.Node(new Settle("settle"), gate => gate
    .Mode(ExecutionMode.RequireApproval)
    .When<Order>(order => order.Amount > 25_000m)   // Conditional mode
    .Reason("RegulatedSettlement")
    .AssignTo("group:finance", "user:cfo")
    .RequireApprovers(2)
    .ExpiresAfter(TimeSpan.FromHours(8))
    .OnExpiry(ExpiryAction.Escalate, "group:exec")
    .AllowModification()
    .RequireSegregationOfDuties()
    .Locked());                                     // tenants may tighten, never weaken
```

Every gated node is reconfigurable per tenant at run time unless the author calls `.Locked()`. See
[Human approval gates](#human-approval-gates) for the decision flow and
[Tenant executor configuration](#tenant-executor-configuration) for precedence.

### Events on a node

Publishing and waiting are ordinary nodes; notifying is a call inside one. Resolve the broker and
subscription store from `context.Services`:

```csharp
var broker = context.Services!.GetRequiredService<IDomainEventBroker>();
var subscriptions = context.Services!.GetRequiredService<IDomainEventSubscriptionStore>();

ExecutorBinding publish = context.Node(new PublishDomainEventExecutor<OrderPlaced>(
    "publish-order-placed", broker, topic: "orders.placed", correlationKey: o => o.OrderId));

ExecutorBinding wait = context.Node(new WaitForDomainEventExecutor<Order, PaymentSettled>(
    "await-settlement", subscriptions, "payment.settled",
    correlationKey: o => o.OrderId, timeout: TimeSpan.FromDays(3)));
```

See [Events](#events-history-and-sse) and
[Event broker](#event-broker-and-event-driven-workflows).

### Failure classification

`Classify` decides what a thrown exception means for the instance.

| Disposition | Effect |
| --- | --- |
| `Retry` | Backoff and try again, until `MaxAttempts` or `MaxLifetimeHours` |
| `DeadStop` | Terminal. Retrying cannot help, so do not burn attempts discovering that |
| `Escalate` | Terminal, and flagged for operator attention |

`WorkflowFailure` carries `ExecutorId`, `Exception`, `AttemptCount`, `Superstep` and the executor's
`Metadata`, so a classifier can decide differently per node without inspecting message text.

The default classifier already handles the common cases — rate limits, overload and 5xx retry;
validation, structured-output and 4xx dead-stop — so a definition overrides it only where its own
domain disagrees, and delegates the rest:

```csharp
public FailureDisposition Classify(WorkflowFailure failure) => failure.Exception switch
{
    InsufficientFundsException  => FailureDisposition.DeadStop,   // retrying cannot help
    ReconciliationBreakException => FailureDisposition.Escalate,  // a human must look
    _ => DefaultFailureClassifier.Instance.Classify(failure)
};
```

Framework exceptions a classifier can match on: `WorkflowDeadStopException`,
`ApprovalRejectedException`, `WorkflowValidationException`, `StructuredOutputException`,
`ApiCallFailureException` (carries `StatusCode`, body excerpt and `Retry-After`),
`LlmRateLimitException`, `LlmOverloadedException`.

Throwing `WorkflowDeadStopException` from inside an executor is the direct way to say "this run is
over" without routing it through the classifier.

See [Retries and failure classification](#retries-and-failure-classification).

### Engine context inside an executor

`ExecuteCoreAsync` receives the Agent Framework's `IWorkflowContext`, which is separate from
`Runtime`: `Runtime` is what the host adds, `IWorkflowContext` is what the engine offers.

| Member | Purpose |
| --- | --- |
| `QueueStateUpdateAsync(key, value)` | Writes state that survives into the next checkpoint |
| `ReadStateAsync<T>(key)` / `ReadOrInitStateAsync<T>` | Reads it back after a resume |
| `RequestHaltAsync()` | Parks the run — the mechanism behind gates and event waits |
| `YieldOutputAsync(output)` | Emits a workflow output without being the terminal node |
| `SendMessageAsync(message, targetId)` | Sends to a specific node, bypassing edge routing |
| `AddEventAsync(workflowEvent)` | Raises an engine event, ordered with executor events |

Use `QueueStateUpdateAsync` rather than executor fields for anything that must survive a restart: an
executor instance is rebuilt on resume, and a field is gone with it.

### Middleware

Two seams, both registered at composition rather than declared by a workflow. Lower `Order` runs
earlier in the outer pipeline.

```csharp
public sealed class TimingMiddleware : IExecutorMiddleware
{
    public int Order => 10;

    // Narrow the scope; the default applies it to every node.
    public bool AppliesTo(ExecutorDescriptor descriptor) => descriptor.ExecutorId != "noisy";

    public async ValueTask InvokeAsync(
        ExecutorInvocationContext context, ExecutorDelegate next, CancellationToken ct)
    {
        long start = Stopwatch.GetTimestamp();
        await next(context, ct);
        // context.Output, context.Exception and context.Succeeded are all readable here.
        Record(context.Descriptor.ExecutorId, Stopwatch.GetElapsedTime(start), context.Succeeded);
    }
}
```

`IWorkflowMiddleware` wraps a whole run and sees `WorkflowInvocationContext` instead.
`ExecutorInvocationContext.Exception` is settable, so middleware can observe, replace or swallow a
failure as the pipeline unwinds — which is how retry-shaping and drift detection work without the
workflow knowing.

Built-in middleware comes from `AddBuiltInMiddleware()`: OpenTelemetry spans for runs and executors,
request/response logging, and LLM drift. See
[Registering workflows and middleware](#registering-workflows-and-middleware).

### A definition using all of it

```csharp
public sealed class OrderWorkflow
    : IWorkflowDefinition<OrderContext, OrderResult>,
      IAuditedWorkflowDefinition,
      IDomainEventTriggeredWorkflow,
      INotifyingWorkflow
{
    public string Name => "order";
    public string Version => "1.2.0";

    // Started by a domain message as well as by POST /workflows/order/instances.
    public IReadOnlyList<DomainEventTrigger> Triggers =>
        [new DomainEventTrigger { TopicFilter = "orders.placed" }];

    // Quiet by default; the interesting node stays loud. Streaming stays on.
    public NotificationPolicy Notifications { get; } = new()
    {
        Level = NotificationLevel.Lifecycle,
        ByNode = new Dictionary<string, NotificationLevel>(StringComparer.Ordinal)
        {
            ["settle"] = NotificationLevel.Standard
        },
        Emits = ["order.repriced"]
    };

    public AuditRecordDefinition AuditRecord { get; } = new(
        "order", "One order, as processed.",
        [
            new AuditSectionDefinition("submission", "What was submitted.", Multiple: false),
            new AuditSectionDefinition("step", "One processing step."),
            new AuditSectionDefinition("outcome", "How the run settled.", Multiple: false)
        ]);

    public ValueTask<Workflow> BuildAsync(WorkflowBuildContext context, CancellationToken ct)
    {
        var subscriptions = context.Services!.GetRequiredService<IDomainEventSubscriptionStore>();

        ExecutorBinding validate = context.Node(new Validate("validate"));

        ExecutorBinding settle = context.Node(new Settle("settle"), gate => gate
            .When<OrderContext>(order => order.Amount > 25_000m)
            .Reason("AmountAboveThreshold")
            .AssignTo("group:finance")
            .RequireApprovers(2)
            .Locked());

        ExecutorBinding awaitPayment = context.Node(
            new WaitForDomainEventExecutor<OrderContext, PaymentSettled>(
                "await-settlement", subscriptions, "payment.settled",
                correlationKey: o => o.OrderId, timeout: TimeSpan.FromDays(3)));

        ExecutorBinding complete = context.Node(new Complete("complete"));

        return new ValueTask<Workflow>(new WorkflowBuilder(validate)
            .AddEdge(validate, settle)
            .AddEdge(settle, awaitPayment)
            .AddEdge(awaitPayment, complete)
            .WithOutputFrom(complete)
            .WithName(Name)
            .Build());
    }

    public FailureDisposition Classify(WorkflowFailure failure)
        => DefaultFailureClassifier.Instance.Classify(failure);
}
```

### Versioning rules that bite

- **Executor ids are the key for tenant gate policies**, and policies are stored per workflow
  *version*. A tenant's configuration does not carry forward to a new version, so a version bump
  starts from the author's declared gates again.
- **An in-flight instance keeps the version it started on.** The registry resolves by the instance's
  recorded version, so redeploying a new version never changes the shape of a run already underway.
- **`POST /instances/{id}/rerun` in restart mode creates the new instance at the *current* version**,
  which is the one case where a rerun can behave differently from the original.
- Two definitions registered with the same name and version fail startup rather than one silently
  winning.


## Authoring with the DSL

> **Reference:** the normative definition of a document is the JSON Schema,
> [`schema/prism-workflow-dsl-1.0.json`](https://github.com/oss-brewers/Prism-Workflow/blob/master/docs/schema/prism-workflow-dsl-1.0.json), served at `GET /dsl/schema`.
> `GET /dsl/nodes` and `GET /dsl/functions` list the node kinds and PrEx functions a host offers.

Everything above authors a workflow in C#. This authors one as a **JSON document**: validated against
a published schema, interpreted at build time, and registered exactly like a compiled definition.
Nothing about the runtime changes — same graph, same executors, same gates, same events.

> **The governing rule: the DSL composes, it never computes.**
>
> A document declares *which* nodes exist, *how* they connect, and *when* an edge is taken. It never
> carries behaviour. Every unit of work a DSL workflow performs is a capability the host already
> shipped — a built-in node kind, or a custom node registered by name.

That is what makes a document safe to accept from outside the build and honest about its ceiling.
The answer to "the DSL cannot express this" is always *register a node*, never *embed a script*.

### Which one to reach for

They are peers, not a replacement. A realistic system uses both: engineers ship nodes, and workflows
wire them together.

| | Compiled definition | DSL document |
| --- | --- | --- |
| **Authored by** | An engineer with a build pipeline | Anyone with the schema |
| **Expresses** | Arbitrary behaviour | Composition of registered behaviour |
| **Typing** | Compile-time, generic | Runtime, JSON Schema per node |
| **Changed by** | A release | An edited document |
| **Ceiling** | The language | The registered node catalog |
| **Best for** | Domain logic, novel executors | Orchestration, per-tenant variation, fast iteration |

### A document end to end

```json
{
  "dsl": "prism.workflow/1.0",
  "name": "order-settlement",
  "version": "1.2.0",

  "context": {
    "type": "object",
    "required": ["orderId", "amount"],
    "properties": { "orderId": { "type": "string" }, "amount": { "type": "number" } }
  },

  "start": "price",
  "output": ["settle"],

  "nodes": [
    { "id": "price", "kind": "transform",
      "set": { "total": "$ctx.amount * 1.2" },
      "notify": { "name": "priced", "payload": { "total": "$.total" } } },

    { "id": "settle", "kind": "http",
      "method": "POST",
      "url": "https://ledger.internal/v1/settlements",
      "allowedHosts": ["ledger.internal"],
      "body": "{\"order\":\"{{ $ctx.orderId }}\",\"amount\":{{ $.total }}}",
      "gate": {
        "mode": "conditional",
        "when": "$.total > 25000",
        "reason": "RegulatedSettlement",
        "assignTo": ["group:finance"],
        "expiresAfter": "PT8H",
        "onExpiry": { "action": "escalate", "assignTo": ["group:exec"] },
        "locked": true
      } }
  ],

  "edges": [ { "from": "price", "to": "settle", "when": "$.total > 0" } ],

  "triggers":      [ { "topic": "orders.placed" } ],
  "notifications": { "level": "standard", "stream": true },
  "onFailure":     [ { "match": { "exception": "ApiCallFailureException", "status": "5xx" },
                       "disposition": "retry" } ],
  "audit":         { "sections": ["submission", "outcome"] },
  "limits":        { "maxAttempts": 5 }
}
```

`dsl` is a versioned media identifier, not decoration: it selects the schema and the interpreter, and
a major version this interpreter does not read is refused rather than half-understood.

### The envelope

Every DSL node sends and receives one message type, so every edge type-checks by construction:

```json
{ "ctx":  { "orderId": "ORD-1", "amount": 100 },
  "data": { "total": 120 },
  "meta": { "node": "price", "superstep": 1 } }
```

- **`ctx`** — the start context, frozen at the beginning and copied through unchanged. This is why an
  expression eleven nodes deep can still read `$ctx.orderId`. A compiled node closes over whatever
  C# scope it likes; a document has no scope, so the envelope carries one.
- **`data`** — the current value: what a node reads and what it replaces.
- **`meta`** — provenance the interpreter maintains.

The workflow's **result is `data`**, not the envelope. The context is machinery, not an answer.

### PrEx, the expression language

Conditions, guards, correlation keys and projections all need some computation. The grammar is
closed: total (no exceptions), pure (no I/O), and statically checkable, so a typo fails a document
review rather than a production run.

**Roots.** `$` is the current `data`, `$ctx` the frozen start context, `$run` the run's identity
(`instanceId`, `tenantId`, `workflow`, `version`, `attempt`, `superstep`, `now`).

There is deliberately no `$node.<id>`. The engine is message-passing, so a prior node's output is not
ambiently available and a root that pretended otherwise would be a lie. Carry values forward in
`data` — that is what a `transform` node is for.

**Operators**, loosest to tightest: `||`, `&&`, comparison, `+ -`, `* / %`, unary `!` and `-`.
Comparison is non-associative: `a < b < c` is refused rather than silently comparing a boolean to a
number.

**Functions** — the whole list, and an unknown name is a validation error with a nearest-match
suggestion:

| Function | Result |
| --- | --- |
| `len(x)` | Length of a string, array or object; `0` otherwise |
| `has(path)` | Whether the path resolved to anything at all |
| `lower(s)` / `upper(s)` | Case folding, invariant culture |
| `contains(s, sub)`, `startsWith(s, p)`, `endsWith(s, p)` | Ordinal string tests |
| `matches(s, pattern)` | Regex. The pattern must be a **string literal**, and matching times out at 200 ms |
| `coalesce(a, b, …)` | First argument that is neither absent nor null |
| `number(x)`, `string(x)`, `bool(x)` | Explicit coercion |

**Semantics worth knowing before you are surprised by them:**

- **Absence is a value.** A path that does not resolve yields *absent*, which never throws.
- **Absence makes every comparison false — including `!=`.** Asking whether a field you never set
  differs from a value should not be answered "yes". Use `has()` to ask about presence.
- **Conditions are strictly boolean.** Only `true` is true. Absent, `null`, `0` and `""` are all
  false. There is no truthiness ladder.
- **Comparison is JSON-typed.** Number-to-number is numeric, string-to-string is ordinal, anything
  cross-type is false. No coercion ladder.
- **Arithmetic is decimal, and numbers only.** These documents price orders, so binary floating point
  is the wrong default — `0.1 + 0.2` is `0.3`. `+` does not concatenate strings; that is what
  templates are for.
- **Division by zero yields absent**, not an error.

**Determinism.** `$run.now` is **forbidden in edge conditions and gate predicates**, and permitted in
templates. `BuildAsync` runs once per attempt, and a resumed instance must retrace the routing its
checkpoint recorded; a condition reading the clock could take a different branch, which is silent,
intermittent and close to undebuggable. The validator refuses it by static inspection.

**Templates.** A `{{ … }}` placeholder in a URL, header, body or prompt evaluates a full PrEx
expression: `{{ $ctx.orderId }}`, `{{ $.total * 1.2 }}`. An absent placeholder renders empty. A bare
string in `when`, `set` or `correlationKey` is PrEx directly — no field accepts both conventions.

### Node kinds

| `kind` | Maps to | Produces in `data` |
| --- | --- | --- |
| `transform` | `TransformExecutor` | The `set` map merged into `data` (or replacing it) |
| `http` | `ApiCallExecutor` | `{ status, body }` |
| `llm` | `LlmExecutor` | `{ text, value, model, inputTokens, outputTokens, costUsd, cost, currency, finishReason, elapsedMs }` |
| `delay` | `DelayExecutor` | Unchanged — a delay is about *when*, not *what* |
| `approval` | `HumanApprovalExecutor` | Unchanged; the node exists to be the place a human decides |
| `publish` | `PublishDomainEventExecutor` | Unchanged; publishing is a side effect on the way past |
| `wait-event` | `WaitForDomainEventExecutor` | The delivered payload |
| `fan-in` | Barrier aggregation | `{ <into>: [ …each branch's data… ] }` |
| `custom` | A registered `IDslNodeFactory` | Whatever the factory's executor produces |

There is **no `delegate` kind**, and there never will be. Arbitrary code is precisely what a document
must not carry.

`http` and `llm` are the framework's own executors, hosted inside the DSL node — the egress
allow-list, the `Idempotency-Key`, structured output, cost accounting and `llm.completed` all behave
exactly as they do for a compiled workflow.

### Custom nodes — the extension seam

```csharp
public sealed class RiskScoringNodeFactory : IDslNodeFactory
{
    public string Name => "score-risk";

    public JsonNode? ParameterSchema => JsonNode.Parse("""
        { "type": "object", "required": ["threshold"],
          "properties": { "threshold": { "type": "number" } } }
        """);

    public IHostExecutor Create(DslNodeContext context)
        => new RiskScorer(context.Node.Id, context.Parameters["threshold"]!.GetValue<decimal>());
}
```

```json
{ "id": "score", "kind": "custom", "node": "score-risk", "with": { "threshold": 0.82 } }
```

The executor must be a `HostExecutor<DslMessage, DslMessage>` and must use the id the document
declared — gate policy and node state key off it. `ParameterSchema` is validated against `with` at
**registration**, so a bad parameter fails startup rather than surprising a run.

### Registration

```csharp
builder.Services.AddWorkflowHost(config)
    .AddWorkflow<ExampleOrderWorkflow>()                       // compiled, unchanged
    .UseDsl()                                                  // routes work before any document exists
    .AddDslNode(new RiskScoringNodeFactory())
    .AddDslWorkflow("workflows/order-settlement.json")
    .AddDslWorkflowsFromDirectory("workflows/", "*.workflow.json");

app.MapWorkflowApi();
app.MapDslApi();
```

Order does not matter: documents are validated once the container is built, against the *complete*
node catalog. A document that fails validation **fails startup**, with every diagnostic logged — the
same place a bad compiled workflow fails.

### Validation

Two phases, because one cannot do the job.

**JSON Schema** checks shape — required properties, `kind`-discriminated variants, id and SemVer
patterns. Published at `docs/schema/prism-workflow-dsl-1.0.json` and served from `GET /dsl/schema`,
so an editor gives completion and inline errors before the document reaches a host.

**The semantic validator** checks everything a schema cannot express, each with a stable code:

| Codes | Cover |
| --- | --- |
| `DSL01xx` | DSL version, malformed JSON, schema violations, hash conflicts |
| `DSL02xx` | Duplicate ids, unknown `start`/`output`/edge endpoints, duplicate edges |
| `DSL03xx` | Unreachable nodes, dead ends, cycles with nothing that yields, unreachable barrier sources |
| `DSL04xx` | Expression parsing, unknown functions, non-deterministic conditions, depth |
| `DSL05xx` | Gates on non-gateable kinds, conditional gates with no predicate, escalation with no assignees |
| `DSL06xx` | Unregistered custom nodes, bad `with` parameters, missing egress hosts |
| `DSL07xx` | Document, node, edge and expression limits |

Every diagnostic carries a JSON Pointer:

```
DSL0412  error  /nodes/3/gate/when   Unknown function 'lookupCustomer'.  Did you mean 'coalesce'?
DSL0207  error  /edges/5/to          Edge targets 'setle', which is not a node.  Did you mean 'settle'?
DSL0301  warn   /nodes/7             Node 'notify' is unreachable from 'price'.
```

A cycle is refused only when nothing on it yields — polling and wait-and-recheck are legitimate, but
a cycle of pure compute nodes is a hot spin. Put a `delay`, `wait-event` or `approval` node on it.

Environment-dependent checks report as **skipped** rather than passed when there is no host to check
against, because a check that silently did not run is worse than one that openly did not.

### Versions are immutable

A document registers as `(name, version)` like any workflow, and the framework's rule applies:
**a published version is immutable.** Identity is a canonical SHA-256 (RFC 8785) of the document —
reformatting and property reordering do not change it, one byte of behaviour does. Registering a
document whose `(name, version)` is known with a different hash is a startup failure naming both
hashes. Editing a workflow means bumping the version.

It also answers the operational question directly: *is this instance running the document I am
looking at?* `GET /dsl/documents` reports each registered document's hash.

### Routes

| Route | Purpose |
| --- | --- |
| `GET /dsl/schema` | The published JSON Schema, for editor completion |
| `GET /dsl/nodes` | Built-in kinds and every registered custom node, with parameter schemas |
| `GET /dsl/functions` | The closed expression vocabulary, with arities |
| `GET /dsl/documents` | Registered documents and their hashes |
| `POST /dsl/validate` | Validate without registering — what an authoring tool calls |

`POST /dsl/validate` reflects the host's registered node names back to the caller, so it takes the
same authorization as the catalog routes.

The ordinary catalog answers the same question from the other direction: `GET /workflows/{name}`
reports `source` — `"dsl"` or `"compiled"` — and, for a document, the `documentHash`. A compiled
definition reports `"compiled"` with a null hash, so an operator reading one catalog can tell which
front end authored each version without knowing in advance that the DSL is installed.

### Limits

Document ≤ 1 MB, nodes ≤ 500, edges ≤ 2000, expression depth ≤ 32, regex match ≤ 200 ms. All
configurable down through `ConfigureDsl`, none up.

### What the DSL does not do

Stated plainly, so you meet the boundary here rather than in an error message:

- **No loops or iteration.** There is no `foreach`, and no way to sum an array. Fan-out over branches
  is the intended shape. Unbounded iteration in a checkpointed engine has real semantics to work out
  first.
- **No sub-workflows.** The engine supports composing workflows; resolving and version-pinning one
  document from another needs its own design.
- **No runtime publication.** Documents load from disk at startup. A management API that accepts them
  at run time changes the registry from immutable to mutable, which touches version resolution,
  dispatch, authorization and tenancy.
- **No export from C#.** A compiled definition cannot be emitted as a document. The DSL is a
  different way in, not a serialization of the compiled path.

## Workflow audit records

Events answer "what did the runtime do". An audit record answers "why is this result defensible" —
the plan a node formed, the input it worked from, the output it produced, and what it published.
Those are workflow-specific questions, so the framework supplies the hook and the storage but not the
schema.

The mechanism has three stages, and the separation between them is the point.

**1. The definition declares the shape.** A definition that keeps a record implements
`IAuditedWorkflowDefinition` and returns an `AuditRecordDefinition`: a root aggregate kind plus the
child sections that may hang off it.

```csharp
public sealed class ExampleWorkflowDefinition
    : IWorkflowDefinition<ExampleContext, ExampleResult>, IAuditedWorkflowDefinition
{
    public AuditRecordDefinition AuditRecord => ExampleAuditRecord.Definition;
}

public static class ExampleAuditRecord
{
    public const string RootKind = "example-workflow";

    // Section kinds are written into storage, so they are part of the workflow's contract —
    // name them as constants rather than repeating string literals at each call site.
    public const string Submission = "submission";
    public const string Plan = "plan";
    public const string Output = "output";

    public static readonly AuditRecordDefinition Definition = new(
        RootKind,
        "A workflow-specific audit record for the important steps in a run.",
        [
            new AuditSectionDefinition(Submission, "The input values and context used at start.", Multiple: false),
            new AuditSectionDefinition(Plan, "The plan the workflow formed before acting."),
            new AuditSectionDefinition(Output, "The resulting decision or artifact.")
        ]);
}
```

**2. The runtime hands every node a recorder.** `WorkflowRunner` reads the interface at build time
and, when an `IAuditRecordStore` is registered, constructs a `WorkflowAuditRecorder` bound to the
definition and the instance. Executors reach it through `HostExecutorRuntime.Audit`; a definition
wiring its own nodes reads `WorkflowBuildContext.Audit`. Both are nullable — a workflow that declares
no record gets none, and no executor needs to know which is the case.

```csharp
if (Runtime.Audit is { } audit)
{
    await audit.OpenAsync(input.RunId, attributes: null, cancellationToken);
    await audit.RecordAsync(ExampleAuditRecord.Output, item.Id, result, cancellationToken);
    await audit.CloseAsync(AuditRecordStatus.Completed, cancellationToken);
}
```

**3. Storage stays generic.** `IAuditRecordStore` holds a root row and a stream of entries whose
section kind is a string and whose payload is opaque JSON. A new workflow with a completely different
record needs no schema change. The framework default is `InMemoryAuditRecordStore`;
a store package displaces it with a store in its own database (`AddPostgreSqlStores`, `AddSqlServerStores`).

Guarantees the recorder makes:

| Rule | Reason |
| --- | --- |
| An undeclared section kind is logged and dropped | The declared shape is the contract, not a suggestion |
| Re-recording the same `(section, key)` replaces the entry | A retried executor corrects its record rather than contradicting it |
| Entries carry a monotonic sequence | Order of work survives storage that does not preserve insertion order |
| A store failure is swallowed and logged, never rethrown | An audit write explains work that already happened; failing the work because its explanation could not be filed trades a correct result for a missing one |
| `CloseAsync` before any `OpenAsync` writes nothing | A root with no identity is worse than no root |

Because a failed write is invisible to the workflow, order matters at the edges: record a publication
failure *before* letting it propagate, so the record explains the failure it caused.

The record is readable through the framework's own route — see
[Instances and diagnostics](#instances-and-diagnostics) — which projects the stored entries back
through the declared sections. Every declared section appears whether or not anything has been
recorded into it yet, so a caller reading a run in progress sees what is still outstanding as readily
as what is done.

### The worked example

`src/Prism.Workflows.Service/Workflows/ExampleOrder` is a runnable version of everything above, registered
by the host as workflow `example-order`. The work it does is deliberately dull — plan, price each
line, total — because the point is the auditing around it.

| File | What it shows |
| --- | --- |
| `ExampleOrderAuditRecord.cs` | The declaration in one place, section kinds as constants because they are part of the workflow's contract |
| `ExampleOrderWorkflow.cs` | `OpenAsync` with attributes, a single-entry plan, per-line entries keyed by SKU, and both terminal paths |

Two details in it are worth copying rather than the shape of the record itself.

Per-line entries are keyed by SKU. Because re-recording the same `(section, key)` replaces, a retried
attempt corrects the record instead of appending a second, contradictory line. Keying by something
stable about the work — rather than leaving the key null or generating one per attempt — is what buys
that.

The failure path records the outcome *before* throwing:

```csharp
var failure = new WorkflowDeadStopException($"Line '{line.Sku}' cannot be priced.");

if (audit is not null)
{
    await audit.RecordAsync(ExampleOrderAuditRecord.Outcome, null,
        new { status = "Failed", failedSku = line.Sku, reason = failure.Message, total }, cancellationToken);
    await audit.CloseAsync(AuditRecordStatus.Failed, cancellationToken);
}

throw failure;
```

Start it, then read the record back:

```bash
curl -X POST http://localhost:5000/workflows/example-order/instances \
  -H 'Content-Type: application/json' \
  -d '{"context":{"orderId":"ORD-1","lines":[{"sku":"SKU-A","quantity":2,"unitPrice":10.50}]}}'

curl http://localhost:5000/workflows/example-order/instances/{id}/state
```

Adding `"failOnSku": "SKU-A"` to the context exercises the failure path. `ExampleOrderWorkflowTests`
in the integration suite covers both, along with the empty-section case and the fact that the host's
SQLite store — not the framework default — is what holds the result.

## Registering workflows and middleware

The API host uses a fluent registration builder:

```csharp
builder.Services
  .AddPrism(builder.Configuration)
    .AddWorkflow<GreetingWorkflow>()
  .AddWorkflowMiddleware<CustomWorkflowMiddleware>()
  .AddExecutorMiddleware<CustomExecutorMiddleware>();
```

A prebuilt definition instance can also be registered:

```csharp
builder.Services
  .AddPrism(builder.Configuration)
    .AddWorkflow(new GreetingWorkflow());
```

Workflows the host is not composed with — kept in a database, published from an editor, compiled
from a canvas — come from a source the registry asks at run time:

```csharp
builder.Services
  .AddPrism(builder.Configuration)
    .AddWorkflowSource<CanvasCatalog>();   // IWorkflowDefinitionSource
```

Start-up registrations always win. A source can add workflows and versions, and can make a
definition private to one tenant. Sourced workflows are not listed by `GET /workflows`. The run-time
registry's resolution order, caching and the promises a source makes are in
[Workflows the host was not composed with](#workflows-the-host-was-not-composed-with).

`AddPrism(...)` registers the workflow host, built-in middleware, background services, control-plane UI, and the default in-memory stores. Set `Prism:SqlServer:ConnectionString` to replace the in-memory stores with the EF Core SQL Server implementations in `Prism.Workflows.Stores.SqlServer` (registration refuses to start under `InvariantGlobalization=true`, which SqlClient cannot connect under), and set `Prism:Redis:ConnectionString` to enable Redis Streams, cross-replica control messages, and the cross-service event broker.

### Middleware ordering

Both middleware interfaces expose an `Order` property. Lower values run earlier in the outer pipeline. Workflow middleware wraps an entire run; executor middleware wraps a single host executor invocation.

```csharp
public sealed class CustomExecutorMiddleware : IExecutorMiddleware
{
    public int Order => 100;

    public bool AppliesTo(ExecutorDescriptor descriptor)
        => descriptor.ExecutorId.StartsWith("payment-", StringComparison.Ordinal);

    public async ValueTask InvokeAsync(
        ExecutorInvocationContext context,
        ExecutorDelegate next,
        CancellationToken cancellationToken)
    {
        await next(context, cancellationToken);
        // Inspect or transform context.Output and context.Exception here.
    }
}
```

Middleware can use `ExecutorInvocationContext.Items` and the shared `MiddlewareContextKeys` values for per-invocation data such as outbound call capture, LLM usage, and prompt version.

## Embedding Prism Workflow

Prism Workflow can run as the engine beneath another platform rather than as the host itself. A platform that keeps its workflows in its own database, compiles them from a canvas, and owns its tenants embeds Prism Workflow like this:

> **The embedding host owns the definitions, the tenants and the database. Prism Workflow owns the run.**

Calling `AddWorkflowHost` without `MapWorkflowApi` registers the runtime and exposes no routes. What follows covers three things: where definitions come from, which executors run, and what a store must do.

### Workflows the host was not composed with

Register a source, and the registry asks it for any workflow it does not have:

```csharp
builder.Services
    .AddWorkflowHost(builder.Configuration)
    .AddBackgroundServices()
    .AddWorkflowSource<CanvasCatalog>();   // or .AddWorkflowSource(instance)

public sealed class CanvasCatalog(ICanvasStore canvases, ICanvasCompiler compiler) : IWorkflowDefinitionSource
{
    public async ValueTask<ResolvedWorkflow?> FindAsync(WorkflowLookup lookup, CancellationToken ct)
    {
        // lookup.Version is null when the caller wants whatever is current.
        Canvas? canvas = await canvases.FindPublishedAsync(lookup.Name, lookup.Version, lookup.TenantId, ct);
        if (canvas is null) return null;                  // no such workflow: 404 / dead-stop

        return new ResolvedWorkflow(compiler.Compile(canvas))
        {
            TenantId = canvas.IsShared ? null : canvas.OwnerTenantId
        };
    }
}
```

**Resolution order.** First, a definition registered at start-up always wins. A source can add workflows and versions but cannot replace one the host was composed with, and a lookup with no version for a registered name never reaches a source. Next, when the lookup names a version, a definition a source already produced is reused: the tenant's own first, then the shared one. Finally, the sources are asked in registration order, and the first answer wins.

**The four promises a source makes.**

| Promise | Why |
| --- | --- |
| A version is immutable: two answers for one name and version describe the same graph | Instances, checkpoints and gate policies are keyed by name and version. A graph that changes under a parked instance resumes a checkpoint that no longer fits it |
| It answers after a restart, on any replica | An instance resolves its definition again on every resume, retry and claim. This is why the contract is pull rather than push: a definition handed to one process would be gone after the first restart |
| Null means "no such workflow"; an exception means "cannot say right now" | A start for an unknown name is a 404, and a run whose version has gone is dead-stopped. A source that throws fails the start with a 500 and nothing created, or reschedules the run with the ordinary retry backoff and attempt budget |
| It returns what it was asked for | A definition whose name differs from the lookup, whose version differs from the one asked for, or that has no version is refused loudly, as a defect in the source |

A sourced definition is also refused if it declares an invalid notification name (the check start-up applies) or any domain-event trigger, because triggers are subscribed from the start-up catalog and would never fire.

**Tenant-private definitions.** Setting `ResolvedWorkflow.TenantId` makes a definition private to that tenant. The registry holds it apart from the shared definition and from every other tenant's. It never returns it for a lookup made on behalf of another tenant: to that caller there is no such workflow, so a start returns 404 just as it would for an unknown name. The owner is carried on `WorkflowDescriptor.TenantId`. Operator paths acting for the all-tenants scope (`0`) can resolve a private definition, for example to set a host-wide gate policy on it. A lookup that names no tenant sees shared definitions only.

**What is held.** Each replica holds up to `Prism:Workflow:Registry:ResolvedCapacity` sourced definitions (default 1,024), least recently used first out. Dropping one is harmless: a run in progress keeps its descriptor, and the next lookup asks the source again. A lookup with no version goes to the source every time, because only the source knows when "current" moves; the version it names is then served from what is held, so one version is one object. Concurrent first lookups for one workflow share a single trip to the source, so a burst of starts compiles a new graph once. A caller that cancels its own wait does not cancel the lookup for the others. A failure is never held: the next lookup asks again.

`IWorkflowRegistry.Invalidate(name, version, tenantId)` forgets held definitions on this replica: one version, one tenant's (`0` means the shared ones), or every one for a name. It exists for a host that withdraws a draft, not as a way to change a published version.

**What deliberately does not change.**

- `GET /workflows` and `GET /workflows/{name}` list start-up definitions only. A source is asked for one workflow at a time and cannot be enumerated, so a host with sourced workflows lists them from its own storage. Every route that resolves by name and version works for a sourced workflow, including `GET /workflows/{name}/versions/{version}/nodes` and all instance routes.
- Gate policies need nothing new. A sourced workflow has a real name and version, so a tenant configures its nodes like any other's.
- The synchronous `IWorkflowRegistry.Resolve` remains for callers that cannot await. It sees start-up definitions and shared sourced definitions already held, and never asks a source. Everything inside the library resolves with `ResolveAsync` and the tenant it acts for.

A DSL document works as a source's answer too: return `DslWorkflowDefinition.Create(DslParser.ParseOrThrow(text))`. Its `DocumentHash` is a direct way to keep the immutability promise.

### Framework executors as nodes

A canvas compiler produces Agent Framework executors, not `HostExecutor<TIn, TOut>`. `Node` takes those as well:

```csharp
ExecutorBinding review = context.Node(compiledNode, gate => gate
    .Mode(ExecutionMode.RequireApproval)
    .Reason("CanvasReview"));
```

An adapter stands in the graph in the executor's place, with the same id and the same accepted, sent and yielded types, so the graph is wired exactly as it would be with `RawNode`. Each message is handled as a host executor handles one: the gate is evaluated, the run parks or the message is rejected, and the executor middleware pipeline runs, with the wrapped executor at its centre. The node is listed in the catalog as configurable, so a tenant can gate it without the canvas declaring a gate.

- **The event stream is unchanged.** A wrapped executor produces the same events, in the same order and with the same ids, as the same executor bound raw. Invocations of every attached executor are recorded from the engine's own events, in stream order; a delivery that parks announces itself first, so its `executor.invoked` always precedes the approval it raises.
- **Lifecycle hooks are forwarded.** Executors that keep state in fields and save it in `OnCheckpointingAsync` survive a resume. The forwarding uses reflection over five `protected internal` hooks. If an Agent Framework upgrade renames one, a Prism Workflow test fails, and the adapter refuses to construct rather than silently losing state.
- **Middleware observes, but cannot redirect.** Middleware sees the wrapped executor's result, exception and elapsed time. It cannot replace what the executor has already sent.

**A gate in front of what cannot carry one.** `AIAgent` bindings, request ports and sub-workflow bindings are factories, not executor instances, so the adapter does not apply to them. Bind them with `RawNode`, and put a gate in front:

```csharp
ExecutorBinding approve = context.Gate<OrderContext>("approve-dispatch", gate => gate
    .Mode(ExecutionMode.RequireApproval)
    .AllowModification());
ExecutorBinding dispatch = context.RawNode(dispatchAgent.BindAsExecutor());

builder.AddEdge(prepare, approve).AddEdge(approve, dispatch);
```

`Gate<T>` is an identity node. Once the gate allows it, the message is passed on unchanged, or with an approver's amendment when the gate permits one. It adds one node and one pair of executor events to the graph. It does not bring middleware to the node behind it.

The engine's own events from these executors are recorded too. See [Events from framework executors](#events-from-framework-executors).

The design and its reasoning are in the embedded-host design document. The adapter spike that settled what Agent Framework permits is in [`spikes/framework-executor-adapter/REPORT.md`](https://github.com/oss-brewers/Prism-Workflow/blob/master/spikes/framework-executor-adapter/REPORT.md).

### Answering request ports

An Agent Framework request port asks for something from outside the run: a user's input, a tool's
approval, a value another system holds. When the engine raises the request, the runner records it in
`IExternalRequestStore`, writes `request.pending` with the request id, the port id and the request's
data, and the engine halts. The instance parks in `AwaitingInput` with no lease, at the checkpoint
that holds the request, and `workflow.waiting` closes the stream for now.

```csharp
ControlResult result = await control.RespondAsync(instanceId, requestId,
    JsonSerializer.SerializeToElement(new { answer = "cost centre 7" }), user, cancellationToken);
// → request.answered; the instance is Dispatchable
```

Any replica may take the answer. It is stored, `request.answered` is written, and the instance is
woken. Whichever replica claims it next resumes the run from the checkpoint, the engine raises the
request again, the runner finds the stored answer and sends it, binding it to the response type the
port declared. Nothing before the request runs again.

| Rule | Why |
| --- | --- |
| One answer wins | A second answer to the same request returns `AlreadyAnswered` (`409`) and writes nothing |
| An answer can arrive before the run parks | It finds the instance still running and cannot wake it; the run looks for answers after it parks and wakes itself |
| A cancelled instance's requests are dropped | An answer to one is refused |
| A request is announced once | The engine raises it again on every resume from a checkpoint that holds it; the record is what tells the runner it has already been asked |

`GET /instances/{id}/requests` lists an instance's requests with their state, and
`POST /instances/{id}/requests/{requestId}/response` answers one over HTTP.

### Interactive starts and process roles

A start writes a `Pending` row, and an idle dispatcher claims every 0.5 to 1.5 seconds. A start whose
first event a user is waiting for claims its instance at once on the replica that accepted it:

```csharp
await launcher.StartAsync("chat", null,
    new StartInstanceRequest { Context = input, ClaimImmediately = true }, tenantId, runId, cancellationToken);
```

The claim is the store's optimistic transition, so it races every replica's polling safely: one wins,
and a claim that loses or finds this replica draining or full leaves an ordinary pending instance.
`DispatcherService.TryClaimAsync(instanceId)` does the same for an instance woken by an answer or a
decision. Neither needs the dispatcher's loop to run in that process; they need the runtime.

A deployment that gives its processes roles runs only some background services in each:

```csharp
host.AddBackgroundServices(services =>
{
    services.None();
    services.Dispatcher = true;        // this process runs instances (and drains its leases)
});

host.AddBackgroundServices(services => services.Dispatcher = false);   // sweepers and retention only
```

`Dispatcher`, `ApprovalExpiry`, `DomainEvents`, `DomainEventWaits` and `Retention` are on unless
switched off; `AddBackgroundServices()` with no argument runs them all, as before.

### Proving a store

A host that brings its own database brings its own stores. `Prism.Workflows.Testing` holds one contract per store interface: instances, events, approvals, gate policies, logs, audit, audit records, blobs, domain-event subscriptions, checkpoints and the cache. Each contract states as runnable cases the rules the interface remarks describe: optimistic transitions, terminal states that stay terminal, a claim that hands each instance to one replica under contention, gap-free event sequences, one winning decision.

```csharp
var contract = new InstanceStoreContract(context =>
    ValueTask.FromResult<IInstanceStore>(new PostgresInstanceStore(dataSource, context.Clock)));

foreach (ContractCase @case in contract.Cases)
{
    await @case.Run();   // or one [Theory] row per case under your own test framework
}
```

The package depends on `Prism.Workflows` alone and on no test framework or assertion library, so it runs under xunit 2 or 3, NUnit, MSTest or a console loop. A failed case throws `StoreContractException` naming the rule. Each case gets a fresh context with its own clock and its own tenant and ids, so a provider's whole suite can share one database. The package README walks through writing a provider's test class.

The request-port store has its contract too (`ExternalRequestStoreContract`): a second raise keeps the first record, and of concurrent answers exactly one wins.

Both stores in this repository are held to every contract. The in-memory stores run them in `Prism.Workflows.UnitTests`, and the SQL Server stores (`Prism.Workflows.Stores.SqlServer`) run them in `Prism.Workflows.StoreTests` on a Testcontainers SQL Server. The SQL Server run, the first time those stores were ever tested, found and fixed a dozen defects, from a claim that was not atomic to lease renewal that never checked the owner.

## Instance lifecycle

The control-plane status is a superset of the Agent Framework run status.

| Status | Meaning | Claimable | Terminal |
| --- | --- | --- | --- |
| `Pending` | Accepted but not yet claimed | Yes | No |
| `Running` | Actively executing | No | No |
| `AwaitingInput` | Waiting for an external workflow request | No | No |
| `AwaitingApproval` | Waiting for an approval decision | No | No |
| `Suspended` | Parked until explicitly resumed | No | No |
| `RetryScheduled` | Retryable failure is waiting for its next time | Yes | No |
| `Dispatchable` | Explicitly woken and ready to claim | Yes | No |
| `Completed` | Finished with a result | No | Yes |
| `Failed` | Failed after retry handling | No | Yes |
| `DeadStopped` | Business or policy failure is terminal | No | Yes |
| `Cancelled` | Cancellation completed | No | Yes |

A normal run follows this shape:

```text
Pending -> Running -> Completed
                   -> AwaitingApproval -> Dispatchable -> Running
                   -> AwaitingInput
                   -> RetryScheduled -> Running
                   -> Suspended -> Dispatchable -> Running
                   -> Failed / DeadStopped / Cancelled
```

```mermaid
stateDiagram-v2
    [*] --> Pending
    Pending --> Running: dispatcher claims
    RetryScheduled --> Running: retry due
    Dispatchable --> Running: dispatcher claims
    Suspended --> Dispatchable: resume
    AwaitingApproval --> Dispatchable: decision accepted
    Running --> Completed: workflow output
    Running --> AwaitingApproval: approval gate trips
    Running --> AwaitingInput: external request
    Running --> RetryScheduled: retryable failure
    Running --> Suspended: operator suspend
    Running --> Failed: retries exhausted
    Running --> DeadStopped: terminal failure
    Running --> Cancelled: cancellation
    AwaitingInput --> Dispatchable: response supplied
    Completed --> [*]
    Failed --> [*]
    DeadStopped --> [*]
    Cancelled --> [*]
```

Instances pin the workflow version used at creation. New starts resolve the highest registered version unless the caller supplies `?version=`. A resume attempts to resolve the exact pinned version; if it is unavailable, the instance is dead-stopped with `WorkflowVersionUnavailable`.

## Retries and failure classification

The workflow owns failure classification through `Classify(WorkflowFailure)`. The host applies the result after the engine reports an executor or workflow failure.

| Disposition | Host behavior |
| --- | --- |
| `Retry` | Schedule a retry with exponential backoff and configured jitter, unless attempts or lifetime are exhausted |
| `DeadStop` | Mark the instance `DeadStopped` and record the terminal reason |
| `Escalate` | Move the instance to `AwaitingInput` for external handling |

The default classifier treats transient transport, timeout, rate-limit, and server errors as retryable and validation, approval rejection, and ordinary client errors as terminal. A workflow can override this policy for business-specific cases such as duplicate payments.

Default retry settings:

- Maximum attempts: `5`
- Backoff base: `2` seconds
- Backoff cap: `300` seconds
- Jitter: `Full`
- Maximum lifetime: `24` hours

Retries must be designed for at-least-once execution. Side-effecting executors should use idempotency keys or an application-level deduplication strategy.

## Checkpoints and resumption

The host uses `ICheckpointStore<JsonElement>` through `CheckpointManager.CreateJson(...)`. The default cadence is `SuperStep`, which records a checkpoint after each completed superstep. Other modes are:

- `None`: no checkpoints; the workflow is not resumable from a process-loss point.
- `SuperStep`: checkpoint each superstep.
- `Manual`: the workflow chooses checkpoint boundaries through the framework context.

The overflow checkpoint store keeps small payloads inline and sends larger payloads through the blob store abstraction. The default inline threshold is 256 KiB.

Resumption rebuilds the workflow graph from the pinned definition and calls the framework resume path with the instance's `LatestCheckpointId`. A crash after an external side effect but before checkpoint commit can cause that executor to run again. This is intentional at-least-once behavior, not exactly-once execution.

The runner writes `LatestCheckpointId` as each superstep's checkpoint commits, and every continuation resumes from it:

| Continuation | Resumes from | Runs again |
| --- | --- | --- |
| An approval decided | The checkpoint before the superstep the gate parked in: a gate halts the engine before that superstep's checkpoint | The gated node, now with its decision, and any node that ran beside it in that superstep |
| A request answered | The checkpoint of the superstep that raised the request, which still holds it | Nothing; the answer is sent as the engine raises the request again |
| A retry after a failure | The last checkpoint before the failing superstep | The failing superstep |
| A lease lost, a replica stopped or killed | The last checkpoint recorded before it stopped | The superstep it stopped in |

A run that is told to stop — a lost lease, an operator's cancel, a replica shutting down — ends without writing anything that reads as an outcome, and its engine is cancelled with it, so no node goes on running on that replica while another takes the instance over. Before, the token stopped only the watching: the engine's quiet end of stream was taken for a completed graph, and the engine itself ran on. `workflow.started` carries `resumed: true` on every claim that resumes. The operator path, `POST /instances/{id}/rerun` with `mode: "resume"` and a `fromCheckpointId` from `GET /instances/{id}/checkpoints`, still resumes from a checkpoint of the operator's choosing.

## Human approval gates

Approval gates are declared beside the executor binding:

```csharp
var payment = context.Node(
    new PaymentExecutor("submit-payment"),
    gate => gate
        .Mode(ExecutionMode.Conditional)
        .When<PaymentRequest>(request => request.Amount > 25_000m)
        .Reason("Payment exceeds approval threshold")
        .AssignTo("group:finance")
        .RequireApprovers(2)
        .ExpiresAfter(TimeSpan.FromHours(8))
        .OnExpiry(ExpiryAction.DeadStop)
        .AllowModification());
```

Gate modes:

- `Autonomous`: always proceed.
- `RequireApproval`: always create an approval before execution.
- `Conditional`: evaluate the configured predicate; only a tripped predicate pauses the executor.

When a gate trips:

1. The approval request is persisted.
2. An `approval.requested` event is emitted into the same instance event sequence as progress.
3. The executor does not run and the instance transitions to `AwaitingApproval`.
4. An authorized decision changes the approval state and wakes the instance.
5. The instance resumes from its checkpoint and the approved executor can run.

```mermaid
sequenceDiagram
  participant W as Workflow runner
  participant X as Host executor
  participant G as Gate evaluator
  participant P as Approval store
  participant B as Event sink
  participant H as Approver
  participant D as Dispatcher

  W->>X: Invoke executor
  X->>G: Evaluate gate
  G-->>X: Pause
  X->>P: Create pending approval
  X->>B: approval.requested
  X-->>W: Halt current run
  W-->>W: AwaitingApproval
  H->>P: POST decision
  P->>B: approval.decided
  P->>D: Mark instance dispatchable
  D->>W: Resume from checkpoint
  W->>X: Invoke approved executor
```

Decision outcomes are `Approve`, `Reject`, and `ApproveWithModification`. Modification is accepted only when `AllowModification` is enabled. Multiple approvers are supported through `RequireApprovers(...)`; the decision is accepted when quorum is reached.

Expiry actions are `DeadStop`, `Reject`, `AutoApprove`, and `Escalate`. Approval decisions enforce assignees, quorum, and optional segregation of duties.

A gate may also be declared with `.Locked()`, which prevents tenant configuration from weakening it. See [Tenant executor configuration](#tenant-executor-configuration).

## Tenant executor configuration

The gate declared in code is a default, not a fixed setting. Each tenant decides whether an executor runs autonomously or waits for approval, through the API and without a redeploy. An executor attached with `context.Node(executor)` and no gate block is autonomous for every tenant until someone changes it.

### Resolving the effective gate

The runner resolves each executor's gate for the instance's own tenant, highest precedence first:

| Precedence | Scope | Written by |
| --- | --- | --- |
| 1 | Per-instance override | `IGatePolicyStore.SetInstanceOverrideAsync` |
| 2 | Tenant policy | `PUT /workflows/{name}/versions/{version}/nodes` with a tenant |
| 3 | Host-wide policy | `IGatePolicyStore.SetAsync` with a null tenant |
| 4 | Workflow definition | The gate block in `BuildAsync` |
| 5 | Host default | `ExecutionMode.Autonomous` |

A policy-store failure falls back to the definition's gate, never to autonomous: a lookup error must not un-gate a protected executor. `GET` responses report which scope applied as `effectiveSource` (`tenant`, `host`, or `definition`).

### Locked gates

`.Locked()` marks a declared gate as the author's floor. Tenant configuration may still tighten it, but any of the following is refused with `409` and persists nothing:

- Downgrading `Mode` (`RequireApproval` or `Conditional` to `Autonomous`, or `RequireApproval` to `Conditional`).
- Lowering `RequiredApprovers` below the declared quorum.
- Enabling `AllowModification` where the declaration disabled it.
- Disabling `RequireSegregationOfDuties` where the declaration required it.
- Setting `OnExpiry` to `AutoApprove` where the declaration did not.

The same rules are re-applied when the gate is read at execution time, so a policy that reached the store before the gate was locked — or through a store client rather than the API — still cannot un-gate the executor. A locked `Conditional` gate also keeps its predicate, because a predicate is code and no stored policy can supply one.

### Scope and lifetime

Policies are keyed by tenant, workflow name, and workflow **version**, because executor ids and gates change between versions. A tenant's configuration does not carry forward when a new version is registered; instances of the new version run under its declared defaults until configured. `POST /instances/{id}/rerun` in restart mode creates the new instance at the current version, so a restart after a version bump uses that version's configuration.

Configuration writes are recorded in the audit store as `gate.policy.set` and `gate.policy.reset`, with the actor, tenant, workflow, version, and executor.

### Discovering nodes

`GET /workflows/{name}/versions/{version}/nodes` builds the definition once against an inspection context — attaching nothing to a runtime and running no executor — and caches the result per definition (two tenants' private definitions of one name and version are described separately). Each node reports its executor id, implementation type, input and output types, whether it is configurable, whether it is locked, and its declared, tenant, and effective gates. `RawNode(...)` bindings are listed with `configurable: false`; they run outside the executor middleware pipeline and cannot be approval-gated. An Agent Framework executor attached with `Node(Executor)` is listed with `configurable: true` under its own type name, and a `Gate<T>` node appears under its own id.

## Events, history, and SSE

The system carries two kinds of events that share a word and almost nothing else.

A **notification** describes what a run is doing. It is keyed by instance, ordered by a gapless sequence, and delivered to whoever happens to be watching. It never affects execution — lose one and a dashboard is briefly out of date. That is this section.

A **domain event** describes what happened in the business. It is keyed by topic, routed to whoever declared interest, and it *causes* execution — lose one and work that should have happened never does. That is [Event broker and event-driven workflows](#event-broker-and-event-driven-workflows).

The asymmetry in cost is why the two are built differently: notifications are best-effort fan-out over a durable log, while broker delivery is a durable state transition. A domain event may cause a notification; a notification may never cause work.

Every durable instance event has a monotonically increasing per-instance `Sequence`. The same sequence is used as the SSE event ID, which lets clients reconnect with `Last-Event-ID` and request replay from the same cursor.

Important event types include:

- `workflow.started`
- `superstep.started`, `superstep.completed`
- `executor.invoked`
- `executor.completed`
- `executor.failed`
- `approval.requested`
- `approval.decided`
- `approval.expired`
- `request.pending` (request id, port id, the request's data), `request.answered`
- `workflow.waiting` — the run parked with no process holding it: status, reason, the requests it waits for, the checkpoint it resumes from
- `llm.completed`
- `llm.delta` (transient — see below)
- `agent.update` (transient unless the workflow stores them), `agent.response` — from an Agent Framework agent in the graph
- `workflow.warning`
- `custom.<name>` (workflow-defined, or an engine event with no name of its own — see below)
- `event.triggered`, `event.delivered`, `event.wait_expired`
- `workflow.output`
- `workflow.terminated`
- `instance.cancelled`
- `instance.rerun_requested`
- `instance.suspended`
- `instance.resumed`
- `heartbeat`

Use event history for polling, audit views, and recovery. Use SSE for live progress. Approval events use the same event stream as workflow progress; consumers do not need a separate subscription to observe a gate trip.

### Emitting your own notifications

A node reports something the framework cannot describe on its behalf through `Runtime.Notify`, which is nullable in the same way `Runtime.Audit` is — an executor exercised outside a host gets null and costs nothing:

```csharp
if (Runtime.Notify is { } notify)
{
    await notify.NotifyAsync("documents.scanned", new { count = 3 }, cancellationToken);
}
// → event: custom.documents.scanned
```

The `custom.` prefix is applied by the runtime and cannot be opted out of, so a workflow can never shadow a framework event however it names its own, and a consumer can filter the whole class on the prefix without knowing any workflow's vocabulary. A name that is empty, contains whitespace, or has an empty segment throws at the call site — a malformed event type is indistinguishable from an event that was never sent.

Payloads pass through the same redaction as every other event.

### Controlling what a run emits

A workflow that emits `executor.invoked` and `executor.completed` for every node of a wide fan-out can be the dominant write volume in a deployment. A definition states its own policy by implementing `INotifyingWorkflow`; one that says nothing keeps today's behaviour and pays nothing for the feature.

```csharp
public sealed class BulkWorkflow : IWorkflowDefinition<Ctx, Result>, INotifyingWorkflow
{
    public NotificationPolicy Notifications { get; } = new()
    {
        Level = NotificationLevel.Lifecycle,        // supersteps, but no per-node chatter
        ByNode = new Dictionary<string, NotificationLevel>(StringComparer.Ordinal)
        {
            ["reconcile"] = NotificationLevel.Standard   // except this one, which stays loud
        },
        Emits = ["documents.scanned"]               // advertised by the catalog API
    };
}
```

| Level | Emits |
| --- | --- |
| `Minimal` | Start, output and terminal only |
| `Lifecycle` | Adds superstep boundaries |
| `Standard` | Adds `executor.*`, `llm.*` and `custom.*`. The default |

`ByNode` works in both directions: it can quiet one node in a `Standard` workflow or keep one node loud in a `Minimal` one.

### Turning SSE off for a workflow

`Level` controls *what* is emitted. `StreamEvents` controls whether it is also streamed live.

**The event log is not optional.** Every event a workflow emits is written to the durable log, and no
setting turns that off. The only delivery choice a workflow has is whether those same events are
*also* pushed to SSE subscribers as they happen:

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

Turning it off suits a run nobody watches as it happens — a nightly batch, or work whose events are
read afterwards for reconciliation. Observability is not reduced, only its timeliness: events are
still sequenced, still redacted, still carry the workflow name, and are read in full at
`GET /v2/workflows/{name}/instances/{id}/events`.

Two consequences worth knowing:

- **The SSE endpoint refuses.** `GET /instances/{id}/events` returns `409` with a problem detail
  pointing at the v2 route, rather than holding a stream open that will never produce anything. An
  empty stream is indistinguishable from a stalled run, and a client waiting on one has no way to
  tell.
- **Streamed tokens disappear entirely.** `llm.delta` is the one kind of event with no durable record
  by design — a rendered token has no replay value — so with streaming off it has nowhere left to go.
  That is the correct reading, a workflow that has opted out of streaming has opted out of streamed
  tokens too, but it does make `StreamDeltas = true` alongside `StreamEvents = false` a combination
  that produces no deltas anywhere.

`EventDeliveryMode` appears on `EventEnvelope` as the runtime's own record of where a given event
went. It is not a menu a workflow picks from — a workflow sets `StreamEvents`, and the runtime
derives the rest.

Two rules keep the policy safe. **Terminal events are never suppressible** — a subscriber's stream closes on `workflow.terminated`, and `approval.*`, `instance.*` and `event.*` are control-plane and broker facts rather than run chatter. And **filtering happens before the sequence number is taken**: a suppressed event that had consumed one would leave a hole in the gapless sequence, and `Last-Event-ID` catch-up would wait forever for an event that is never coming.

Declared `Emits` names are validated at startup and surfaced on `GET /workflows/{name}`, so a consumer discovers the vocabulary rather than reverse-engineering it.

### Transient events

`llm.delta` is fanned out to live subscribers and **never appended to the durable store**. A token already rendered has no replay value, and the complete text is in the executor's output either way.

A transient event takes no sequence number and is written to SSE without an `id:` field. That keeps the durable sequence gapless, and it leaves a reconnecting client's `Last-Event-ID` pinned to the last durable event — so a reconnect delivers the stored history plus whatever is streaming now, and never waits for a chunk that no longer exists. A token stream is not resumable, and the transport says so.

Streaming is opt-in per node via `LlmOptions.StreamDeltas`, which defaults to `false`.

`agent.update` is transient in the same way by default: one per streamed update from an Agent Framework agent, with the full answer stored once as `agent.response`. A workflow whose readers must be able to replay the fragments — a client that reconnects mid-answer, a host that replays a run's history — sets `NotificationPolicy.LogAgentUpdates = true`; each update is then a durable, sequenced event like any other.

### Events from framework executors

The run loop records or streams every event the engine raises; none is dropped. Raw executors, `AIAgent` bindings and wrapped executors all raise engine events. They become:

| Engine event | Recorded as | Delivery |
| --- | --- | --- |
| `SuperStepStartedEvent`, `SuperStepCompletedEvent` | `superstep.started`, `superstep.completed` | Stored |
| `AgentResponseUpdateEvent` | `agent.update` — `executorId`, `text`, `role`, `messageId`, and `contents`: each content with its `$type` (text, reasoning, function call, function result) | Stream only, no sequence number, like `llm.delta`; stored when the workflow sets `LogAgentUpdates` |
| `AgentResponseEvent` | `agent.response` — `executorId`, `text`, `usage` when reported. It is the run's result if the agent ends the graph | Stored |
| `WorkflowOutputEvent` | `workflow.output` | Stored |
| `WorkflowWarningEvent`, `SubworkflowWarningEvent` | `workflow.warning` — `message`, and `subworkflowId` for the latter | Stored |
| `SubworkflowErrorEvent` | `executor.failed` against the sub-workflow's node, then the workflow's failure classification | Stored |
| `WorkflowStartedEvent`, and the framework's internal halt signals | Nothing: Prism Workflow records its own `workflow.started`, and a halt is how a gate parks | — |
| `RequestInfoEvent` | `request.pending`, once per request; the run then parks (see [Answering request ports](#answering-request-ports)) | Stored |
| Any other event, including an executor's own `WorkflowEvent` or `ExecutorEvent` subclass | `custom.<type-name-in-kebab-case>` (`ShipmentBookedEvent` becomes `custom.shipment-booked`) with `executorId`, `eventType`, the serialised `data`, and `properties`: every public property of the event, named as its type names them, when it serialises | Stored |

The fallback uses the same `custom.` prefix as `Runtime.Notify`, so an executor's own events cannot shadow a framework event. They are also redacted like any payload, and they honour the workflow's notification policy. A test enumerates the public event types of the pinned Agent Framework version, so an upgrade that adds one fails until someone decides how to record it.

Agent updates used to match the output case, because `AgentResponseUpdateEvent` derives from `WorkflowOutputEvent`. Each fragment was stored as `workflow.output` and became the instance's result in turn. They are now matched first.

### LLM telemetry

An `LlmExecutor` emits one `llm.completed` per invocation — a model call is one fact, not a stream of them:

```
event: llm.completed
data: {"executorId":"classify","model":"anthropic/claude-sonnet-5","promptVersion":"v3",
       "inputTokens":1840,"outputTokens":212,"costUsd":0.0084,"cost":0.0084,"currency":"USD",
       "usageSource":"gateway","cachedInputTokens":0,"reasoningTokens":0,"priceVersion":"2026-12",
       "gatewayAttempts":1,"failedOver":null,
       "elapsedMs":1240,"finishReason":"Stop","attempt":1,"streamed":false}
```

Turn it off for a node with `LlmOptions.EmitCompletion = false`. The prompt and the response text are deliberately absent: they already travel the executor's input/output path where redaction applies, and repeating them here would put model output on a stream a UI reads.

The same numbers go to `ILogStore` as a per-instance usage entry. The token counts and the cost are Prism Gateway's (`usageSource: "gateway"`): the node asks `IModelGateway` for a client for each call, with the instance's tenant, the feature `workflow.node`, and the run, the instance (`ResourceId` and the extra tag `workflow.instance`), the node, the workflow and its version as tags, so the gateway's usage ledger holds the call under its instance. A model the gateway has no price for reports `cost: null`, never zero. `costUsd` is the gateway's cost when it prices in US dollars.

A document's `model` is a model reference `connection/model`, or the name of a gateway route when it has no slash. A refusal of the gateway fails the node with the gateway's code: a refusal it marks retryable is retried, any other dead-stops, and a spent quota (`quota.exceeded`) dead-stops, with the code in the terminal reason.

The node's own price table and the drift middleware are frozen (see [Configuration](#configuration)): the table is read only on the obsolete resolver path, and the drift middleware is off unless `Drift:Enabled` is set. Both are removed in 2.0.0.

## Event broker and event-driven workflows

The broker is the other channel: a workflow publishes a message to a topic, and another workflow either **starts** because of it or **wakes up** because of it. The publisher does not know who is listening, and the listener does not know who published.

**Delivery is a durable state transition, not a message.** A trigger match creates an instance row; a wait match writes the payload to a subscription row and marks the instance `Dispatchable`, which the ordinary dispatcher then claims exactly as it claims work released by an approval. Nothing is held in memory waiting to be acted on, so an event-driven pipeline survives a restart. The transport only makes that transition fast; it is never what makes it happen.

### Publishing

```csharp
ExecutorBinding publish = context.Node(new PublishDomainEventExecutor<OrderPlaced>(
    "publish-order-placed",
    context.Services!.GetRequiredService<IDomainEventBroker>(),
    topic: "orders.placed",
    correlationKey: o => o.OrderId));
```

The node passes its input through unchanged, so it drops into an existing edge without rewiring the graph around it. Messages carry the publishing instance's tenant and id for provenance.

### Subscribing

A workflow subscribes in one of two ways.

**Trigger** — a matching message starts a new instance, with the payload as its context:

```csharp
public sealed class ShipOrderWorkflow : IWorkflowDefinition<OrderPlaced, ShipmentResult>, IDomainEventTriggeredWorkflow
{
    public IReadOnlyList<DomainEventTrigger> Triggers =>
        [new DomainEventTrigger { TopicFilter = "orders.placed" }];
}
```

**Wait** — the instance parks mid-run until a matching message arrives, then resumes with the payload:

```csharp
ExecutorBinding wait = context.Node(new WaitForDomainEventExecutor<PaymentContext, PaymentSettled>(
    "await-settlement",
    context.Services!.GetRequiredService<IDomainEventSubscriptionStore>(),
    topicFilter: "payment.settled",
    correlationKey: c => c.OrderId,
    timeout: TimeSpan.FromDays(3),
    onExpiry: WaitExpiryAction.DeadStop));
```

A wait costs nothing while it waits. The executor registers a durable subscription and halts, and the instance checkpoints and releases its lease — the same park mechanism an approval gate uses. A workflow can wait days on a settlement without holding an execution slot.

### Topics

Topics are dot-delimited. Subscriber filters may use `*` for exactly one segment and `#` for the trailing remainder; published topics may not use either.

| Filter | Matches | Does not match |
| --- | --- | --- |
| `orders.placed` | `orders.placed` | `orders.shipped` |
| `orders.*` | `orders.placed` | `orders`, `orders.eu.placed` |
| `orders.#` | `orders`, `orders.eu.west.placed` | `payments.placed` |

Wildcards must be whole segments — `order*` is rejected rather than quietly treated as a literal, because a filter that matches nothing looks identical to an upstream that published nothing. Matching is ordinal and case-sensitive.

### Local by default, global by declaration

Scope travels on the message, not on the call site and not on whichever transport happens to be registered.

| Scope | Reach |
| --- | --- |
| `Local` *(default)* | Stays inside the publishing service; a private implementation detail of it |
| `Distributed` | Crosses the service boundary, for pub/sub between separately deployed services |

The same publishing code is therefore correct in a single service and in a fleet, and registering a distributed transport widens what a publisher *may* do without changing what any existing publisher does.

| Transport | Reach | Competing consumers | Replay | Dead letter |
| --- | --- | --- | --- | --- |
| `InProcessDomainEventBroker` *(default)* | This service | Yes | No | No |
| `RabbitMqMessagingAdapter` *(`AddRabbitMqMessaging`)* | Every service | Yes | No | Yes |

Each distributed broker is the in-process broker *plus a wire*, not a second implementation. Local messages never leave the process. Distributed ones go onto the transport and come back to every service through its own consumer, including the publisher's own — publishing does not also deliver locally, because that would deliver twice. Consumer groups carry the distinction between routing work and observing it: a named `ConsumerGroup` means exactly one member of the fleet handles each message, an unnamed one gets a private group and sees its own copy.

The two differ in where filtering happens and in what they can honestly claim:

- **Redis** publishes to one stream and filters client-side, so a subscriber is woken for traffic it then discards. It can replay, because a stream retains.
- **RabbitMQ** publishes to a topic exchange and filters server-side by routing key, so a subscriber is only woken for what it asked for. It cannot replay — a queue holds what arrives after it is bound — and `SupportsReplay` says so rather than quietly behaving as `Now`. Dead-lettering is native.

The topic vocabularies happen to agree: AMQP's `*` is one word and `#` is the remainder, which is exactly what `TopicPattern` means, so filters pass through unchanged.

Register one or the other, not both — the second registration replaces the first.

Publishing `Distributed` against an in-process broker fails invisibly — the message still reaches every local subscriber and simply never leaves the host. So a broker publishes a `DomainEventBrokerCapabilities` record and an impossible combination is rejected at composition time: a mismatched executor throws in its constructor, and `POST /events` returns `400` rather than `202`.

### Operating it

Broker activity is reported onto the instance's own event stream as `event.triggered`, `event.delivered` and `event.wait_expired`, so an operator watching a run sees the domain activity that moved it inline with everything else. The instance detail page shows a **Waiting on** panel naming the topic, the blocked node, the correlation key and the expiry — `AwaitingInput` with no stated cause is the worst version of this feature.

`GET /subscriptions` lists what is listening and what is waiting.

## HTTP API

The API is implemented in `src/Prism.Workflows/Api/Endpoints.cs`. Error responses use ASP.NET Core problem details and validation problem details where applicable.

### Health

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/health/live` | Process liveness |
| `GET` | `/health/ready` | Host readiness |

### Workflow catalog and start

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/workflows` | List registered workflow names and versions |
| `GET` | `/workflows/{name}` | List versions for one workflow |
| `POST` | `/workflows/{name}/instances` | Create a workflow instance |

A start request body contains a workflow-specific context object. Optional request controls include:

- `version` query parameter for an exact workflow version.
- `Idempotency-Key` header to replay a prior start without creating a second instance.
- `Prefer: wait=<seconds>` header to wait for a terminal result, capped by the host.
- Tenant and correlation values supplied through the host's request metadata conventions.

A successful asynchronous start returns `202 Accepted` and a location such as `/instances/{id}`. Unknown workflows return `404`; invalid context returns `400` with field errors.

### Executor nodes and tenant policy

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/workflows/{name}/versions/{version}/nodes` | List executor nodes with declared, tenant, and effective gates |
| `PUT` | `/workflows/{name}/versions/{version}/nodes` | Configure several nodes in one all-or-nothing write |
| `PUT` | `/workflows/{name}/versions/{version}/nodes/{executorId}` | Configure one node |
| `DELETE` | `/workflows/{name}/versions/{version}/nodes/{executorId}` | Drop the tenant's override for one node |

The tenant is taken from the `X-Tenant-Id` header or the `tenant_id` claim. `version` accepts a concrete version or `latest`.

A policy body requires `mode` (`autonomous` or `requireApproval`; `conditional` is code-only) and optionally `reason`, `assignees`, `requiredApprovers`, `expirySeconds`, `onExpiry`, `escalationAssignees`, `allowModification`, and `requireSegregationOfDuties`. Omitted fields inherit the declared gate.

```bash
curl -X PUT http://localhost:5000/workflows/order/versions/1.0.0/nodes/submit-payment \
  -H 'X-Tenant-Id: acme' -H 'Content-Type: application/json' \
  -d '{"mode":"requireApproval","assignees":["group:finance"],"requiredApprovers":2}'
```

Unknown workflow, version, or executor returns `404`. A raw node or an unsupported mode returns `400`. A policy that would weaken a locked gate returns `409`. See [Tenant executor configuration](#tenant-executor-configuration) for precedence and locking rules.

### Instances and diagnostics

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/instances/{id}` | Retrieve instance state |
| `GET` | `/instances` | Query instances by status, workflow, correlation ID, limit, and offset |
| `GET` | `/instances/{id}/graph` | Retrieve the workflow graph representation |
| `GET` | `/instances/{id}/logs` | Query instance logs |
| `GET` | `/instances/{id}/checkpoints` | Inspect checkpoint metadata |
| `GET` | `/instances/{id}/requests` | List the requests the run raised through request ports, with their state and answers |
| `GET` | `/instances/{id}/events/history` | Read persisted event history |
| `GET` | `/instances/{id}/events` | Subscribe to live SSE events |
| `GET` | `/v2/workflows/{name}/instances/{id}/events` | The event log, scoped and attributed by workflow |
| `GET` | `/workflows/{name}/instances/{id}/state` | Lifecycle status plus the workflow's own audit record |

`/v2/workflows/{name}/instances/{id}/events` is the read path for a workflow configured
[log-only](#turning-sse-off-for-a-workflow), and equally valid for a streaming one — the same rows
either way. Like the instance-state route it is scoped by workflow name, so a caller states which
workflow they believe they are reading and a mismatch returns `404` rather than being silently
accepted. `from`, `to`, `limit` and `types` all apply.

The response carries the instance and workflow context once, and each row repeats `instanceId` and
`workflowName` so events collected across several instances keep their attribution:

```json
{
  "instanceId": "01J...", "workflowName": "nightly-reconcile",
  "workflowVersion": "1.0.0", "tenantId": "acme",
  "total": 12, "nextCursor": null,
  "items": [
    { "instanceId": "01J...", "workflowName": "nightly-reconcile", "sequence": 7,
      "eventType": "custom.batch.processed", "executorId": "reconcile", "superstep": 2,
      "payloadJson": { "rows": 500 }, "occurredAt": "2026-08-17T09:00:00Z" }
  ]
}
```

Payloads are re-emitted as JSON values rather than escaped strings, so a caller reads them directly
instead of parsing twice.

`GET /instances/{id}/events` returns `409` for a log-only workflow, with a problem detail pointing at
the v2 route. Holding a stream open that will never produce anything is worse than refusing: a client
cannot tell it apart from a stalled run.

`/workflows/{name}/instances/{id}/state` is the one instance route scoped by workflow name, because
what it returns is shaped by that workflow's declaration. A mismatched name is a wrong URL rather
than a different resource, so it returns `404` rather than the instance. `audit` is `null` when the
workflow declares no record. `?section=` narrows the response to named sections:

```bash
curl 'http://localhost:5000/workflows/example-workflow/instances/{id}/state?section=plan,output'
```

```json
{
  "instance": { "instanceId": "…", "status": "Completed", "workflowVersion": "1.0.0" },
  "audit": {
    "rootKind": "example-workflow",
    "rootKey": "RUN-4471",
    "status": "Completed",
    "attributes": { "requestId": "…" },
    "sections": [
      {
        "kind": "output",
        "description": "The resulting decision or artifact.",
        "multiple": true,
        "entries": [
          { "key": "OUT-001", "sequence": 12, "recordedUtc": "…", "payload": { "decision": "Approved" } }
        ]
      }
    ]
  }
}
```

Payloads are re-emitted as JSON rather than as escaped strings, and sections the workflow has not yet
recorded into come back with an empty `entries` array rather than being omitted.

### Instance controls

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/instances/{id}/cancel` | Request cancellation |
| `POST` | `/instances/{id}/retry` | Force a retry of a retryable/failed instance |
| `POST` | `/instances/{id}/rerun` | Create a new run based on an existing instance |
| `POST` | `/instances/{id}/suspend` | Park an instance |
| `POST` | `/instances/{id}/resume` | Wake a suspended or waiting instance |
| `POST` | `/instances/{id}/requests/{requestId}/response` | Answer a request the run raised through a request port; `409` if it was already answered |

Control operations are instance-state dependent. The API returns conflict responses when an operation cannot be applied to the current state.

### Approvals

| Method | Path | Purpose |
| --- | --- | --- |
| `GET` | `/approvals` | Query approvals |
| `GET` | `/approvals/{approvalId}` | Retrieve one approval |
| `GET` | `/instances/{id}/approvals` | List approvals for an instance |
| `POST` | `/approvals/{approvalId}/decision` | Submit an approval decision |

### Domain events

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/events` | Publish a domain message to a topic |
| `GET` | `/subscriptions` | List triggers and waits |

`POST /events` takes `{ "topic", "payload", "correlationKey", "scope" }`. `scope` defaults to `Local`; `Distributed` is refused with `400` when no distributed broker is registered, because accepting it would mean the other service silently never hears about it. An `Idempotency-Key` header becomes the message id, so a retried publish is the same message rather than a second one.

```bash
curl -X POST http://localhost:5000/events \
  -H 'Content-Type: application/json' -H 'X-Tenant-Id: acme' \
  -d '{"topic":"payment.settled","payload":{"orderId":"ORD-1","amount":250.50},"correlationKey":"ORD-1"}'
```

`GET /subscriptions` filters on `instanceId`, `topic`, `kind` (`Trigger` or `Wait`), `pendingOnly` and `limit`. Delivered payloads are deliberately absent from the response: they are domain data already redacted on the way to the event stream, and repeating them here would undo that.

## Configuration

Configuration is bound from the `WorkflowHost` section. Defaults are defined in `WorkflowHostOptions`.

```json
{
  "WorkflowHost": {
    "ReplicaId": "api-1",
    "MaxConcurrentInstances": 100,
    "ClaimBatchSize": 10,
    "PerWorkflowConcurrency": {
      "payments": 10
    },
    "Lease": {
      "DurationSeconds": 60,
      "RenewalSeconds": 20
    },
    "Drain": {
      "GraceSeconds": 45
    },
    "Checkpoint": {
      "Cadence": "SuperStep",
      "InlineThresholdBytes": 262144
    },
    "Retry": {
      "MaxAttempts": 5,
      "BackoffBaseSeconds": 2,
      "BackoffCapSeconds": 300,
      "Jitter": "Full",
      "MaxLifetimeHours": 24
    },
    "Approvals": {
      "DefaultExpiryHours": 24,
      "SweepIntervalSeconds": 30,
      "PolicyCacheSeconds": 30
    },
    "Events": {
      "BatchSize": 200,
      "ChannelCapacity": 10000,
      "RetentionDays": 90
    },
    "Sse": {
      "HeartbeatSeconds": 15,
      "MaxSubscribersPerInstance": 50
    },
    "Retention": {
      "InstanceDays": 90,
      "CheckpointDays": 7,
      "AuditDays": 365
    },
    "Logging": {
      "BodySampleRate": 0.1,
      "MaxBodyBytes": 32768,
      "BodyFieldAllowList": []
    },
    "Drift": {
      "Enabled": false,
      "BaselineWindowDays": 7,
      "MinSamples": 200,
      "EmbeddingSampleRate": 0.05,
      "SustainedWindowMinutes": 15,
      "SigmaThreshold": 3.0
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

`Registry:ResolvedCapacity` bounds how many definitions from an `IWorkflowDefinitionSource` one replica holds; see [Embedding Prism Workflow](#embedding-prism-workflow).

### Host-supplied sections

`Prism:Workflow` is the framework's own section (`WorkflowHost` is still read for one major version).
`Prism.Workflows.Service` reads further sections that select the concrete infrastructure it substitutes
for the in-memory defaults, and Prism Gateway's own section for the model node:

```json
{
  "Prism": {
    "PostgreSql": { "ConnectionString": "", "MigrateOnStart": false },
    "SqlServer": { "ConnectionString": "", "EnsureDatabaseCreated": false },
    "Redis": { "ConnectionString": "", "MaxStreamLength": 10000, "MaxBrokerStreamLength": 100000 },
    "RabbitMq": { "ConnectionString": "" },
    "Gateway": { }
  }
}
```

`Prism:Redis:MaxBrokerStreamLength` is larger than `MaxStreamLength` because one broker stream
carries every topic for the whole deployment, while the event streams are per instance.

`Prism:RabbitMq:ConnectionString` is an AMQP URI. Setting it selects RabbitMQ as the event broker in
place of Redis Streams; the Redis event bus, which is a separate concern, is unaffected. Setting both
Redis and RabbitMQ therefore gives you Redis for SSE fan-out and RabbitMQ for domain messages, which
is a legitimate deployment rather than a misconfiguration.

`Prism:Gateway` is Prism Gateway's section: its connections, models, routes, prices and quotas, read by the
gateway itself (see Prism Gateway's documentation). When it is configured the reference host registers the
gateway with its OpenAI, Anthropic, OpenAI-compatible and Ollama providers, and the model node takes its
client from it. With no gateway, no `IChatClientResolver` and no `IChatClient` registered, a workflow
document with a model node stops the start with the fix in the message.

`Prism:Workflow:Llm:Pricing` (formerly `Prism:Llm:Pricing`) is obsolete: Prism Gateway prices model calls.
It receives no new entry, is read only on the obsolete resolver path, logs a warning at start-up, and is
removed in 2.0.0.

Audit records live in the configured database with everything else: `Prism:PostgreSql:ConnectionString`
(with `Prism:PostgreSql:MigrateOnStart` for a host that applies its own migrations) or
`Prism:SqlServer:ConnectionString`. With neither, the reference host keeps them in memory. It no longer
writes a SQLite file.

### Important production settings

- Set a stable `ReplicaId` when running multiple hosts.
- Match lease duration and renewal intervals to expected executor latency.
- Keep checkpoints shorter-lived than terminal instance records unless audit requirements say otherwise.
- Set an explicit egress allowlist for outbound API executors.
- Keep `Egress.Enforce` enabled outside local development.
- Add only safe fields to `Logging.BodyFieldAllowList`.
- Preserve the default header deny list for authorization and cookie material.
- Size event channel capacity and SSE subscriber limits for expected fan-out.

## Security and data handling

### Egress protection

`EgressGuard` rejects non-HTTP(S) schemes, relative URLs, internal address literals, and hosts outside the configured allowlist. It also blocks loopback, private, link-local, metadata, and other internal address ranges. Wildcard allowlist entries such as `*.example.com` match subdomains but not the bare domain.

Keep the guard enabled for API and LLM executors. Disabling enforcement is intended only for controlled local development.

### Redaction and logging

The built-in request/response logging middleware samples bodies and applies an allowlist. Sensitive headers such as `Authorization`, `Cookie`, `Set-Cookie`, `x-api-key`, and `Proxy-Authorization` are denied by default. Treat context, result, approval input, and logs as sensitive data in a real deployment.

### Tenancy and authorization

Instances, approvals, and gate policies carry a tenant identifier. The API and store implementations must enforce tenant isolation at the request boundary and persistence boundary. The in-memory reference stores model the contract but are not a replacement for a production identity and authorization system.

Because gate policies decide whether an executor runs without a human decision, the node configuration endpoints are privileged: authorize them for tenant administrators rather than for anyone who can start an instance. The host derives the tenant from `X-Tenant-Id` when no `tenant_id` claim is present, which is a development convenience — in production, bind the tenant to the authenticated principal so a caller cannot configure another tenant's workflows by setting a header.

### Secrets

Do not put API keys or connection strings in workflow context payloads, Docker layers, or repository files. Use the deployment platform's secret/configuration mechanism and inject services into executors through `WorkflowBuildContext.Services` when needed.

## Operations

### Readiness and liveness

Use `/health/live` for process liveness and `/health/ready` for routing traffic only when the host is ready to accept work. Configure the container or orchestrator to probe port 8080.

### Deployment shape

```mermaid
flowchart LR
  LB[Load balancer] --> Api1[API replica 1]
  LB --> Api2[API replica 2]
  Api1 --> Shared[(Shared durable stores)]
  Api2 --> Shared
  Api1 --> Bus[Event bus]
  Api2 --> Bus
  Bus --> Clients[SSE clients]
  Api1 -. default development .-> Memory1[(In-memory stores)]
  Api2 -. process-local only .-> Memory2[(In-memory stores)]
```

The shared-store branch is the production target. The in-memory branch is useful for local development but cannot coordinate independent processes.

### Graceful drain

The dispatch layer has a drain service, registered with the dispatcher. During shutdown it stops new lease claims, waits for active instances up to the configured grace period, and then completes shutdown. A process that runs no dispatcher (`AddBackgroundServices(s => s.Dispatcher = false)`) has nothing to drain. Configure `Drain.GraceSeconds` to cover normal in-flight work without making deployments unnecessarily slow.

### Observability

Built-in middleware provides:

- OpenTelemetry workflow and executor instrumentation.
- Request/response logging with body sampling and redaction.
- LLM drift monitoring through a baseline store and alert sink: frozen, off unless `Drift:Enabled` is set, and removed in 2.0.0. Model usage and cost are Prism Gateway's.

Use instance events for business progress and state transitions; use logs and traces for diagnostic detail. The event sequence is the durable consumer cursor, not a replacement for metrics.

### Retention

The options distinguish instance, checkpoint, event, and audit retention. With in-memory stores, retention is process-local. Durable implementations should enforce the same policy with scheduled cleanup jobs and should preserve enough event history for operational replay and audit requirements.

## NuGet package

The framework library ships as `PrismAI.Workflow` on nuget.org, and the store-contract kit as `PrismAI.Workflow.Testing` beside it. The package ids carry the organisation prefix because nuget.org reserves the `Prism.` prefix for the Prism Library's owners. The assemblies and namespaces are `Prism.Workflows` and `Prism.Workflows.Testing`. Neither needs a feed or a credential to restore. The deployable host (`Prism.Workflows.Service`) and the infrastructure adapters are deliberately not packaged. The host is a reference implementation of how to wire concrete infrastructure and host the control-plane UI.

```bash
dotnet add package PrismAI.Workflow
dotnet add package PrismAI.Workflow.Testing   # in a storage provider's test project
```

Packaging is declared in each project file. The root `Directory.Build.props` sets `IsPackable=false`, so a solution-level `dotnet pack` emits only the two packages that opt back in. Each package embeds its own README and the Apache-2.0 licence, ships XML documentation, and produces a `.snupkg` symbol package alongside.

`.github/workflows/ci.yml` packs both packages on every push and pull request as a `<gitversion>-ci.<run>` workflow artifact. That proves every build still packs and gives integration work something to restore locally. It never publishes: nuget.org versions are permanent, and a package per commit would bury the real releases.

`.github/workflows/publish-package.yml` publishes on a `v*` tag or by manual dispatch. It resolves the version from the workflow input, then the tag, then the `<Version>` in the project file. It runs the full suite with Docker required, then pushes both packages and their symbols to nuget.org. It authenticates through nuget.org trusted publishing: the job exchanges its GitHub OIDC token for an API key valid for one hour, so no long-lived key is stored. Two things must exist before the first tag:

- a trusted publishing policy on nuget.org for owner `oss-brewers`, repository `Prism-Workflow`, workflow file `publish-package.yml`;
- the repository secret `NUGET_USER`, holding the nuget.org profile name (not the email address) of the account that owns the policy.

A prerelease for integration work is a prerelease tag (`v1.1.0-beta.1`). The push uses `--skip-duplicate`, so re-running a tag is harmless.

The repository's own `nuget.config` clears every other source and lists nuget.org only, so a clean clone restores with no credential.

To verify a package locally before publishing:

```bash
dotnet pack src/Prism.Workflows -c Release -o artifacts
dotnet pack src/Prism.Workflows.Testing -c Release -o artifacts
```

## Containers and GHCR

The root `Dockerfile` is a multi-stage build:

1. Restore and publish `src/Prism.Workflows.Service/Prism.Workflows.Service.csproj` with the .NET 11 SDK image.
2. Copy the publish output into the .NET 11 ASP.NET runtime image.
3. Listen on port 8080 and run `Prism.Workflows.Service.dll`.

Build and run locally:

```bash
docker build -t prism-workflow:local .
docker run --rm -p 8080:8080 prism-workflow:local
curl http://localhost:8080/health/live
```

The workflow `.github/workflows/container.yml` publishes to:

```text
ghcr.io/oss-brewers/prism-workflow
```

It authenticates with the workflow `GITHUB_TOKEN` and requires `packages: write`. It runs on pushes to `master`, `v*` tags, and manual dispatch. Tags include `latest` on `master`, the Git tag on version-tag pushes, and an immutable `sha-...` tag.

```mermaid
flowchart LR
  Push[Push to master or v* tag] --> Actions[GitHub Actions]
  Manual[Manual dispatch] --> Actions
  Actions --> Buildx[Docker Buildx]
  Buildx --> Login[GHCR login with GITHUB_TOKEN]
  Login --> Image[ghcr.io/oss-brewers/prism-workflow]
  Image --> Latest[latest on master]
  Image --> Version[version tag]
  Image --> Sha[sha-* immutable tag]
```

To pull the latest main image:

```bash
docker pull ghcr.io/oss-brewers/prism-workflow:latest
docker run --rm -p 8080:8080 ghcr.io/oss-brewers/prism-workflow:latest
```

The package visibility and first-publish behavior are governed by GitHub repository/package settings. A repository administrator may need to make the package public or grant access to consumers after the first publish.

## Testing

The solution includes several test layers:

| Suite | Purpose |
| --- | --- |
| Unit tests | Contracts, policies, runner behavior, the registry and its sources, engine-event translation, the framework executor adapter, middleware, executors, the audit recorder, control logic, and every store contract against the in-memory stores |
| DSL tests | Parsing, schema and semantic validation, PrEx, and interpretation |
| Integration tests | Real ASP.NET Core host, HTTP routes, event streams, approvals, instance controls, the instance state route, workflows resolved from a source on a library-only host, the package's dependency list, architecture boundaries, and the example workflow end to end |
| Broker tests | The distributed brokers against real Redis and RabbitMQ, via Testcontainers |
| Store tests | Every store contract against the SQL Server stores on a real SQL Server, via Testcontainers |
| Chaos tests | Failure and lifecycle scenarios |
| Load tests | Throughput-oriented test project |

Every suite except the broker and store tests runs with no external dependency, which is what keeps
a clone testable on a fresh machine. `Prism.Workflows.BrokerTests` and `Prism.Workflows.StoreTests` are the
deliberate exceptions. A transport or storage claim that has never touched the real thing is not a
verified claim. No in-memory double can tell you whether a Redis consumer group, an AMQP topic exchange
or a SQL Server claim under contention behaves the way the abstraction says it does.

Testcontainers starts and disposes the containers itself, so there is nothing to run beforehand. When
no container runtime is present the tests report as **skipped** rather than failed — a machine or CI
leg without Docker still gets a green suite instead of a red one it cannot fix. Watch for that in the
output: a run reporting skips has verified nothing about the transports or the SQL Server stores.
Set `PRISM_REQUIRE_DOCKER=true` to turn those skips into failures; CI and the release workflow do.

Common commands:

```bash
# All tests
dotnet test Prism.Workflows.slnx

# Release test run with coverage
dotnet test --configuration Release --no-build --collect:"XPlat Code Coverage"

# One project
dotnet test tests/Prism.Workflows.UnitTests/Prism.Workflows.UnitTests.csproj

# The distributed brokers against real Redis and RabbitMQ (needs Docker)
dotnet test tests/Prism.Workflows.BrokerTests/Prism.Workflows.BrokerTests.csproj

# The store contracts against a real SQL Server (needs Docker)
dotnet test tests/Prism.Workflows.StoreTests/Prism.Workflows.StoreTests.csproj

# Everything, failing rather than skipping when Docker is missing
PRISM_REQUIRE_DOCKER=true dotnet test Prism.Workflows.slnx

# One test by name
dotnet test tests/Prism.Workflows.UnitTests/Prism.Workflows.UnitTests.csproj \
  --filter "FullyQualifiedName~WorkflowRunnerTests"
```

Build before using `--no-build`:

```bash
dotnet build --configuration Release
dotnet test --configuration Release --no-build
```

## Extension points

### Workflow definition sources

Implement `IWorkflowDefinitionSource` and register it with `AddWorkflowSource` when workflows live in your own storage rather than in the composition root. The registry asks the source for any workflow it was not composed with, holds what it returns per owner, name and version, and enforces tenant privacy. The four promises a source must keep are in [Embedding Prism Workflow](#workflows-the-host-was-not-composed-with).

### Custom persistence

Implement the store interfaces used by `AddWorkflowHost`, including instance, event, log, approval, request-port request, gate policy, audit, audit record, blob, and checkpoint contracts. `Prism.Workflows.Stores.SqlServer` is a complete worked example. Then prove the implementation against `PrismAI.Workflow.Testing`, which states each of the invariants below, and more, as runnable cases (see [Proving a store](#proving-a-store)). In summary:

- Instance updates use optimistic concurrency.
- Terminal state is not overwritten by a losing writer.
- Lease ownership is exclusive and renewable.
- Event sequence values are unique and ordered per instance.
- Checkpoint indexes are returned in the order expected by `CheckpointManager`.
- Approval decisions are single-winner and quorum-aware.
- A request-port request is recorded once, and answered once.
- Audit record entries are unique per `(instance, section kind, key)`, so a re-record replaces.

### Custom audit record storage

Implement `IAuditRecordStore` when records must outlive the process or be queried outside the host.
Keep the payload opaque — the value of the contract is that a new workflow with a different record
shape needs no schema change. The PostgreSQL and SQL Server packages are worked examples; run
`AuditRecordStoreContract` and the erasure contract of `PrismAI.Workflow.Testing` against your own.

### Custom executors

Derive from `HostExecutor<TIn, TOut>` and implement `ExecuteCoreAsync`. Keep side effects idempotent and expose useful metadata through the executor descriptor. Do not bypass `HandleAsync`.

An executor written against Agent Framework directly does not have to be rewritten. `context.Node(executor, gate)` wraps it, so it gets the same gate, middleware and events. For an `AIAgent` binding, a request port or a sub-workflow, bind it with `RawNode` and put `context.Gate<T>(id, gate)` in front. See [Framework executors as nodes](#framework-executors-as-nodes).

### Custom middleware

Implement `IWorkflowMiddleware` for run-wide behavior or `IExecutorMiddleware` for node-level behavior. Use `AppliesTo` to limit scope and avoid putting transport-specific behavior into workflow definitions.

### Custom approval policies

Provide an `IGatePolicyStore` implementation when approval requirements depend on tenant, workflow, executor, amount, role, or environment. Keep policy evaluation deterministic and observable.

`FindAsync` resolves one executor's gate for a tenant and must itself apply the scope precedence — per-instance override, then the tenant's policy, then the host-wide policy stored under a null tenant — returning `null` when no policy exists so the definition's gate stands. `ListAsync` returns exactly one scope's entries without merging, which is what lets the API show a tenant's own overrides separately from the host default. The locked-gate floor is enforced by the runtime on top of whatever the store returns, so a custom implementation cannot accidentally weaken a protected executor.

### Custom event sinks and buses

The runner publishes through `INotificationSink`. A sink may persist the event, relay it to an event bus, or do both. Preserve the per-instance sequence when forwarding to SSE or external consumers.

An envelope marked `Transient` must be relayed but **not** persisted, and carries no sequence number. A sink that stores it anyway reintroduces the write amplification transience exists to avoid; one that assigns it a sequence puts a hole in the durable sequence and breaks `Last-Event-ID` catch-up.

### Custom event brokers

Implement `IMessagingAdapter` to carry messaging over a transport of your choosing — AWS, Azure Service Bus, Kafka, NATS. The adapter supplies every messaging capability (`IDomainEventBroker` and `IControlChannel`), so registering it substitutes them together and the framework needs no change to accommodate a new transport. `RabbitMqMessagingAdapter` is the worked example; `Prism.Workflows.Messaging.AWS` would follow exactly the same shape.

Three obligations:

- **Honour `DeliveryScope`.** A `Local` message must never leave the process. A broker that widens local traffic onto the wire leaks what a service declared private.
- **Report `DomainEventBrokerCapabilities` truthfully.** It is what lets composition reject an impossible subscription at startup instead of delivering locally and looking like it worked. Overstating a capability turns a startup error into a silent production gap.
- **Distinguish consumer groups.** A named `ConsumerGroup` means exactly one member of the fleet handles each message; an unnamed one means every subscriber gets its own copy. Collapsing the two turns work routing into duplicated work, or an observer into a thief.

Delivery may be at-least-once. Exactly-once resumption is the subscription store's job, not the transport's: `IDomainEventSubscriptionStore.TryDeliverAsync` is a compare-and-set, so a redelivered message costs a lookup rather than resuming an instance twice.

### Custom subscription storage

Implement `IDomainEventSubscriptionStore` so triggers and waits outlive the process. `TryDeliverAsync` must be a conditional update — a relational implementation writes `UPDATE ... WHERE DeliveredMessageId IS NULL` and reports whether it won. `ClaimExpiredAsync` must mark what it returns under the same lock or transaction that selected it, or two sweepers will expire the same instance twice. Reuse `DomainSubscriptionMatch.Matches` as the final predicate after any database-side pre-filtering, so a custom store cannot disagree with the in-memory one about what a subscription means.

## Design constraints

### At-least-once execution

A checkpoint cannot atomically cover every external side effect. An executor may run again after a crash. Use idempotency keys, transactionally recorded effects, or an application-level deduplication table for side-effecting work.

### Executor middleware boundary

The Agent Framework does not expose a generic interception seam for arbitrary executors. Prism Workflow therefore owns the middleware and gate seam: `HostExecutor<TIn, TOut>` for executors written for Prism Workflow, and an adapter for Agent Framework executor instances attached with `Node(Executor)`. The adapter forwards the executor's lifecycle hooks by reflection over five `protected internal` methods, guarded by a test that fails if a framework upgrade renames one. Bindings that are factories rather than instances (`AIAgent`, request ports, sub-workflows) cannot be wrapped. They run without executor middleware and are gated from in front with `Gate<T>`.

### Pinned workflow versions

Version selection occurs at start. Resumption uses the exact recorded version so a deployed definition cannot silently change the meaning of an in-flight instance.

### Event sequencing

Approval events and progress events share the instance event sequence. This is necessary for one coherent SSE replay cursor and avoids a client observing a progress event without the approval event that caused the instance to park.

`executor.invoked` is recorded from the engine's own event, in stream order, so it always follows the previous node's `executor.completed`; the graph endpoint infers traversed edges from that order. A delivery that parks on a gate announces its invocation itself when the run loop has not reached it yet, so the invocation still precedes the approval it raises. Each invocation is recorded exactly once, whichever side gets there first.

### In-memory defaults

The in-memory stores make local development and deterministic tests straightforward. They intentionally do not claim the durability, failover, or cross-replica guarantees of the target production architecture.

## Troubleshooting

### Docker publish fails with a C# preview feature error

Use the repository's .NET 11 SDK image and build from the root. The API project and its project references must be copied into the Docker build context. Preview-only syntax should not be introduced into code compiled by the .NET 11 image.

### `dotnet test --no-build` cannot find a DLL

Build the requested configuration first. Debug binaries do not satisfy a Release `--no-build` run:

```bash
dotnet build --configuration Release
dotnet test --configuration Release --no-build
```

### A workflow is not listed

Confirm the definition is registered with `.AddWorkflow<T>()` or `.AddWorkflow(definition)`, that the host calls `AddWorkflowHost(...)`, and that the application is running the expected build. A workflow that comes from an `IWorkflowDefinitionSource` is never listed by `GET /workflows`, by design; it still starts and runs by name.

### A start request returns validation errors

The context JSON must be present, non-null, and deserializable to the workflow's declared context type. Check property names, required members, and the selected workflow version.

### An instance remains pending

Check that `AddBackgroundServices()` is registered and that the dispatcher is running. In a multi-replica deployment, inspect lease ownership and the shared instance store. With in-memory stores, a second process cannot see the first process's instances.

### An approval does not resume the instance

Inspect the approval state, decision authorization, quorum, expiry, and instance status. A successful decision wakes the instance by moving it to a claimable state; the dispatcher must be running to execute the resumed run.

### A published event starts or resumes nothing

Check `GET /subscriptions` first — an empty result means nothing was ever listening, which is a different problem from a delivery failure.

The usual cause is that the filter and the topic do not match: matching is ordinal and case-sensitive, `*` covers exactly one segment, and `#` only matches as the final segment. `orders.*` does not match `orders.eu.placed`. A wildcard glued to literal text (`order*`) is rejected at registration rather than treated as a prefix, so check startup logs for a rejected trigger.

Tenant and correlation narrow further: a subscription that names a tenant sees only that tenant, and one that names a correlation key sees only messages carrying the identical value. A message published with no tenant does not match a subscription scoped to one.

`DomainEventDispatcher` counts messages that matched nothing and logs them at debug. If the count is rising, the message is arriving and the filters are wrong; if it is not, the message is not arriving.

Finally, a `Distributed` message needs a distributed broker. Against the in-process default the publish is refused outright, so check for a `NotSupportedException` at the publisher or a `400` from `POST /events` rather than looking for a lost message.

### An instance is stuck in `AwaitingInput`

If the workflow uses `WaitForDomainEventExecutor`, this is the normal parked state, not a fault. The instance detail page shows a **Waiting on** panel naming the topic, the blocked node and the correlation key; `GET /subscriptions?instanceId={id}&pendingOnly=true` is the same information over the API.

A wait with no `timeout` waits forever by design. Set one, with `WaitExpiryAction.DeadStop` to fail the instance or `Resume` to let the workflow take its own timeout branch, and make sure `DomainEventWaitSweeper` is running — it comes with `AddBackgroundServices()`.

### `llm.delta` events are missing from event history

They are not stored, by design. Streamed tokens are stream-only: live fan-out, no sequence number, no durable row. Subscribe to `GET /instances/{id}/events` to see them; `GET /instances/{id}/events/history` will never return them.

If none arrive on the live stream either, check whether the workflow sets `StreamEvents = false`. Deltas are the one kind of event with no durable record by design, so with streaming off they have nowhere left to go — intended, not a bug, but it does make `StreamDeltas = true` alongside `StreamEvents = false` a combination that produces no tokens anywhere.

### The SSE endpoint returns 409

The workflow sets `StreamEvents = false`, so it never streams. Its events are all still recorded — read them at `GET /v2/workflows/{name}/instances/{id}/events`, the URL the problem detail carries. This is deliberate: an empty stream held open is indistinguishable from a stalled run, so the endpoint refuses rather than misleading a client into waiting.

### Can a workflow turn off event logging?

No, and there is no setting that does it. `StreamEvents` switches the live stream only; every event a workflow emits is written to the durable log regardless. `NotificationLevel` can reduce *which* events are emitted at all — a `Minimal` workflow emits fewer — but whatever is emitted is always recorded.

Also confirm `LlmOptions.StreamDeltas` is set on that node — it defaults to `false`, so no deltas are produced at all unless the definition asked for them.

### `llm.completed` reports `cost: null`

Prism Gateway has no price for the model, or (on the obsolete resolver path) the model has no entry under `Prism:Workflow:Llm:Pricing`. Cost is reported as absent rather than zero on purpose. Give the model a price in the gateway's configuration. `costUsd` is also null when the gateway prices in another currency: read `cost` and `currency`.

### Expected events are missing from the stream

Check whether the definition implements `INotifyingWorkflow`. A `Minimal` or `Lifecycle` level suppresses `executor.*` and `custom.*`, and `ByNode` can quiet one node while the rest of the workflow stays loud. Suppressed events consume no sequence number, so a gap in the numbering is not the symptom — the events are simply absent.

### An executor pauses for approval although the definition left it autonomous

A tenant or host-wide policy is gating it. Call `GET /workflows/{name}/versions/{version}/nodes` as that tenant and read `effectiveSource`: `tenant` means the tenant configured it, `host` means a host-wide policy applies. `DELETE` the node's override to restore the declared gate. Remember the policy is version-scoped — check the version the instance actually pinned, not the latest.

### A tenant's configuration appears to be ignored

Confirm the tenant used to configure the workflow is the tenant the instance runs under; the runner resolves gates for `instance.TenantId`, not for the caller who last edited the policy. Also check the instance's workflow version against the version the policy was written for, and whether a per-instance override outranks it.
### `audit` is null on the instance state route

The workflow does not implement `IAuditedWorkflowDefinition`, so it declares no record. If it does
implement it and the record is still empty, check that an `IAuditRecordStore` is registered — the
runner logs a warning and returns no recorder when a definition declares a record with no store
behind it — and remember that recorder failures are swallowed by design, so the host log is where a
storage problem surfaces, not the response.

### An outbound call is blocked

Check the URL scheme, whether the target resolves to an internal address, and whether the hostname matches `Prism:Workflow:Egress:AllowedHosts`. Keep `Egress:Enforce=true` unless this is a controlled local test.

## Appendix: worked examples

Every shape this wiki describes has a working example in the test suites, each run on every build,
so none can drift from what the runtime actually does:

- **C# definitions.**
  - [`HostFixture.cs`](https://github.com/oss-brewers/Prism-Workflow/blob/master/tests/Prism.Workflows.IntegrationTests/HostFixture.cs): linear, gated,
    tenant-configurable and audited workflows.
  - [`CodeAuthoringFixture.cs`](https://github.com/oss-brewers/Prism-Workflow/blob/master/tests/Prism.Workflows.IntegrationTests/CodeAuthoringFixture.cs):
    every gate variation (quorum, assignees, segregation of duties, modification, each expiry action),
    a raw node, a `Gate<T>` in front of a raw node, retry and escalation classifiers, context
    validation.
  - [`CodeCompositionTests.cs`](https://github.com/oss-brewers/Prism-Workflow/blob/master/tests/Prism.Workflows.IntegrationTests/CodeCompositionTests.cs):
    middleware composition and version resolution.
  - [`NotificationPipelineTests.cs`](https://github.com/oss-brewers/Prism-Workflow/blob/master/tests/Prism.Workflows.IntegrationTests/NotificationPipelineTests.cs):
    an LLM node and notifications.
  - [`SourcedWorkflowTests.cs`](https://github.com/oss-brewers/Prism-Workflow/blob/master/tests/Prism.Workflows.IntegrationTests/SourcedWorkflowTests.cs):
    a workflow served by a source.
  - [`FrameworkExecutorAdapterTests.cs`](https://github.com/oss-brewers/Prism-Workflow/blob/master/tests/Prism.Workflows.UnitTests/FrameworkExecutorAdapterTests.cs)
    and [`FrameworkExecutorEventTests.cs`](https://github.com/oss-brewers/Prism-Workflow/blob/master/tests/Prism.Workflows.UnitTests/FrameworkExecutorEventTests.cs):
    raw Agent Framework executors and an `AIAgent` in a graph.
- **DSL documents.**
  - [`DslDocuments.cs`](https://github.com/oss-brewers/Prism-Workflow/blob/master/tests/Prism.Workflows.IntegrationTests/DslDocuments.cs): one document per
    conversion the interpreter performs, covering linear, branch, fan-out and fan-in, gates,
    notifications, triggers, audit and failure rules.
  - [`DslAuthoringDocuments.cs`](https://github.com/oss-brewers/Prism-Workflow/blob/master/tests/Prism.Workflows.IntegrationTests/DslAuthoringDocuments.cs):
    gate, failure-rule and node-option variations.
- **The deployed example.** [`Workflows/ExampleOrder`](https://github.com/oss-brewers/Prism-Workflow/tree/master/src/Prism.Workflows.Service/Workflows/ExampleOrder)
  in the service host: a complete audited workflow, as a deployment would ship one.

## Related documents

- [`schema/prism-workflow-dsl-1.0.json`](https://github.com/oss-brewers/Prism-Workflow/blob/master/docs/schema/prism-workflow-dsl-1.0.json) - The DSL's normative JSON Schema
- [`README.md`](https://github.com/oss-brewers/Prism-Workflow/blob/master/README.md) - Short setup and API overview
- [`Dockerfile`](https://github.com/oss-brewers/Prism-Workflow/blob/master/Dockerfile) - Container build
- [`container.yml`](https://github.com/oss-brewers/Prism-Workflow/blob/master/.github/workflows/container.yml) - GHCR publishing workflow
- [`ci.yml`](https://github.com/oss-brewers/Prism-Workflow/blob/master/.github/workflows/ci.yml) - Build, test and pack workflow
- [`publish-package.yml`](https://github.com/oss-brewers/Prism-Workflow/blob/master/.github/workflows/publish-package.yml) - Package publishing workflow: nuget.org on a tag, or GitHub Packages on demand
- [`release.yml`](https://github.com/oss-brewers/Prism-Workflow/blob/master/.github/workflows/release.yml) - Release tagging workflow
- [`src/Prism.Workflows.Testing/README.md`](https://github.com/oss-brewers/Prism-Workflow/blob/master/src/Prism.Workflows.Testing/README.md) - Writing a storage provider's contract test class
- [`spikes/framework-executor-adapter/REPORT.md`](https://github.com/oss-brewers/Prism-Workflow/blob/master/spikes/framework-executor-adapter/REPORT.md) - The spike behind `Node(Executor)`
