# Changelog

All notable changes to the `PrismAI.Workflow` packages are recorded here: the framework, its store
contracts (`.Testing`) and the infrastructure adapters (`.Stores.SqlServer`, `.Cache.Redis`,
`.Messaging.RabbitMQ`), which share one version. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the packages use
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Prism Workflow starts its own version line at 1.0.0. It continues **Prism Flowline**, whose releases 1.0.0 to
1.1.1 were published under the package IDs `OssBrewers.Prism.Flowline.*`. Their entries follow Prism Workflow's,
under the heading Prism Flowline.

## Unreleased

The changes of the suite's plan for Prism AI Workflow (`design/design-changes/prism-ai-workflow-changes.md` in the
Prism AI suite repository), items FL-1 to FL-13. Overloads that change are kept, marked obsolete, for one major
version, so apart from the items under "Changed (breaking)" a host keeps working unchanged.

### Added

- **The model node on Prism Gateway** (FL-6). `LlmExecutor(id, options, IModelGateway)` asks the gateway for a client
  for each call, with the instance's tenant (the gateway's `default` tenant for an instance that has none), the feature
  `workflow.node`, and as tags the run, the instance (`ResourceId` and `workflow.instance`), the node, the workflow and
  its version, so that the call is in the gateway's usage ledger under its instance. A model name is read as a model
  reference `connection/model`, or as the name of a gateway route when it has no slash. The node's token counts and
  cost come from the `ModelCallUsage` the gateway attaches to the response: `LlmResult` gains `Cost`, `Currency` and
  `UsageSource`, and `llm.completed` gains `cost`, `currency`, `usageSource`, the cached and reasoning tokens, the price
  version, the gateway's attempts and the models it failed over from. The lane is `Background`, or `Interactive` for a
  node that streams deltas (`LlmOptions.Lane` overrides it). The core package references `PrismAI.Gateway.Abstractions`
  only; a host adds the gateway's engine and its providers with `AddPrismGateway`.
- A workflow document's model node uses `IModelGateway` when it is registered, before the obsolete resolver path.
  `ModelNodeStartupCheck` stops the start when a registered document has a model node and none of `IModelGateway`,
  `IChatClientResolver` or `IChatClient` is registered, with the fix in the message, and logs a warning for the
  obsolete resolver path and for a price table in configuration.
- The reference host registers Prism Gateway, with its OpenAI, Anthropic, OpenAI-compatible and Ollama providers, when
  the `Prism:Gateway` section is configured (`PrismServiceOptions.UseGateway` overrides that).
- An architecture test fails the build when a workflow package makes a model client other than through
  `IModelGateway` or the obsolete resolver path, or when the library references the gateway's engine or a provider.

- **PostgreSQL stores** (`PrismAI.Workflow.Stores.PostgreSql`, FL-1). All twelve stores, the checkpoint store and its
  describer, over the schema `prism_workflow`, with Npgsql and no object-relational mapper. Versioned SQL migrations
  embedded in the package and applied by `WorkflowMigrator` (ordered, transactional, under an advisory lock, with
  checksums); `SchemaGuard` refuses a schema version the package does not support; the roles `prism_workflow_owner`
  and `prism_workflow_app`. Event sequences are allocated in the store, instances and expired approvals are claimed
  with `FOR UPDATE SKIP LOCKED`, and every table has row-level security enabled and forced (FL-9). Register with
  `AddPostgreSqlStores(connectionString)`. The seven stores of Prism-RAG's host plugin are its starting point.
- **Messaging over PostgreSQL** (`PrismAI.Workflow.Messaging.PostgreSql`, FL-2). The control channel and the
  notification bus over `LISTEN` and `NOTIFY`, transient events included, with catch-up after a reconnection and gap
  filling from the event store, and a domain-event broker. Register with `AddPostgreSqlMessaging()`. A deployment of
  several replicas needs PostgreSQL and nothing else.
- **Tenant scope** (FL-9). `TenantScope` carries the tenant of the operation in progress. The launcher, the runner,
  the control and approval services, the HTTP routes and the sweepers set it; the dispatcher's claim, the sweepers,
  domain-event delivery and retention run in a declared system scope. The PostgreSQL stores refuse a call outside any
  scope, and the in-memory stores honour it as row-level security does.
- **Erasure** (FL-5). Every store interface gains `DeleteForInstanceAsync` and `DeleteForTenantAsync`, as default
  members that throw `NotSupportedException`. `IInstanceEraser` erases an instance (refusing one that is running,
  cancelling one that is parked, the instance row last, safe to run again) or a whole tenant. `DELETE /instances/{id}`
  and `DELETE /tenants/{tenantId}`, each with its permission, in the administration route group. `ICheckpointMaintenance`
  is the erasure side of a checkpoint store.
- **Route groups** (FL-10). `MapWorkflowApi(WorkflowApiGroups groups, string? authorizationPolicy, ...)` maps the groups
  instances, control, approvals, node configuration, events, diagnostics and administration separately, behind the
  host's authorisation policy, and refuses to map without a policy unless the host says it is a development host.
- **Approvals raised from inside a node** (FL-4). `HostExecutor.RequestApprovalAsync` raises an approval under a
  subject of the node's choosing, idempotently by key; the run parks, and the node is delivered its message again with
  the `ApprovalOutcome` once the approval is settled. No request port is on the path, and such an approval never
  dead-stops the instance. `IApprovalCoordinator.RaiseAsync` takes `ApprovalRaiseOptions` (idempotency key,
  initiator) and `GetOutcomeAsync` returns the outcome.
- **A rejection as an answer** (FL-4). `ApprovalGate.OnRejection`: `DeadStop`, the default and today's behaviour, or
  `ReturnToNode`, which runs the node with the rejection (as its input when it accepts an `ApprovalOutcome`, and in
  `ApprovalContext.Current` either way). The workflow document's gate gains `onRejection` and `escalationWindow`.
- **Nodes that take no gate** (FL-11). `WorkflowBuildContext.UngatedNode(...)` and `"ungated": true` in a workflow
  document. A tenant's policy for such a node is refused when written and ignored at run time.
- **Yield at a superstep boundary** (FL-11). `WorkflowRunner.RequestYield()`, and `HostExecutorRuntime.RequestYield`
  for a node: the run stops at the next superstep boundary, holding the engine at the checkpoint it has just committed,
  and the instance becomes claimable from it. The drain asks every run to yield, so a shutdown loses no superstep and
  waits for none. Event `workflow.yielded`.
- **A limit for each tenant** (FL-12). `MaxConcurrentInstancesPerTenant`, applied in the claim from a count in the
  store, so that it holds across replicas.
- **Start requests** gain `InitiatorId` (over HTTP, the authenticated caller) and `MaxLifetime`.
- `IHostMutex`, a lock across replicas for work one replica at a time should do; PostgreSQL registers one on
  `pg_try_advisory_lock`.
- The store contracts of `PrismAI.Workflow.Testing` gain `ErasureStoreContract`, `TenancyStoreContract`, and cases for
  store-assigned sequences, approval claims, idempotent raises, escalation, active time and the per-tenant claim
  (FL-13). The in-memory, SQL Server and PostgreSQL stores pass them, the tenancy contract excepted on SQL Server.
- The SQL Server package gains `SqlServerAuditRecordStore`, and erasure on every store.
- Telemetry: spans and the runner's log scope carry `prism.tenant.id` and `prism.run.id`. Event `approval.escalated`.

### Changed

- **Agent Framework 1.29.0 and .NET 11** (FL-3). The packages target `net11.0` and reference
  `Microsoft.Agents.AI.Workflows` 1.29.0 and `Microsoft.Extensions.AI.Abstractions` 11.1.0 (above the framework's own
  11.0.1, because Prism Gateway 1.0.0-alpha.1 needs it). The framework-executor
  adapter still forwards its five lifecycle hooks by reflection: at 1.29.0 none has a public equivalent. The suite's
  framework probe in Prism-Agents gains Prism AI Workflow's cases (scenario `WF`), which fail when a hook is renamed.
- **Event sequences are assigned by the store** (N5). `IEventStore.AppendAndAssignAsync` returns the events as stored;
  both sinks publish those. Two writers can no longer take the same number.
- **Approvals.** The initiator of the instance is recorded on its approvals, so segregation of duties refuses them
  (N1). Escalation hands the approval to the escalation assignees, extends it once by `EscalationWindow`, and writes an
  event and an audit record (N2). A locked gate's assignees, quorum, expiry and expiry action are a floor (N4). A raise
  with an idempotency key returns the first approval (N17). A decision wakes only an instance that is parked on an
  approval, and only once its last pending approval is settled (N14); the runner looks again after it parks, and parks
  on any approval it halted on even if it was decided before it looked (N13); `RespondAsync` wakes an instance parked
  on an approval. The audit record of a decision is written after the wake, retried and never propagated (N7). Expired
  approvals are claimed for a window, so that two sweepers never process one (N6).
- **Tenants in the services** (N3). `IInstanceControl` and `IApprovalService.ApplyDecisionAsync` take the caller's
  tenant; another tenant's instance or approval is answered as an unknown one, and a refused decision is audited.
- **The retry lifetime counts time running** (N15), and a start request can set its own.
- **Retention deletes what it reports** (N9), through the eraser, a page at a time, on one replica at a time, and
  ends however many instances qualify.
- **Options are read, or removed** (N10). `Retry:MaxAttempts` is the default of a start request;
  `Approvals:DefaultExpiryHours` is the window of a gate a tenant turns on; `Approvals:PolicyCacheSeconds` caches policy
  lookups; `Sse:HeartbeatSeconds` and `Sse:MaxSubscribersPerInstance` are applied by the event stream; `Egress:*` widens
  and enforces the HTTP node of workflow documents; `Logging:*` reaches the request and response logging middleware;
  `Checkpoint:Cadence` is validated at start-up, where only `SuperStep` is accepted.
- **Configuration root** (FL-7). Options bind from `Prism:Workflow:`. The section `WorkflowHost` and the keys under
  `Prism:Llm:` are still read for one major version, the new key winning, and each old key in use logs a warning.
- **Failures of a model call** (FL-6). The default classifier retries a refusal of Prism Gateway that it marks
  retryable, and dead-stops one it does not; a spent quota (`quota.exceeded`) dead-stops, because it resets at a period
  boundary that no backoff of a run reaches. The terminal reason of a gateway refusal, or of a `WorkflowDeadStopException`
  with a code, carries the code: `QuotaExceededException (quota.exceeded): ...`.
- **The reference host** keeps audit records in the configured database (FL-8): PostgreSQL with
  `Prism:PostgreSql:ConnectionString` (and `Prism:PostgreSql:MigrateOnStart`), or SQL Server. It maps the API behind
  `Prism:Workflow:Api:AuthorizationPolicy`, anonymously only on a development host.

### Changed (breaking)

- **.NET 11.** A host on .NET 10 cannot load these packages.
- **The claim wins over the header.** Over HTTP the tenant comes from the `tenant_id` claim; `X-Tenant-Id` is honoured
  only where no claim is present and the host allows it (`WorkflowApiOptions.AllowTenantHeader`).
  `WorkflowApiOptions.HeaderOverridesClaim` restores the old order for one major version.
- **Every route that takes an identifier checks the tenant**, and answers 404 for another tenant's instance or approval.
- **An approval with no assignee** can be decided by an authenticated caller only when it holds
  `Approvals:ApproverPermission` (default `prism.workflow.approve`). Set it empty for the old behaviour.
- **Retention is off until its periods are set**: `Retention:InstanceDays` and `Retention:AuditDays` are now optional,
  and `Retention:CheckpointDays` is removed.
- A decision no longer makes an instance that is not parked claimable.
- **Drift monitoring is off** unless `Drift:Enabled` is set (FL-6). The drift middleware and its baseline store are
  frozen: no new feature, and removed in 2.0.0. A deployment that wants a model's behaviour governed uses an agent node of
  Prism-Agents.
- **The package depends on `PrismAI.Gateway.Abstractions`**, which is a prerelease (1.0.0-alpha.1) until Prism Gateway
  is published; until then it restores from `../Prism-Gateway/build/local-feed` (`build/gateway-feed.ps1`).

### Deprecated

- `MapWorkflowApi()` with no arguments; the tenantless overloads of `IInstanceControl` and of
  `IApprovalService.ApplyDecisionAsync`; `Endpoints.TenantId(HttpContext)`; the configuration section `WorkflowHost`
  and the keys under `Prism:Llm:`. Each is removed in the next major version.
- The model node's own client and prices (FL-6): the `LlmExecutor` constructor that takes a resolver function,
  `IChatClientResolver` and a bare `IChatClient` registration as the model node's client, `IModelPricing`,
  `ModelPricing`, `ModelPrice` and the prices under `Prism:Workflow:Llm:Pricing` (and `Prism:Llm:Pricing`). The price
  table receives no new entry and is read only on the resolver path. **Removed in 2.0.0**, together with
  `LlmDriftMiddleware`, `IDriftBaselineStore`, `InMemoryDriftBaselineStore` and `DriftOptions`.

### Removed

- `Events:BatchSize`, `Events:ChannelCapacity` and `Events:RetentionDays`, which nothing read.
- The reference host's SQLite audit-record store, its migrations and its package references.

### Not in this release

- **Publishing to nuget.org** waits for a published Prism Gateway: a stable `PrismAI.Workflow` cannot depend on the
  prerelease `PrismAI.Gateway.Abstractions` (`dotnet pack` warns NU5104).
- The tenancy contract does not run on the SQL Server stores, which have no row-level security.
- The pipeline jobs that run the store contracts on PostgreSQL 15 to 18; `PRISM_POSTGRES_IMAGE` selects the version.

## 1.0.0 - Unreleased

The first release of **Prism Workflow**: Prism Flowline 1.1.1 under a name that says what it offers, and under
Apache-2.0 in place of MIT. The name and the licence are the only changes. Behaviour, the HTTP API, the
configuration keys and the workflow document format are those of Prism Flowline 1.1.1.

### Changed from Prism Flowline 1.1.1

- **Licence.** Prism Workflow is licensed under Apache-2.0, the licence the other Prism AI suite products use.
  Prism Flowline's releases stay under MIT. The `PackageLicenseExpression` of every package and the `LICENSE`
  file shipped in each package change with it.

### Changed from Prism Flowline 1.1.1 (breaking)

- **Package IDs.** `OssBrewers.Prism.Flowline` is now `PrismAI.Workflow`, and each adapter follows:
  `.Testing`, `.Stores.SqlServer`, `.Cache.Redis` and `.Messaging.RabbitMQ`. The `OssBrewers.Prism.Flowline.*`
  packages are deprecated at 1.1.1 and get no further releases.
- **Namespaces and assemblies.** `Prism.Flowline.*` is now `Prism.Workflows.*`. The plural keeps the namespace
  clear of Agent Framework's `Workflow` type, which `IWorkflowDefinition.BuildAsync` returns.
- **Telemetry source.** The `ActivitySource` and `Meter` are named `Prism.Workflows` in place of `Prism.Flowline`.
  Change `AddSource("Prism.Flowline")` and `AddMeter("Prism.Flowline")` in OpenTelemetry setup, or the traces and
  metrics stop arriving. Dashboards and alerts that filter on the old name need the same change.
- **Container image.** `ghcr.io/oss-brewers/prism-flowline` is now `ghcr.io/oss-brewers/prism-workflow`.
- **Repository.** `oss-brewers/Prism-Flowline` is now `oss-brewers/Prism-Workflow`.
- **Identifiers in the workflow document schema and the API-call node.** The schema's `$id` is now
  `https://prism.workflows/schema/prism-workflow-dsl-1.0.json`, and the named `HttpClient` of the API-call node
  is `prism.workflows.apicall`. Register handlers or policies for that client under its new name.

### Moving from Prism Flowline

1. Replace each `OssBrewers.Prism.Flowline*` package reference with the matching `PrismAI.Workflow*`
   one at 1.0.0.
2. Replace `Prism.Flowline` with `Prism.Workflows` in `using` directives and fully qualified names.
3. Rename the telemetry source in `AddSource` and `AddMeter`, and in dashboards, from `Prism.Flowline` to
   `Prism.Workflows`.
4. Pull `ghcr.io/oss-brewers/prism-workflow` in place of `ghcr.io/oss-brewers/prism-flowline`.

Stored data needs no migration: no table, column or key carries the old name.

## Prism Flowline

Published as `OssBrewers.Prism.Flowline.*` under MIT.

## Prism Flowline 1.1.1 - Unreleased

Fixes found by CI after 1.1.0 was published, and the infrastructure adapters as packages. No API changes.

### Added

- **The infrastructure adapters as packages.** `OssBrewers.Prism.Flowline.Stores.SqlServer`,
  `OssBrewers.Prism.Flowline.Cache.Redis` and `OssBrewers.Prism.Flowline.Messaging.RabbitMQ` are published
  beside the framework, each with its own README, at the framework's version. Until now they could only be
  used from a clone.

### Fixed

- **Stopping a disposed dispatcher threw.** `DispatcherService.StopAsync` threw `ObjectDisposedException` when the
  host had already disposed the service, as a minimal-hosting app does when it returns. It now skips the cancel
  in that case, since disposal has already cancelled the runs, and `Dispose` runs only once.
- **DSL schema validation could pass a broken document.** JsonSchema.Net 7 gives wrong results when several
  threads evaluate one schema object at once, and the validator shared one. Evaluation is now serialised.
- **Building `Prism.Flowline.Testing` did not produce its package.** Only `Prism.Flowline` packed on build; the
  Testing project now does too. The published packages were not affected, because the workflows pack both
  projects explicitly.
- **Flaky tests.** The chaos tests failed at random because of the dispatcher bug above.
  `Claims_and_dispatches_a_pending_instance` read the lease back after the run could already have released it,
  and now checks the instance as it was handed to the runner. The approval-expiry tests swept inside their
  one-millisecond window on a warm host and found nothing due; they now sweep once the window has passed.

## Prism Flowline 1.1.0 - 2026-12-13

Everything an embedding host needs to run Flowline beneath it as its durable workflow host. All changes are
additive: a 1.0.0 host keeps working unchanged.

### Added

- **Request ports.** A request the engine raises is stored in the new `IExternalRequestStore`, which has in-memory
  and SQL Server implementations. Each request is announced once as `request.pending`, with its data. The instance
  then parks in `AwaitingInput` and holds no lease.
- **Answering a request.** `IInstanceControl.RespondAsync`, and its endpoint
  `POST /instances/{id}/requests/{requestId}/response`, store the answer, write `request.answered` and wake the
  instance. The next claim, on any replica, resumes from the checkpoint that holds the request and delivers the
  answer. The first answer wins. An answer that arrives before the run has parked still wakes it.
- **`workflow.waiting`** is written when a run parks.
- **`NotificationPolicy.LogAgentUpdates`** stores `agent.update` events with sequences and their typed contents.
- **Interactive starts.** `StartInstanceRequest.ClaimImmediately` and `DispatcherService.TryClaimAsync` claim one
  instance at once on the replica that starts it, without waiting for the next poll.
- **`AddBackgroundServices(select)`** switches individual background services off, for a host that runs its own
  dispatch.
- **`ExternalRequestStoreContract`** in `OssBrewers.Prism.Flowline.Testing`: the rules a request store must keep,
  runnable against any implementation.
- **Package icon and release notes** for both packages.

### Changed

- **Resumption from the last checkpoint.** The checkpoint store records each checkpoint on the instance as the
  engine commits it. An approval, an answer, a retry or a lost lease now resumes from that checkpoint instead of
  replaying the graph from its input.
- **`custom.*` events** carry the event's own properties.
- Writers outside the run take their event sequence after the ones already stored.
- Both packages name OSS Brewers as their author.

### Fixed

- **A superstep could run twice.** A replica that died after the engine had committed a superstep's checkpoint,
  but before the run loop reached that superstep, left the previous checkpoint recorded. The next claim then ran
  the superstep again.
- **A stopped run kept going.** After a lost lease, an operator's cancel or a shutdown, the token stopped only the
  watch on the engine. The graph went on running on the replica that had been told to stop while another replica
  took the instance over. The engine's run is now cancelled, and the stopped run writes no outcome.
- **Streaming runs were not always disposed.** A streaming run is now disposed whether it completed, parked or
  stopped.

## Prism Flowline 1.0.0 - 2026-11-25

First release on nuget.org, as `OssBrewers.Prism.Flowline`, on .NET 10 and Microsoft Agent Framework 1.28.0.

- A durable workflow host built on Agent Framework workflows: versioned registration, checkpointed execution with
  resume, and lease-based dispatch across replicas.
- Retry and dead-stop classification driven by the workflow itself.
- Human approval gates set by configuration.
- Middleware pipelines for each run and each executor.
- Sequenced event history with SSE streaming.
- HTTP API and LLM executors.
- Storage and transport behind interfaces, with in-memory implementations included.
- Run-time workflow sources, engine events and framework executors, for embedding Flowline in a host platform.
- Workflows authored in C# or as JSON documents, through a DSL validated against a published JSON Schema.
- The store contract package, `OssBrewers.Prism.Flowline.Testing`.

