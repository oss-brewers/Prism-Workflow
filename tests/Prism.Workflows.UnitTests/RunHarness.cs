using System.Collections.Concurrent;
using System.Text.Json;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Api;
using Prism.Workflows.Core;
using Prism.Workflows.Persistence;
using Microsoft.Agents.AI.Workflows;
using Microsoft.Extensions.Time.Testing;

namespace Prism.Workflows.UnitTests;

/// <summary>
/// Stores shared the way a deployment's database is shared, and replicas over them that each keep
/// their own sequencer, as separate processes do. Runs are driven directly through
/// <see cref="WorkflowRunner"/>, one claim at a time, so a test can stop between claims.
/// </summary>
internal sealed class RunHarness
{
    public FakeTimeProvider Clock { get; } = new(DateTimeOffset.Parse("2026-12-01T09:00:00Z"));
    public InMemoryInstanceStore Instances { get; }
    public InMemoryEventStore Events { get; } = new();
    public InMemoryApprovalStore Approvals { get; } = new();
    public InMemoryAuditStore Audit { get; } = new();
    public IExternalRequestStore Requests { get; }
    public OverflowCheckpointStore Checkpoints { get; }
    public InMemoryGatePolicyStore GatePolicies { get; } = new();
    public WorkflowHostOptions Options { get; } = new();

    public RunHarness(IExternalRequestStore? requests = null)
    {
        Instances = new InMemoryInstanceStore(Clock);
        Checkpoints = new OverflowCheckpointStore(clock: Clock);
        Requests = requests ?? new InMemoryExternalRequestStore();
    }

    public Replica NewReplica(params IWorkflowDefinition[] definitions) => new(this, new WorkflowRegistry(definitions));

    public async Task<WorkflowInstance> SeedAsync(IWorkflowDefinition definition, string instanceId, string value = "seed")
    {
        await Instances.CreateAsync(new CreateInstanceRequest
        {
            InstanceId = instanceId,
            TenantId = "t1",
            WorkflowName = definition.Name,
            WorkflowVersion = definition.Version,
            ContextJson = JsonSerializer.Serialize(new { value })
        }, default);

        return (await Instances.GetAsync(instanceId, default))!;
    }

    public async Task<IReadOnlyList<EventEnvelope>> EventsAsync(string instanceId)
        => (await Events.QueryAsync(new EventQuery(instanceId, Limit: 1000), default)).Items;

    /// <summary>One process: its own sequencer, the shared stores.</summary>
    internal sealed class Replica(RunHarness stores, IWorkflowRegistry registry)
    {
        public NotificationSequencer Sequencer { get; } = new();

        public ApprovalCoordinator Approvals { get; } = new(
            stores.Approvals, stores.Instances, new DirectNotificationSink(stores.Events), new NotificationSequencer(),
            null, stores.Clock, stores.Events);

        public InstanceControlService Control => new(
            stores.Instances, stores.Approvals, new DirectNotificationSink(stores.Events), Sequencer, stores.Audit, registry,
            clock: stores.Clock, requests: stores.Requests, eventStore: stores.Events);

        /// <summary>Claims the instance as a dispatcher would and runs it until it rests.</summary>
        public async Task<RunOutcome> RunAsync(string instanceId, CancellationToken cancellationToken = default)
        {
            (WorkflowRunner runner, WorkflowInstance claimed) = await PrepareAsync(instanceId);
            return await runner.RunAsync(claimed, cancellationToken);
        }

        /// <summary>Claims the instance as a dispatcher would and builds its runner, without running it.</summary>
        public async Task<(WorkflowRunner Runner, WorkflowInstance Claimed)> PrepareAsync(string instanceId)
        {
            await stores.Instances.UpdateAsync(instanceId, m =>
            {
                m.Status = InstanceStatus.Running;
                m.LeaseOwner = "replica";
                m.LeaseExpiresAt = stores.Clock.GetUtcNow().AddMinutes(1);
            }, default);

            WorkflowInstance claimed = (await stores.Instances.GetAsync(instanceId, default))!;
            var runner = new WorkflowRunner(new WorkflowRunnerDependencies
            {
                Registry = registry,
                Instances = stores.Instances,
                Events = new DirectNotificationSink(stores.Events),
                Sequencer = Sequencer,
                Pipelines = new MiddlewarePipelineFactory(),
                Checkpoints = stores.Checkpoints,
                Approvals = stores.Approvals,
                ApprovalService = Approvals,
                ExternalRequests = stores.Requests,
                GatePolicies = stores.GatePolicies,
                Clock = stores.Clock,
                Options = stores.Options
            });

            return (runner, claimed);
        }
    }
}

/// <summary>Counts executor invocations by name, across the graphs a definition builds.</summary>
internal sealed class Invocations
{
    private readonly ConcurrentDictionary<string, int> _counts = new(StringComparer.Ordinal);

    public int Of(string executor) => _counts.GetValueOrDefault(executor);

    public int Add(string executor) => _counts.AddOrUpdate(executor, 1, (_, count) => count + 1);
}

/// <summary>A pass-through node that counts itself.</summary>
internal sealed class CountedStep(string id, Invocations counts) : HostExecutor<SampleContext, SampleContext>(id)
{
    protected override ValueTask<SampleContext> ExecuteCoreAsync(SampleContext input, IWorkflowContext context, CancellationToken cancellationToken)
    {
        counts.Add(Id);
        return ValueTask.FromResult(input);
    }
}
