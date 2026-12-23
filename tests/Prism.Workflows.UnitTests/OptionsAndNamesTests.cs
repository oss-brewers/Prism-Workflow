using System.Diagnostics;
using System.Reflection;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Abstractions.Middleware;
using Prism.Workflows.Api;
using Prism.Workflows.Core;
using Prism.Workflows.Dispatch;
using Prism.Workflows.Middlewares;
using Prism.Workflows.Persistence;
using FluentAssertions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Xunit;

namespace Prism.Workflows.UnitTests;

/// <summary>
/// Options that are read or removed (W6.4), the configuration root and its aliases, and the suite's
/// telemetry attributes (W6.5), and the limit for each tenant (W6.7).
/// </summary>
public sealed class OptionsAndNamesTests
{
    /// <summary>
    /// Every bound option, and where it is read. A new option fails this test until it is added here
    /// with the code that reads it, which is how "bound and never read" cannot come back.
    /// </summary>
    private static readonly Dictionary<string, string> ReadBy = new(StringComparer.Ordinal)
    {
        ["ReplicaId"] = "DispatcherService",
        ["MaxConcurrentInstances"] = "ConcurrencyLimiter",
        ["MaxConcurrentInstancesPerTenant"] = "DispatcherService claim",
        ["ClaimBatchSize"] = "DispatcherService",
        ["PerWorkflowConcurrency"] = "ConcurrencyLimiter",
        ["Lease.DurationSeconds"] = "DispatcherService, LeaseManager",
        ["Lease.RenewalSeconds"] = "DispatcherService",
        ["Drain.GraceSeconds"] = "DrainService",
        ["Checkpoint.Cadence"] = "options validation at start-up",
        ["Checkpoint.InlineThresholdBytes"] = "OverflowCheckpointStore",
        ["Retry.MaxAttempts"] = "InstanceLauncher, the default of a start request",
        ["Retry.BackoffBaseSeconds"] = "WorkflowRunner",
        ["Retry.BackoffCapSeconds"] = "WorkflowRunner",
        ["Retry.Jitter"] = "WorkflowRunner",
        ["Retry.MaxLifetimeHours"] = "WorkflowRunner",
        ["Approvals.DefaultExpiryHours"] = "GateConfigurationService, ApprovalCoordinator",
        ["Approvals.ApproverPermission"] = "ApprovalCoordinator",
        ["Approvals.SweepIntervalSeconds"] = "ExpirySweeperService",
        ["Approvals.PolicyCacheSeconds"] = "WorkflowRunnerFactory, CachingGatePolicyStore",
        ["Sse.HeartbeatSeconds"] = "the event stream route",
        ["Sse.MaxSubscribersPerInstance"] = "the event stream route",
        ["Retention.InstanceDays"] = "RetentionService",
        ["Retention.AuditDays"] = "RetentionService",
        ["Retention.IntervalHours"] = "RetentionService",
        ["Logging.BodySampleRate"] = "RequestResponseLoggingMiddleware",
        ["Logging.MaxBodyBytes"] = "RequestResponseLoggingMiddleware",
        ["Logging.BodyFieldAllowList"] = "RequestResponseLoggingMiddleware",
        ["Logging.HeaderDenyList"] = "RequestResponseLoggingMiddleware",
        ["Drift.Enabled"] = "AddBuiltInMiddleware, which switches the frozen drift middleware on",
        ["Drift.BaselineWindowDays"] = "LlmDriftMiddleware",
        ["Drift.MinSamples"] = "LlmDriftMiddleware",
        ["Drift.EmbeddingSampleRate"] = "LlmDriftMiddleware",
        ["Drift.SustainedWindowMinutes"] = "LlmDriftMiddleware",
        ["Drift.SigmaThreshold"] = "LlmDriftMiddleware",
        ["Egress.AllowedHosts"] = "the HTTP node of workflow documents",
        ["Egress.Enforce"] = "the HTTP node of workflow documents",
        ["Registry"] = "WorkflowRegistry"
    };

    [Fact]
    public void Every_bound_option_is_known_to_be_read()
    {
        IEnumerable<string> bound = Settable(typeof(WorkflowHostOptions), prefix: null);

        bound.Should().BeSubsetOf(ReadBy.Keys,
            "an option that nothing reads is a setting that silently does nothing; read it, or remove it");
    }

    private static IEnumerable<string> Settable(Type type, string? prefix)
    {
        foreach (PropertyInfo property in type.GetProperties(BindingFlags.Public | BindingFlags.Instance).Where(p => p.CanWrite))
        {
            string name = prefix is null ? property.Name : $"{prefix}.{property.Name}";
            Type propertyType = property.PropertyType;
            bool isGroup = propertyType.IsClass && propertyType != typeof(string) && propertyType.Namespace == typeof(WorkflowHostOptions).Namespace
                           && name != "Registry";

            if (isGroup)
            {
                foreach (string nested in Settable(propertyType, name))
                {
                    yield return nested;
                }
            }
            else
            {
                yield return name;
            }
        }
    }

    [Fact]
    public void A_cadence_other_than_a_superstep_stops_the_host_at_start_up()
    {
        using ServiceProvider services = Compose(o => o.Checkpoint.Cadence = CheckpointCadence.Manual);

        Action read = () => _ = services.GetRequiredService<IOptions<WorkflowHostOptions>>().Value;

        read.Should().Throw<OptionsValidationException>().WithMessage("*Cadence*");
    }

    [Fact]
    public async Task The_default_attempts_of_a_start_request_come_from_Retry_MaxAttempts()
    {
        await using ServiceProvider services = Compose(o => o.Retry.MaxAttempts = 9, new SampleWorkflow());

        StartResult started = await services.GetRequiredService<IInstanceLauncher>()
            .StartAsync("sample", null, new StartInstanceRequest
            {
                Context = System.Text.Json.JsonSerializer.SerializeToElement(new SampleContext())
            }, "t1", null, default);

        started.Kind.Should().Be(StartResultKind.Accepted, string.Join("; ", started.Errors?.SelectMany(e => e.Value) ?? []));
        started.Instance!.MaxAttempts.Should().Be(9);
    }

    [Fact]
    public async Task A_tenant_gating_an_autonomous_node_takes_the_default_expiry()
    {
        await using ServiceProvider services = Compose(o => o.Approvals.DefaultExpiryHours = 3, new SampleWorkflow());

        GateConfigResult result = await services.GetRequiredService<IGateConfigurationService>().SetNodesAsync(
            "sample", "1.0.0", "t1", new Dictionary<string, ExecutionPolicyDto> { ["start"] = new("requireApproval") }, null, default);

        result.Kind.Should().Be(GateConfigResultKind.Ok);
        ApprovalGate stored = (await services.GetRequiredService<IGatePolicyStore>().FindAsync("t1", "sample", "1.0.0", "start", null, default))!;
        stored.Expiry.Should().Be(TimeSpan.FromHours(3));
    }

    [Fact]
    public async Task Policy_lookups_are_cached_for_PolicyCacheSeconds()
    {
        var inner = new CountingPolicyStore();
        var clock = new Microsoft.Extensions.Time.Testing.FakeTimeProvider();
        var cached = new CachingGatePolicyStore(inner, TimeSpan.FromSeconds(30), clock);

        await cached.FindAsync("t1", "wf", "1", "e", null, default);
        await cached.FindAsync("t1", "wf", "1", "e", null, default);
        inner.Finds.Should().Be(1);

        clock.Advance(TimeSpan.FromSeconds(31));
        await cached.FindAsync("t1", "wf", "1", "e", null, default);
        inner.Finds.Should().Be(2);
    }

    // ---- W6.5: the configuration root ------------------------------------------------------------

    [Fact]
    public void Options_bind_from_Prism_Workflow_and_the_new_key_wins_over_the_old()
    {
        IConfiguration configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["WorkflowHost:ClaimBatchSize"] = "3",
            ["WorkflowHost:Lease:DurationSeconds"] = "90",
            ["Prism:Workflow:ClaimBatchSize"] = "7"
        }).Build();

        using ServiceProvider services = Compose(configuration);
        WorkflowHostOptions options = services.GetRequiredService<IOptions<WorkflowHostOptions>>().Value;

        options.ClaimBatchSize.Should().Be(7, "the new key wins");
        options.Lease.DurationSeconds.Should().Be(90, "an old key still works");
        services.GetRequiredService<LegacyConfigurationKeys>().Keys
            .Should().BeEquivalentTo([("WorkflowHost:ClaimBatchSize", "Prism:Workflow:ClaimBatchSize"),
                ("WorkflowHost:Lease:DurationSeconds", "Prism:Workflow:Lease:DurationSeconds")]);
    }

    [Fact]
    public void Prices_are_read_from_the_new_key_and_the_old_one_is_an_alias()
    {
        IConfiguration old = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Prism:Llm:Pricing:gpt:InputPerMillion"] = "1"
        }).Build();
        IConfiguration both = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Prism:Llm:Pricing:gpt:InputPerMillion"] = "1",
            ["Prism:Workflow:Llm:Pricing:gpt:InputPerMillion"] = "2"
        }).Build();

        LegacyConfigurationKeys.PricingSection(old)!.Path.Should().Be("Prism:Llm:Pricing");
        LegacyConfigurationKeys.PricingSection(both)!.Path.Should().Be("Prism:Workflow:Llm:Pricing");
        LegacyConfigurationKeys.Find(old).Should().ContainSingle()
            .Which.NewKey.Should().Be("Prism:Workflow:Llm:Pricing:gpt:InputPerMillion");
    }

    [Fact]
    public async Task Spans_carry_the_suites_tenant_and_run_attributes()
    {
        // A source of this test's own: the shared one also carries the spans of tests running beside it.
        using var source = new ActivitySource($"{Telemetry.SourceName}.test.{Guid.NewGuid():N}");
        var spans = new System.Collections.Concurrent.ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = s => ReferenceEquals(s, source),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = spans.Enqueue
        };
        ActivitySource.AddActivityListener(listener);

        var middleware = new OpenTelemetryWorkflowMiddleware(source);
        await middleware.InvokeAsync(new WorkflowInvocationContext
        {
            InstanceId = "i1", TenantId = "t1", WorkflowName = "wf", WorkflowVersion = "1.0.0", RunId = "run-7"
        }, (_, _) => ValueTask.CompletedTask, default);

        Activity span = spans.Should().ContainSingle().Subject;
        span.GetTagItem(Telemetry.TenantIdAttribute).Should().Be("t1");
        span.GetTagItem(Telemetry.RunIdAttribute).Should().Be("run-7");
    }

    // ---- W6.7: a limit for each tenant ---------------------------------------------------------------

    [Fact]
    public async Task A_tenant_at_its_limit_waits_while_another_tenants_instances_are_claimed()
    {
        var store = new InMemoryInstanceStore();
        foreach ((string id, string tenant) in new[] { ("a1", "ta"), ("a2", "ta"), ("a3", "ta"), ("b1", "tb") })
        {
            await store.CreateAsync(TestFactory.CreateRequest(id, tenant), default);
        }

        var options = Options.Create(new WorkflowHostOptions { ReplicaId = "r1", MaxConcurrentInstancesPerTenant = 1, ClaimBatchSize = 10 });
        var dispatcher = new DispatcherService(store, new NeverRuns(), new ConcurrencyLimiter(10), options, NullLogger<DispatcherService>.Instance);

        (await dispatcher.PollOnceAsync(default)).Should().Be(2);

        IReadOnlyList<WorkflowInstance> running = (await store.QueryAsync(new InstanceQuery { Statuses = [InstanceStatus.Running] }, default)).Items;
        running.GroupBy(i => i.TenantId).Should().OnlyContain(g => g.Count() == 1, "one per tenant");
        running.Select(i => i.TenantId).Should().BeEquivalentTo(["ta", "tb"]);
    }

    private static ServiceProvider Compose(Action<WorkflowHostOptions> configure, params IWorkflowDefinition[] definitions)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        WorkflowHostBuilder host = services.AddWorkflowHost(configure: configure);
        foreach (IWorkflowDefinition definition in definitions)
        {
            host.AddWorkflow(definition);
        }

        return services.BuildServiceProvider();
    }

    private static ServiceProvider Compose(IConfiguration configuration)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddWorkflowHost(configuration);
        return services.BuildServiceProvider();
    }

    private sealed class NeverRuns : IWorkflowRunnerFactory
    {
        public WorkflowRunner Create(WorkflowInstance instance) => throw new InvalidOperationException("not run in this test");
    }

    private sealed class CountingPolicyStore : IGatePolicyStore
    {
        public int Finds { get; private set; }

        public ValueTask<ApprovalGate?> FindAsync(string? tenantId, string workflowName, string workflowVersion, string executorId, string? instanceId, CancellationToken cancellationToken)
        {
            Finds++;
            return ValueTask.FromResult<ApprovalGate?>(null);
        }

        public ValueTask<IReadOnlyDictionary<string, ApprovalGate>> ListAsync(string? tenantId, string workflowName, string workflowVersion, CancellationToken cancellationToken)
            => ValueTask.FromResult<IReadOnlyDictionary<string, ApprovalGate>>(new Dictionary<string, ApprovalGate>());

        public ValueTask SetAsync(string? tenantId, string workflowName, string workflowVersion, string executorId, ApprovalGate gate, CancellationToken cancellationToken)
            => ValueTask.CompletedTask;

        public ValueTask<bool> RemoveAsync(string? tenantId, string workflowName, string workflowVersion, string executorId, CancellationToken cancellationToken)
            => ValueTask.FromResult(false);

        public ValueTask SetInstanceOverrideAsync(string instanceId, string executorId, ApprovalGate gate, CancellationToken cancellationToken)
            => ValueTask.CompletedTask;
    }
}
