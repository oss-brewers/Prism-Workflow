using System.Text.Json;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Abstractions.Middleware;
using Prism.Workflows.Core;
using Prism.Workflows.Dispatch;
using Prism.Workflows.Messaging;
using Prism.Workflows.Notifications;
using Prism.Workflows.Middlewares;
using Prism.Workflows.Persistence;
using Microsoft.Agents.AI.Workflows.Checkpointing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Prism.Workflows.Api;

public sealed class WorkflowHostBuilder
{
    public WorkflowHostBuilder(IServiceCollection services) => Services = services;

    public IServiceCollection Services { get; }

    public WorkflowHostBuilder AddWorkflow<TDefinition>() where TDefinition : class, IWorkflowDefinition
    {
        Services.AddSingleton<IWorkflowDefinition, TDefinition>();
        return this;
    }

    public WorkflowHostBuilder AddWorkflow(IWorkflowDefinition definition)
    {
        Services.AddSingleton(definition);
        return this;
    }

    /// <summary>
    /// Registers a source the registry asks for workflows the host was not composed with. Sources
    /// are asked in registration order, after the start-up definitions; see
    /// <see cref="IWorkflowDefinitionSource"/> for the promises one makes.
    /// </summary>
    public WorkflowHostBuilder AddWorkflowSource<TSource>() where TSource : class, IWorkflowDefinitionSource
    {
        Services.AddSingleton<IWorkflowDefinitionSource, TSource>();
        return this;
    }

    /// <inheritdoc cref="AddWorkflowSource{TSource}"/>
    public WorkflowHostBuilder AddWorkflowSource(IWorkflowDefinitionSource source)
    {
        ArgumentNullException.ThrowIfNull(source);
        Services.AddSingleton(source);
        return this;
    }

    public WorkflowHostBuilder AddWorkflowMiddleware<TMiddleware>() where TMiddleware : class, IWorkflowMiddleware
    {
        Services.AddSingleton<IWorkflowMiddleware, TMiddleware>();
        return this;
    }

    public WorkflowHostBuilder AddExecutorMiddleware<TMiddleware>() where TMiddleware : class, IExecutorMiddleware
    {
        Services.AddSingleton<IExecutorMiddleware, TMiddleware>();
        return this;
    }

    public WorkflowHostBuilder AddExecutorMiddleware(IExecutorMiddleware middleware)
    {
        Services.AddSingleton(middleware);
        return this;
    }

    /// <summary>
    /// OpenTelemetry, request/response logging, and LLM drift monitoring. Drift monitoring is frozen
    /// and off unless <c>Drift:Enabled</c> is set: a deployment that wants a model's behaviour governed
    /// uses an agent node of Prism-Agents.
    /// </summary>
    public WorkflowHostBuilder AddBuiltInMiddleware()
    {
        Services.AddSingleton<IWorkflowMiddleware, OpenTelemetryWorkflowMiddleware>();
        Services.AddSingleton<IExecutorMiddleware, OpenTelemetryExecutorMiddleware>();
        Services.AddSingleton<IExecutorMiddleware>(sp => ActivatorUtilities.CreateInstance<RequestResponseLoggingMiddleware>(
            sp, sp.GetRequiredService<IOptions<WorkflowHostOptions>>().Value.Logging));

        Services.TryAddSingleton<IDriftBaselineStore>(_ => new InMemoryDriftBaselineStore());
        Services.TryAddSingleton<IDriftAlertSink, CollectingDriftAlertSink>();
        Services.AddSingleton<IExecutorMiddleware>(sp => new LlmDriftMiddleware(
            sp.GetRequiredService<IDriftBaselineStore>(),
            sp.GetRequiredService<IDriftAlertSink>(),
            sp.GetRequiredService<IOptions<WorkflowHostOptions>>().Value.Drift,
            sp.GetService<ILogger<LlmDriftMiddleware>>(),
            clock: sp.GetRequiredService<TimeProvider>())
        {
            Enabled = sp.GetRequiredService<IOptions<WorkflowHostOptions>>().Value.Drift.Enabled
        });

        return this;
    }

    /// <summary>Runs the dispatcher, the expiry sweepers and the broker router in this process.</summary>
    public WorkflowHostBuilder AddBackgroundServices() => AddBackgroundServices(_ => { });

    /// <summary>
    /// Runs the background services <paramref name="select"/> leaves switched on. Every one is on
    /// unless switched off, so <c>AddBackgroundServices(s =&gt; s.Retention = false)</c> is everything
    /// but retention.
    /// </summary>
    /// <remarks>
    /// For a deployment that gives its processes roles: claiming and running instances on one kind
    /// of process, sweeping on another, and neither on the processes that only serve the API. A
    /// service switched off here is not registered at all, so it costs nothing and holds nothing.
    /// Starts are accepted whatever is switched off; without the dispatcher an instance waits for a
    /// process that runs one, or for <see cref="StartInstanceRequest.ClaimImmediately"/>.
    /// </remarks>
    public WorkflowHostBuilder AddBackgroundServices(Action<BackgroundServiceSelection> select)
    {
        ArgumentNullException.ThrowIfNull(select);
        var selection = new BackgroundServiceSelection();
        select(selection);

        if (selection.Dispatcher)
        {
            // The drain belongs with the dispatcher: it stops claiming and hands back the leases
            // this process holds, and a process that claims nothing holds none.
            Services.TryAddSingleton<LeaseManager>();
            Services.AddHostedService(sp => sp.GetRequiredService<DispatcherService>());
            Services.TryAddSingleton<DrainService>();
            Services.AddHostedService(sp => sp.GetRequiredService<DrainService>());
        }

        if (selection.ApprovalExpiry)
        {
            Services.AddHostedService<ExpirySweeperService>();
        }

        if (selection.DomainEvents)
        {
            Services.TryAddSingleton<DomainEventDispatcher>();
            Services.AddHostedService(sp => sp.GetRequiredService<DomainEventDispatcher>());
        }

        if (selection.DomainEventWaits)
        {
            Services.AddHostedService<DomainEventWaitSweeper>();
        }

        if (selection.Retention)
        {
            Services.AddHostedService<RetentionService>();
        }

        return this;
    }
}

/// <summary>Which background services <see cref="WorkflowHostBuilder.AddBackgroundServices(Action{BackgroundServiceSelection})"/> runs.</summary>
public sealed class BackgroundServiceSelection
{
    /// <summary>Claims instances and runs them, and drains this process's leases on shutdown.</summary>
    public bool Dispatcher { get; set; } = true;

    /// <summary>Applies approval expiry policy.</summary>
    public bool ApprovalExpiry { get; set; } = true;

    /// <summary>Delivers domain events to the workflows that start or wake on them.</summary>
    public bool DomainEvents { get; set; } = true;

    /// <summary>Expires domain-event waits that ran past their time.</summary>
    public bool DomainEventWaits { get; set; } = true;

    /// <summary>Prunes instances, checkpoints and audit entries past their retention.</summary>
    public bool Retention { get; set; } = true;

    /// <summary>Every service off: a starting point for a process that runs one or two.</summary>
    public BackgroundServiceSelection None()
    {
        Dispatcher = ApprovalExpiry = DomainEvents = DomainEventWaits = Retention = false;
        return this;
    }
}

public static class HostBuilderExtensions
{
    /// <summary>
    /// Registers the host with in-memory persistence. Every store is behind an interface, so a
    /// relational implementation substitutes without touching the runtime.
    /// </summary>
    public static WorkflowHostBuilder AddWorkflowHost(
        this IServiceCollection services, IConfiguration? configuration = null, Action<WorkflowHostOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        if (configuration is not null)
        {
            // The old section first, the new one over it: a key set in both takes the new value.
            IConfigurationSection legacy = configuration.GetSection(WorkflowHostOptions.LegacySectionName);
            if (legacy.Exists())
            {
                services.Configure<WorkflowHostOptions>(legacy);
            }

            services.Configure<WorkflowHostOptions>(configuration.GetSection(WorkflowHostOptions.SectionName));
            services.AddSingleton(new LegacyConfigurationKeys(LegacyConfigurationKeys.Find(configuration)));
            services.AddHostedService<LegacyConfigurationReporter>();
        }
        if (configure is not null)
        {
            services.Configure(configure);
        }
        services.AddOptions<WorkflowHostOptions>()
            .Validate(
                o => o.Checkpoint.Cadence == CheckpointCadence.SuperStep,
                "Checkpoint:Cadence must be SuperStep: parking, resumption and the yield at a superstep boundary need a checkpoint per superstep.")
            .Validate(
                o => o.MaxConcurrentInstancesPerTenant is null or > 0,
                "MaxConcurrentInstancesPerTenant must be positive when set.")
            .ValidateOnStart();

        services.TryAddSingleton(TimeProvider.System);

        // Stores
        services.TryAddSingleton<InMemoryInstanceStore>();
        services.TryAddSingleton<IInstanceStore>(sp => sp.GetRequiredService<InMemoryInstanceStore>());
        services.TryAddSingleton<IEventStore, InMemoryEventStore>();
        services.TryAddSingleton<ILogStore, InMemoryLogStore>();
        services.TryAddSingleton<IApprovalStore, InMemoryApprovalStore>();
        services.TryAddSingleton<IExternalRequestStore, InMemoryExternalRequestStore>();
        services.TryAddSingleton<IGatePolicyStore, InMemoryGatePolicyStore>();
        services.TryAddSingleton<IAuditStore, InMemoryAuditStore>();
        services.TryAddSingleton<IAuditRecordStore, InMemoryAuditRecordStore>();
        services.TryAddSingleton<IBlobStore, InMemoryBlobStore>();
        services.TryAddSingleton<IDomainEventSubscriptionStore, InMemoryDomainEventSubscriptionStore>();

        services.TryAddSingleton(sp => new OverflowCheckpointStore(
            sp.GetRequiredService<IBlobStore>(),
            sp.GetRequiredService<IOptions<WorkflowHostOptions>>().Value.Checkpoint.InlineThresholdBytes,
            sp.GetRequiredService<TimeProvider>()));
        services.TryAddSingleton<ICheckpointStore<JsonElement>>(sp => sp.GetRequiredService<OverflowCheckpointStore>());
        services.TryAddSingleton<ICheckpointMaintenance>(sp => sp.GetRequiredService<OverflowCheckpointStore>());
        services.TryAddSingleton<ICheckpointDescriber, CheckpointDescriber>();

        // Events
        services.TryAddSingleton<NotificationSequencer>();
        services.TryAddSingleton<IRedactionPolicy>(_ => RedactionPolicy.Default);
        services.TryAddSingleton<INotificationSink>(sp => new DirectNotificationSink(
            sp.GetRequiredService<IEventStore>(),
            sp.GetService<INotificationBus>(),
            sp.GetRequiredService<IRedactionPolicy>()));

        // Caching, as one substitution. The adapter supplies every cache-shaped capability — the
        // general store and the SSE backplane — so registering Prism.Workflows.Cache.Redis (or
        // Memcached, or anything else) moves all of them together. In-memory by default, which is
        // correct for a single replica and needs no infrastructure at all.
        services.TryAddSingleton<InMemoryNotificationBus>();
        services.TryAddSingleton<ICacheAdapter>(sp => new InMemoryCacheAdapter(
            sp.GetRequiredService<InMemoryNotificationBus>(),
            sp.GetRequiredService<TimeProvider>()));

        // Both derive from the adapter rather than being registered independently, which is what
        // stops a deployment caching in one technology while streaming through another.
        services.TryAddSingleton<INotificationBus>(sp => sp.GetRequiredService<ICacheAdapter>().NotificationBackplane);
        services.TryAddSingleton<ICacheStore>(sp => sp.GetRequiredService<ICacheAdapter>().Store);

        // Messaging, as one substitution — the mirror of caching above. The adapter supplies every
        // messaging capability, so registering Prism.Workflows.Messaging.RabbitMQ (or AWS, or
        // anything else) moves domain events and control signalling together. In-process by
        // default, which is correct for a single service.
        services.TryAddSingleton<InProcessDomainEventBroker>(sp => new InProcessDomainEventBroker(
            sp.GetService<ILogger<InProcessDomainEventBroker>>(),
            sp.GetRequiredService<TimeProvider>()));

        services.TryAddSingleton<IMessagingAdapter>(sp => new InProcessMessagingAdapter(
            sp.GetRequiredService<InProcessDomainEventBroker>(),
            sp.GetService<ILoggerFactory>(),
            sp.GetRequiredService<TimeProvider>()));

        services.TryAddSingleton<IDomainEventBroker>(sp => sp.GetRequiredService<IMessagingAdapter>().DomainEventBroker);
        services.TryAddSingleton<IControlChannel>(sp => sp.GetRequiredService<IMessagingAdapter>().ControlChannel);

        // Token prices, bound from Prism:Workflow:Llm:Pricing:<model>. Obsolete: Prism Gateway prices
        // model calls, and the model node reads its cost from the gateway's usage. Consulted only on
        // the resolver path, until the next major version removes both.
#pragma warning disable CS0618
        services.TryAddSingleton<IModelPricing>(_ => new ModelPricing(
            LegacyConfigurationKeys.PricingSection(configuration)?.GetChildren().ToDictionary(
                section => section.Key,
                section => new ModelPrice(
                    section.GetValue<decimal>("InputPerMillion"),
                    section.GetValue<decimal>("OutputPerMillion")),
                StringComparer.OrdinalIgnoreCase)));
#pragma warning restore CS0618

        // Where the model node takes its client from: checked at start-up (FL-6).
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, ModelNodeStartupCheck>(sp => new ModelNodeStartupCheck(
            sp, configuration ?? sp.GetService<IConfiguration>(), sp.GetService<ILogger<ModelNodeStartupCheck>>())));

        // Runtime
        services.TryAddSingleton<IWorkflowRegistry>(sp =>
        {
            var registry = new WorkflowRegistry(
                sp.GetServices<IWorkflowDefinition>(),
                sp.GetServices<IWorkflowDefinitionSource>(),
                sp.GetRequiredService<IOptions<WorkflowHostOptions>>().Value.Registry);

            // A workflow declaring a notification name it could never legally emit should fail
            // startup, not surprise someone in production. Sourced definitions get the same check
            // from the registry as each one arrives.
            foreach (WorkflowDescriptor descriptor in registry.All)
            {
                if (descriptor.Definition is INotifyingWorkflow notifying)
                {
                    notifying.Notifications.Validate(descriptor.Name);
                }
            }

            return registry;
        });
        services.TryAddSingleton<IWorkflowInspector>(sp => new WorkflowInspector(sp));
        services.TryAddSingleton<IGateConfigurationService>(sp => new GateConfigurationService(
            sp.GetRequiredService<IWorkflowRegistry>(),
            sp.GetRequiredService<IWorkflowInspector>(),
            sp.GetRequiredService<IGatePolicyStore>(),
            sp.GetService<IAuditStore>(),
            sp.GetRequiredService<TimeProvider>(),
            sp.GetRequiredService<IOptions<WorkflowHostOptions>>().Value.Approvals));
        services.TryAddSingleton(sp => new MiddlewarePipelineFactory(
            sp.GetServices<IExecutorMiddleware>(), sp.GetServices<IWorkflowMiddleware>()));
        services.TryAddSingleton<IApprovalService>(sp => new ApprovalCoordinator(
            sp.GetRequiredService<IApprovalStore>(),
            sp.GetRequiredService<IInstanceStore>(),
            sp.GetRequiredService<INotificationSink>(),
            sp.GetRequiredService<NotificationSequencer>(),
            sp.GetService<IAuditStore>(),
            sp.GetRequiredService<TimeProvider>(),
            sp.GetService<IEventStore>(),
            sp.GetRequiredService<IOptions<WorkflowHostOptions>>().Value.Approvals,
            sp.GetService<ILogger<ApprovalCoordinator>>()));
        services.TryAddSingleton<IApprovalCoordinator>(sp => sp.GetRequiredService<IApprovalService>());
        services.TryAddSingleton<IInstanceControl, InstanceControlService>();
        services.TryAddSingleton<IWorkflowRunnerFactory, WorkflowRunnerFactory>();
        services.TryAddSingleton<IInstanceLauncher, InstanceLauncher>();
        services.TryAddSingleton<IInstanceEraser, InstanceEraser>();
        services.TryAddSingleton<IHostMutex, InProcessHostMutex>();

        services.TryAddSingleton(sp =>
        {
            WorkflowHostOptions options = sp.GetRequiredService<IOptions<WorkflowHostOptions>>().Value;
            return new ConcurrencyLimiter(options.MaxConcurrentInstances, options.PerWorkflowConcurrency);
        });
        services.TryAddSingleton<DispatcherService>();

        return new WorkflowHostBuilder(services);
    }
}

internal sealed class CheckpointDescriber : ICheckpointDescriber
{
    private readonly OverflowCheckpointStore _store;

    public CheckpointDescriber(OverflowCheckpointStore store) => _store = store;

    public bool Exists(string sessionId, string checkpointId)
        => _store.Describe(sessionId).Any(c => c.CheckpointId == checkpointId);

    public IReadOnlyList<(string CheckpointId, int SizeBytes, DateTimeOffset CommittedAt)> Describe(string sessionId)
        => _store.Describe(sessionId)
            .Select(c => (c.CheckpointId, c.SizeBytes, c.CommittedAt))
            .ToArray();
}

internal sealed class WorkflowRunnerFactory : IWorkflowRunnerFactory
{
    private readonly IServiceProvider _services;
    private CachingGatePolicyStore? _cached;

    public WorkflowRunnerFactory(IServiceProvider services) => _services = services;

    /// <summary>
    /// The policy store as runs read it: cached for <c>Approvals:PolicyCacheSeconds</c>, so a run does
    /// not query the store for every gated delivery. Zero reads the store every time.
    /// </summary>
    private IGatePolicyStore CachedGatePolicies()
    {
        IGatePolicyStore store = _services.GetRequiredService<IGatePolicyStore>();
        int seconds = _services.GetRequiredService<IOptions<WorkflowHostOptions>>().Value.Approvals.PolicyCacheSeconds;
        if (seconds <= 0)
        {
            return store;
        }

        return _cached ??= new CachingGatePolicyStore(store, TimeSpan.FromSeconds(seconds), _services.GetRequiredService<TimeProvider>());
    }

    public WorkflowRunner Create(WorkflowInstance instance) => new(new WorkflowRunnerDependencies
    {
        Registry = _services.GetRequiredService<IWorkflowRegistry>(),
        Instances = _services.GetRequiredService<IInstanceStore>(),
        Events = _services.GetRequiredService<INotificationSink>(),
        Sequencer = _services.GetRequiredService<NotificationSequencer>(),
        Pipelines = _services.GetRequiredService<MiddlewarePipelineFactory>(),
        Checkpoints = _services.GetRequiredService<ICheckpointStore<JsonElement>>(),
        Approvals = _services.GetRequiredService<IApprovalStore>(),
        ApprovalService = _services.GetRequiredService<IApprovalService>(),
        ExternalRequests = _services.GetService<IExternalRequestStore>(),
        GatePolicies = CachedGatePolicies(),
        Audit = _services.GetRequiredService<IAuditStore>(),
        AuditRecords = _services.GetRequiredService<IAuditRecordStore>(),
        EventSubscriptions = _services.GetService<IDomainEventSubscriptionStore>(),
        Logs = _services.GetRequiredService<ILogStore>(),
        Services = _services,
        Options = _services.GetRequiredService<IOptions<WorkflowHostOptions>>().Value,
        Clock = _services.GetRequiredService<TimeProvider>(),
        Logger = _services.GetRequiredService<ILoggerFactory>().CreateLogger<WorkflowRunner>()
    });
}
