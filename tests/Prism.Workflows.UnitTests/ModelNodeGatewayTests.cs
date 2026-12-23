using System.Text.Json;
using FluentAssertions;
using Microsoft.Extensions.AI;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Prism.Gateway;
using Prism.Gateway.Testing;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Abstractions.Middleware;
using Prism.Workflows.Api;
using Prism.Workflows.Core;
using Prism.Workflows.Dsl.Hosting;
using Prism.Workflows.Dsl.Interpretation;
using Prism.Workflows.Executors;
using Prism.Workflows.Middlewares;
using Xunit;

namespace Prism.Workflows.UnitTests;

/// <summary>
/// The model node on Prism Gateway (FL-6, W7.1): the request it makes, the usage it reports, and how
/// a refusal of the gateway ends the node.
/// </summary>
public sealed class LlmExecutorGatewayTests : IAsyncLifetime
{
    private const string Tenant = "tenant-a";
    private GatewayTestHost _gateway = null!;
    private readonly RecordingGateway _recording = new();

    public async Task InitializeAsync()
    {
        _gateway = await GatewayTestHost.Create()
            .WithTenant(Tenant)
            .WithModel("m1", ScriptedResponse.WithText("approved", inputTokens: 120, outputTokens: 8) with { Repeat = true })
            .WithPrices("scripted/m1", inputPerMillion: 3m, outputPerMillion: 15m)
            .BuildAsync();
        _recording.Inner = _gateway.Gateway;
    }

    public async Task DisposeAsync() => await _gateway.DisposeAsync();

    private sealed record Document(string Text);

    private LlmExecutor Node(LlmOptions? options = null, string? tenant = Tenant, CapturingNotifier? notify = null)
    {
        var node = new LlmExecutor("classify", options ?? Options(), _recording);
        node.Runtime = new HostExecutorRuntime
        {
            InstanceId = "inst-1",
            TenantId = tenant,
            Descriptor = new ExecutorDescriptor("classify", typeof(LlmExecutor), "orders", "2.0.0", ExecutionMode.Autonomous),
            Notify = notify,
            SuperstepAccessor = () => 3
        };
        return node;
    }

    private static LlmOptions Options(string model = "scripted/m1") => new()
    {
        Model = model,
        SystemPrompt = "You classify.",
        UserTemplate = "Classify: {{ Text }}"
    };

    [Fact]
    public async Task The_request_carries_the_tenant_the_feature_and_the_instance_and_node_as_tags()
    {
        await Node().HandleAsync(new Document("an invoice"), new FakeWorkflowContext(), default);

        ModelRequest request = _recording.Requests.Should().ContainSingle().Subject;
        request.Tenant.Should().Be(Tenant);
        request.Target.Should().Be(new ModelTarget.Model(new ModelRef("scripted", "m1")));
        request.Use.Feature.Should().Be(LlmExecutor.GatewayFeature).And.Be("workflow.node");
        request.Use.Lane.Should().Be(ModelLane.Background, "a durable node that streams nothing has no one waiting on it");
        request.Use.Tags.ResourceId.Should().Be("inst-1");
        request.Use.Tags.Step.Should().Be(3);
        request.Use.Tags.Extra.Should().Contain(new KeyValuePair<string, string>(LlmExecutor.InstanceTag, "inst-1"))
            .And.Contain(new KeyValuePair<string, string>(LlmExecutor.NodeTag, "classify"))
            .And.Contain(new KeyValuePair<string, string>(LlmExecutor.WorkflowTag, "orders"))
            .And.Contain(new KeyValuePair<string, string>(LlmExecutor.WorkflowVersionTag, "2.0.0"));
        request.Use.Tags.Validate().Should().BeNull();
    }

    [Fact]
    public async Task The_call_is_in_the_gateways_ledger_with_its_instance_as_a_tag()
    {
        await Node().HandleAsync(new Document("an invoice"), new FakeWorkflowContext(), default);
        await _gateway.FlushAsync();

        // Found in the ledger by the instance's tag, as an operator would look up one instance's calls.
        var byInstance = new Prism.Gateway.Usage.UsageFilter
        {
            From = DateTimeOffset.MinValue,
            To = DateTimeOffset.MaxValue,
            Feature = LlmExecutor.GatewayFeature,
            Tags = new ModelCallTags { Extra = new Dictionary<string, string> { [LlmExecutor.InstanceTag] = "inst-1" } }
        };
        Prism.Gateway.Usage.UsagePage page = await _gateway.Ledger.QueryAsync(Tenant, new Prism.Gateway.Usage.UsageQuery(byInstance), default);

        Prism.Gateway.Usage.UsageRecord record = page.Records.Should().ContainSingle().Subject;
        record.Tenant.Should().Be(Tenant);
        record.Feature.Should().Be("workflow.node");
        record.Tags.ResourceId.Should().Be("inst-1");
        record.Tags.Extra[LlmExecutor.InstanceTag].Should().Be("inst-1");
        record.Tags.Extra[LlmExecutor.NodeTag].Should().Be("classify");
    }

    [Fact]
    public async Task The_result_and_the_completion_event_carry_the_gateways_usage_and_cost()
    {
        var notify = new CapturingNotifier();

        LlmResult result = await Node(notify: notify).HandleAsync(new Document("an invoice"), new FakeWorkflowContext(), default);

        // 120 input tokens at 3 and 8 output tokens at 15 per million, priced by the gateway.
        decimal expected = (120 * 3m + 8 * 15m) / 1_000_000m;
        result.UsageSource.Should().Be(LlmUsageSources.Gateway);
        result.InputTokens.Should().Be(120);
        result.OutputTokens.Should().Be(8);
        result.ModelId.Should().Be("scripted/m1");
        result.Cost.Should().Be(expected);
        result.Text.Should().Be("approved");

        (string type, JsonElement payload) = notify.Reserved.Should().ContainSingle().Subject;
        type.Should().Be(WorkflowEventTypes.LlmCompleted);
        payload.GetProperty("usageSource").GetString().Should().Be("gateway");
        payload.GetProperty("inputTokens").GetInt64().Should().Be(120);
        payload.GetProperty("outputTokens").GetInt64().Should().Be(8);
        payload.GetProperty("cost").GetDecimal().Should().Be(expected);
        payload.GetProperty("model").GetString().Should().Be("scripted/m1");
    }

    [Fact]
    public async Task A_streamed_call_reads_the_usage_from_the_last_update()
    {
        LlmOptions options = Options();
        options.StreamDeltas = true;
        var context = new FakeWorkflowContext();

        LlmExecutor node = Node(options);
        LlmResult result = await node.HandleAsync(new Document("x"), context, default);

        result.Text.Should().Be("approved");
        result.UsageSource.Should().Be(LlmUsageSources.Gateway);
        result.InputTokens.Should().Be(120);
        context.Events.OfType<LlmDeltaWorkflowEvent>().Should().NotBeEmpty();
        _recording.Requests.Single().Use.Lane.Should().Be(ModelLane.Interactive, "someone watches a streamed node");
    }

    [Fact]
    public async Task An_instance_with_no_tenant_calls_as_the_gateways_default_tenant()
    {
        await Node(tenant: null).HandleAsync(new Document("x"), new FakeWorkflowContext(), default);

        _recording.Requests.Single().Tenant.Should().Be(GatewayTenants.Default);
    }

    [Fact]
    public async Task A_tenant_the_gateway_cannot_accept_dead_stops_the_node_with_a_code()
    {
        Func<Task> act = async () => await Node(tenant: "tenant with spaces").HandleAsync(new Document("x"), new FakeWorkflowContext(), default);

        WorkflowDeadStopException thrown = (await act.Should().ThrowAsync<WorkflowDeadStopException>()).Which;
        thrown.Code.Should().Be(GatewayErrorCodes.Configuration);
        _recording.Requests.Should().BeEmpty();
    }

    [Fact]
    public async Task A_quota_refusal_of_the_gateway_fails_the_node_with_its_code()
    {
        await using GatewayTestHost limited = await GatewayTestHost.Create()
            .WithTenant(Tenant)
            .WithModel("m1", ScriptedResponse.WithText("approved", inputTokens: 120, outputTokens: 8) with { Repeat = true })
            .WithQuota(Tenant, new TenantQuotas { TokensPerDay = 100 })
            .BuildAsync();
        _recording.Inner = limited.Gateway;

        // The first call spends more than the day's quota; the next is refused before any provider is called.
        await Node().HandleAsync(new Document("x"), new FakeWorkflowContext(), default);
        await limited.FlushAsync();

        Func<Task> act = async () => await Node().HandleAsync(new Document("x"), new FakeWorkflowContext(), default);

        QuotaExceededException refusal = (await act.Should().ThrowAsync<QuotaExceededException>()).Which;
        refusal.Code.Should().Be("quota.exceeded");
        DefaultFailureClassifier.Instance.Classify(WorkflowFailure.Create("classify", refusal))
            .Should().Be(FailureDisposition.DeadStop, "a spent quota resets at a period boundary that no run backoff reaches");
    }

    [Theory]
    [InlineData("openai/gpt-5", "openai", "gpt-5")]
    [InlineData("ollama/library/llama3:8b", "ollama", "library/llama3:8b")]
    public void A_model_name_with_a_slash_is_a_model_reference(string name, string connection, string model)
        => LlmExecutor.TargetOf(name).Should().Be(new ModelTarget.Model(new ModelRef(connection, model)));

    [Theory]
    [InlineData("support-chat")]
    [InlineData(" support-chat ")]
    public void A_model_name_without_a_slash_is_a_route(string name)
        => LlmExecutor.TargetOf(name).Should().Be(new ModelTarget.Route("support-chat"));

    [Fact]
    public async Task A_route_name_reaches_the_gateway_as_a_route()
    {
        Func<Task> act = async () => await Node(Options("no-such-route")).HandleAsync(new Document("x"), new FakeWorkflowContext(), default);

        // The gateway resolves routes: one it does not know is its refusal, with its code, not the node's.
        ModelException refusal = (await act.Should().ThrowAsync<ModelException>()).Which;
        refusal.Code.Should().Be(GatewayErrorCodes.RouteUnknown);
        _recording.Requests.Single().Target.Should().Be(new ModelTarget.Route("no-such-route"));
        DefaultFailureClassifier.Instance.Classify(WorkflowFailure.Create("classify", refusal))
            .Should().Be(FailureDisposition.DeadStop);
    }

    [Fact]
    public void A_retryable_refusal_of_the_gateway_is_retried()
        => DefaultFailureClassifier.Instance.Classify(WorkflowFailure.Create("classify", new ModelThrottledException("busy")))
            .Should().Be(FailureDisposition.Retry);

    [Fact]
    public void The_gateway_constructor_refuses_a_null_gateway()
        => FluentActions.Invoking(() => new LlmExecutor("x", Options(), (IModelGateway)null!))
            .Should().Throw<ArgumentNullException>();

    /// <summary>A gateway that records each request before passing it on.</summary>
    internal sealed class RecordingGateway : IModelGateway
    {
        public IModelGateway Inner { get; set; } = null!;
        public List<ModelRequest> Requests { get; } = [];

        public ValueTask<IChatClient> GetChatClientAsync(ModelRequest request, CancellationToken ct)
        {
            Requests.Add(request);
            return Inner.GetChatClientAsync(request, ct);
        }

        public ValueTask<IEmbeddingGenerator<string, Embedding<float>>> GetEmbeddingGeneratorAsync(ModelRequest request, CancellationToken ct)
            => Inner.GetEmbeddingGeneratorAsync(request, ct);

        public ValueTask<IReranker> GetRerankerAsync(ModelRequest request, CancellationToken ct)
            => Inner.GetRerankerAsync(request, ct);
    }

    internal sealed class CapturingNotifier : INodeNotifier
    {
        public List<(string Type, JsonElement Payload)> Reserved { get; } = [];

        public ValueTask NotifyAsync(string name, object payload, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public ValueTask EmitReservedAsync(string eventType, object payload, bool transient, CancellationToken cancellationToken)
        {
            Reserved.Add((eventType, JsonSerializer.SerializeToElement(payload)));
            return ValueTask.CompletedTask;
        }
    }
}

/// <summary>
/// The node's own pricing and drift, frozen (FL-6, W7.2), and the start-up check of where the node
/// takes its client from (W7.1).
/// </summary>
public sealed class PricingFreezeTests
{
    private const string DocumentWithModelNode = """
    {
      "dsl": "prism.workflow/1.0",
      "name": "classify-doc",
      "version": "1.0.0",
      "start": "classify",
      "output": ["classify"],
      "nodes": [ { "id": "classify", "kind": "llm", "model": "scripted/m1", "prompt": "Classify." } ],
      "edges": []
    }
    """;

    [Fact]
    public async Task On_the_gateway_path_the_nodes_own_pricing_is_not_consulted()
    {
        await using GatewayTestHost gateway = await GatewayTestHost.Create()
            .WithTenant("default")
            .WithModel("m1", ScriptedResponse.WithText("ok") with { Repeat = true })
            .BuildAsync();

        var pricing = new CountingPricing();
        var services = new ServiceCollection()
            .AddSingleton(gateway.Gateway)
#pragma warning disable CS0618 // the obsolete price table is what this proves unused
            .AddSingleton<IModelPricing>(pricing)
#pragma warning restore CS0618
            .AddSingleton<IChatClient>(new ThrowingChatClient())
            .BuildServiceProvider();

        LlmExecutor node = DslBuiltInNodes.CreateLlmExecutor("classify", new LlmOptions { Model = "scripted/m1", UserTemplate = "x" }, services);
        node.UsesGateway.Should().BeTrue("the gateway wins over a registered client and the price table");

        LlmResult result = await node.HandleAsync("input", new FakeWorkflowContext(), default);

        result.UsageSource.Should().Be(LlmUsageSources.Gateway);
        pricing.Calls.Should().Be(0);
    }

    [Fact]
    public async Task On_the_resolver_path_the_price_table_still_prices_the_call()
    {
        var pricing = new CountingPricing();
        var services = new ServiceCollection()
#pragma warning disable CS0618
            .AddSingleton<IModelPricing>(pricing)
#pragma warning restore CS0618
            .AddSingleton<IChatClient>(new FixedChatClient())
            .BuildServiceProvider();

        LlmExecutor node = DslBuiltInNodes.CreateLlmExecutor("classify", new LlmOptions { Model = "m", UserTemplate = "x" }, services);
        node.UsesGateway.Should().BeFalse();

        LlmResult result = await node.HandleAsync("input", new FakeWorkflowContext(), default);

        result.UsageSource.Should().Be(LlmUsageSources.Response);
        pricing.Calls.Should().Be(1);
        result.CostUsd.Should().Be(1m);
    }

    [Fact]
    public void With_no_model_service_a_document_node_names_the_fix()
    {
        Action act = () => DslBuiltInNodes.CreateLlmExecutor("classify", new LlmOptions { Model = "m", UserTemplate = "x" }, new ServiceCollection().BuildServiceProvider());

        act.Should().Throw<DslInterpretationException>().WithMessage("*classify*AddPrismGateway*");
    }

    [Fact]
    public async Task With_neither_a_gateway_nor_a_resolver_the_start_fails_with_the_fix()
    {
        (ServiceProvider provider, _) = Compose(_ => { });
        await using (provider)
        {
            Func<Task> start = () => provider.GetServices<IHostedService>().OfType<ModelNodeStartupCheck>().Single().StartAsync(default);

            await start.Should().ThrowAsync<InvalidOperationException>().WithMessage("*classify-doc/classify*AddPrismGateway*");
        }
    }

    [Fact]
    public async Task With_a_gateway_the_start_succeeds_without_a_warning()
    {
        await using GatewayTestHost gateway = await GatewayTestHost.Create().BuildAsync();
        (ServiceProvider provider, CollectingLoggerProvider logs) = Compose(services => services.AddSingleton(gateway.Gateway));
        await using (provider)
        {
            await provider.GetServices<IHostedService>().OfType<ModelNodeStartupCheck>().Single().StartAsync(default);

            logs.Warnings.Should().BeEmpty();
        }
    }

    [Fact]
    public async Task A_registered_chat_client_still_starts_with_a_warning()
    {
        (ServiceProvider provider, CollectingLoggerProvider logs) = Compose(services => services.AddSingleton<IChatClient>(new FixedChatClient()));
        await using (provider)
        {
            await provider.GetServices<IHostedService>().OfType<ModelNodeStartupCheck>().Single().StartAsync(default);

            logs.Warnings.Should().ContainSingle().Which.Should().Contain("obsolete").And.Contain("AddPrismGateway");
        }
    }

    [Fact]
    public async Task A_configuration_with_pricing_still_starts_with_a_warning()
    {
        await using GatewayTestHost gateway = await GatewayTestHost.Create().BuildAsync();
        (ServiceProvider provider, CollectingLoggerProvider logs) = Compose(
            services => services.AddSingleton(gateway.Gateway),
            new Dictionary<string, string?> { ["Prism:Workflow:Llm:Pricing:gpt:InputPerMillion"] = "1" });
        await using (provider)
        {
            await provider.GetServices<IHostedService>().OfType<ModelNodeStartupCheck>().Single().StartAsync(default);

            logs.Warnings.Should().ContainSingle().Which.Should().Contain("Prism:Workflow:Llm:Pricing").And.Contain("not consulted");
        }
    }

    [Fact]
    public async Task Drift_monitoring_is_off_unless_switched_on()
    {
        var descriptor = new ExecutorDescriptor("classify", typeof(LlmExecutor), "wf", "1.0.0", ExecutionMode.Autonomous);

        await using (ServiceProvider off = BuiltInMiddleware(new Dictionary<string, string?>()))
        {
            off.GetServices<IExecutorMiddleware>().OfType<LlmDriftMiddleware>().Single().AppliesTo(descriptor).Should().BeFalse();
        }

        await using (ServiceProvider on = BuiltInMiddleware(new Dictionary<string, string?> { ["Prism:Workflow:Drift:Enabled"] = "true" }))
        {
            on.GetServices<IExecutorMiddleware>().OfType<LlmDriftMiddleware>().Single().AppliesTo(descriptor).Should().BeTrue();
        }
    }

    private static ServiceProvider BuiltInMiddleware(Dictionary<string, string?> settings)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddWorkflowHost(new ConfigurationBuilder().AddInMemoryCollection(settings).Build()).AddBuiltInMiddleware();
        return services.BuildServiceProvider();
    }

    private static (ServiceProvider Provider, CollectingLoggerProvider Logs) Compose(
        Action<IServiceCollection> register, Dictionary<string, string?>? settings = null)
    {
        var logs = new CollectingLoggerProvider();
        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(logs));
        IConfiguration configuration = new ConfigurationBuilder().AddInMemoryCollection(settings ?? []).Build();
        services.AddWorkflowHost(configuration).AddDslWorkflowText(DocumentWithModelNode, "classify-doc");
        register(services);
        return (services.BuildServiceProvider(), logs);
    }

#pragma warning disable CS0618
    private sealed class CountingPricing : IModelPricing
#pragma warning restore CS0618
    {
        public int Calls { get; private set; }

        public decimal? CostOf(string modelId, long inputTokens, long outputTokens)
        {
            Calls++;
            return 1m;
        }
    }

    private sealed class FixedChatClient : IChatClient
    {
        public Task<ChatResponse> GetResponseAsync(IEnumerable<ChatMessage> messages, ChatOptions? options = null, CancellationToken cancellationToken = default)
            => Task.FromResult(new ChatResponse(new ChatMessage(ChatRole.Assistant, "ok"))
            {
                Usage = new UsageDetails { InputTokenCount = 1, OutputTokenCount = 1 }
            });

        public IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseAsync(IEnumerable<ChatMessage> messages, ChatOptions? options = null, CancellationToken cancellationToken = default)
            => throw new NotSupportedException();

        public object? GetService(Type serviceType, object? serviceKey = null) => null;

        public void Dispose() { }
    }

    private sealed class ThrowingChatClient : IChatClient
    {
        public Task<ChatResponse> GetResponseAsync(IEnumerable<ChatMessage> messages, ChatOptions? options = null, CancellationToken cancellationToken = default)
            => throw new InvalidOperationException("The registered client must not be used when a gateway is registered.");

        public IAsyncEnumerable<ChatResponseUpdate> GetStreamingResponseAsync(IEnumerable<ChatMessage> messages, ChatOptions? options = null, CancellationToken cancellationToken = default)
            => throw new InvalidOperationException("The registered client must not be used when a gateway is registered.");

        public object? GetService(Type serviceType, object? serviceKey = null) => null;

        public void Dispose() { }
    }

    internal sealed class CollectingLoggerProvider : ILoggerProvider
    {
        private readonly List<string> _warnings = [];

        public IReadOnlyList<string> Warnings
        {
            get { lock (_warnings) { return [.. _warnings]; } }
        }

        public ILogger CreateLogger(string categoryName) => new Logger(this, categoryName);

        public void Dispose() { }

        private sealed class Logger(CollectingLoggerProvider owner, string category) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                if (logLevel == LogLevel.Warning && category.Contains(nameof(ModelNodeStartupCheck), StringComparison.Ordinal))
                {
                    lock (owner._warnings) { owner._warnings.Add(formatter(state, exception)); }
                }
            }
        }
    }
}
