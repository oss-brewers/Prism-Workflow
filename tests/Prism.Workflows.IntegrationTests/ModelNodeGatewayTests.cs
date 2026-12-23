using System.Net.Http.Json;
using System.Reflection;
using System.Reflection.Emit;
using System.Text.Json;
using FluentAssertions;
using Microsoft.Extensions.AI;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Prism.Gateway;
using Prism.Gateway.Testing;
using Prism.Gateway.Usage;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;
using Prism.Workflows.Dsl.Hosting;
using Prism.Workflows.Dsl.Interpretation;
using Prism.Workflows.Executors;
using Prism.Workflows.Service;
using Xunit;

namespace Prism.Workflows.IntegrationTests;

/// <summary>
/// The host of the document tests, with Prism Gateway registered beside the stub client every
/// document fixture registers: the gateway must win (FL-6).
/// </summary>
public sealed class GatewayDslHostFixture : DslHostFixture
{
    public const string Workflow = "dsl-gateway-classify";
    public const string Tenant = "t-gw";
    public const string LimitedTenant = "t-quota";

    private const string Document = """
    {
      "dsl": "prism.workflow/1.0",
      "name": "dsl-gateway-classify",
      "version": "1.0.0",
      "start": "classify",
      "output": ["classify"],
      "nodes": [
        { "id": "classify", "kind": "llm", "model": "scripted/m1",
          "prompt": "Classify order {{ $ctx.orderId }}.", "emitCompletion": true }
      ],
      "edges": []
    }
    """;

    public GatewayDslHostFixture()
    {
        Gateway = GatewayTestHost.Create()
            .WithTenant(Tenant)
            .WithModel("m1", ScriptedResponse.WithText("band-a", inputTokens: 120, outputTokens: 8) with { Repeat = true })
            .WithPrices("scripted/m1", inputPerMillion: 3m, outputPerMillion: 15m)
            .WithQuota(LimitedTenant, new TenantQuotas { TokensPerDay = 100 })
            .BuildAsync().GetAwaiter().GetResult();
    }

    public GatewayTestHost Gateway { get; }

    protected override IHost CreateHost(IHostBuilder builder)
    {
        builder.ConfigureServices(services =>
        {
            services.AddSingleton(Gateway.Gateway);
            new Prism.Workflows.Api.WorkflowHostBuilder(services).AddDslWorkflowText(Document, Workflow);
        });

        return base.CreateHost(builder);
    }

    public async Task<string> StartAsync(string tenant, string orderId)
    {
        using HttpClient client = CreateClient();
        client.DefaultRequestHeaders.Add("X-Tenant-Id", tenant);
        HttpResponseMessage response = await client.PostAsJsonAsync($"/workflows/{Workflow}/instances", new { context = new { orderId } });
        response.EnsureSuccessStatusCode();
        return (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("instanceId").GetString()!;
    }

    public override async ValueTask DisposeAsync()
    {
        await base.DisposeAsync();
        await Gateway.DisposeAsync();
    }
}

/// <summary>
/// A workflow document's model node, end to end on Prism Gateway (FL-6, W7.1): the call is in the
/// gateway's ledger with its instance as a tag, which is the condition PW-NODE of the gateway's plan.
/// </summary>
public class ModelNodeGatewayTests(GatewayDslHostFixture fixture) : IClassFixture<GatewayDslHostFixture>
{
    [Fact]
    public async Task A_documents_model_call_is_in_the_gateways_ledger_with_its_instance_as_a_tag()
    {
        string id = await fixture.StartAsync(GatewayDslHostFixture.Tenant, "ORD-GW1");
        await fixture.WaitForStatusAsync(id, InstanceStatus.Completed);
        await fixture.Gateway.FlushAsync();

        var byInstance = new UsageFilter
        {
            From = DateTimeOffset.MinValue,
            To = DateTimeOffset.MaxValue,
            Tags = new ModelCallTags { Extra = new Dictionary<string, string> { [LlmExecutor.InstanceTag] = id } }
        };
        UsagePage page = await fixture.Gateway.Ledger.QueryAsync(GatewayDslHostFixture.Tenant, new UsageQuery(byInstance), default);

        UsageRecord record = page.Records.Should().ContainSingle().Subject;
        record.Feature.Should().Be("workflow.node");
        record.Model.Should().Be("m1");
        record.Tags.Extra[LlmExecutor.NodeTag].Should().Be("classify");
        record.Tags.Extra[LlmExecutor.WorkflowTag].Should().Be(GatewayDslHostFixture.Workflow);
        fixture.Chat.Prompts.Should().NotContain(p => p.Contains("ORD-GW1"), "a registered gateway wins over a registered client");
    }

    [Fact]
    public async Task The_completion_event_carries_the_gateways_usage_and_cost()
    {
        string id = await fixture.StartAsync(GatewayDslHostFixture.Tenant, "ORD-GW2");
        await fixture.WaitForStatusAsync(id, InstanceStatus.Completed);

        IReadOnlyList<EventEnvelope> events = (await fixture.Resolve<IEventStore>()
            .QueryAsync(new EventQuery(id, Limit: 100), default)).Items;
        EventEnvelope completed = events.Should().ContainSingle(e => e.EventType == WorkflowEventTypes.LlmCompleted).Subject;

        using JsonDocument payload = JsonDocument.Parse(completed.PayloadJson);
        payload.RootElement.GetProperty("usageSource").GetString().Should().Be("gateway");
        payload.RootElement.GetProperty("inputTokens").GetInt64().Should().Be(120);
        payload.RootElement.GetProperty("cost").GetDecimal().Should().Be((120 * 3m + 8 * 15m) / 1_000_000m);
    }

    [Fact]
    public async Task A_quota_refusal_of_the_gateway_stops_the_run_with_its_code()
    {
        // The first run spends more than the tenant's day; once the ledger has it, the next is refused.
        string first = await fixture.StartAsync(GatewayDslHostFixture.LimitedTenant, "ORD-Q1");
        await fixture.WaitForStatusAsync(first, InstanceStatus.Completed);
        await fixture.Gateway.FlushAsync();

        string second = await fixture.StartAsync(GatewayDslHostFixture.LimitedTenant, "ORD-Q2");
        WorkflowInstance stopped = await fixture.WaitForStatusAsync(second, InstanceStatus.DeadStopped);

        stopped.TerminalReason.Should().Contain("(quota.exceeded)");
    }
}

/// <summary>The reference host registers Prism Gateway when it is configured.</summary>
public class ReferenceHostGatewayTests
{
    [Fact]
    public void With_a_gateway_section_the_reference_host_registers_the_gateway()
        => Registers(new() { ["Prism:Gateway:Connections:local:Provider"] = "ollama" }).Should().BeTrue();

    [Fact]
    public void Without_one_it_registers_none()
        => Registers([]).Should().BeFalse();

    private static bool Registers(Dictionary<string, string?> settings)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddPrism(new ConfigurationBuilder().AddInMemoryCollection(settings).Build());
        return services.Any(d => d.ServiceType == typeof(IModelGateway));
    }
}

/// <summary>
/// The architecture rule of FL-6 (W7.3): no type of the workflow packages makes a model client
/// except through <see cref="IModelGateway"/> or the obsolete resolver path, and the library
/// references the gateway's abstractions only.
/// </summary>
public class ModelClientRuleTests
{
    private static readonly Assembly[] WorkflowAssemblies =
    [
        typeof(WorkflowRunner).Assembly,
        typeof(Prism.Workflows.Stores.SqlServer.SqlServerInstanceStore).Assembly,
        typeof(Prism.Workflows.Stores.PostgreSql.PostgreSqlSchema).Assembly,
        typeof(Prism.Workflows.Messaging.PostgreSql.PostgreSqlDomainEventBroker).Assembly,
        typeof(Prism.Workflows.Messaging.RabbitMQ.RabbitMqDomainEventBroker).Assembly,
        typeof(Prism.Workflows.Cache.Redis.RedisNotificationBus).Assembly,
        typeof(Prism.Workflows.Testing.ApprovalStoreContract).Assembly,
        typeof(PrismServiceCollectionExtensions).Assembly,
    ];

    /// <summary>The calls that may hand a model client to workflow code.</summary>
    private static bool IsAllowedSource(MethodBase method) => method switch
    {
        // Prism Gateway.
        { Name: nameof(IModelGateway.GetChatClientAsync) } when method.DeclaringType == typeof(IModelGateway) => true,
        // The obsolete resolver path: a resolver function, the resolver interface, or a client the host registered.
        { Name: "Invoke" } when method.DeclaringType == typeof(Func<string, IChatClient>) => true,
#pragma warning disable CS0618
        { Name: nameof(IChatClientResolver.Resolve) } when method.DeclaringType == typeof(IChatClientResolver) => true,
#pragma warning restore CS0618
        // An awaiter's result: it unwraps a call already checked here, such as GetChatClientAsync.
        { Name: "GetResult" } when method.DeclaringType?.Namespace == "System.Runtime.CompilerServices" => true,
        _ => false
    };

    [Fact]
    public void No_workflow_type_implements_a_model_client()
        => WorkflowAssemblies.SelectMany(Types)
            .Where(t => typeof(IChatClient).IsAssignableFrom(t))
            .Select(t => t.FullName)
            .Should().BeEmpty("a workflow package makes no model client of its own; Prism Gateway does");

    [Fact]
    public void No_workflow_code_makes_a_model_client_except_through_the_gateway_or_the_obsolete_resolver()
        => WorkflowAssemblies.SelectMany(Violations)
            .Should().BeEmpty("a model client comes from IModelGateway (or, until it is removed, the resolver path)");

    [Theory]
    [InlineData("Prism.Gateway")]
    [InlineData("Prism.Gateway.Providers.OpenAI")]
    [InlineData("Prism.Gateway.Providers.Anthropic")]
    [InlineData("Prism.Gateway.Providers.Ollama")]
    [InlineData("OpenAI")]
    [InlineData("Anthropic")]
    [InlineData("OllamaSharp")]
    [InlineData("Microsoft.Extensions.AI.OpenAI")]
    public void The_library_references_the_gateways_abstractions_and_no_engine_or_provider(string forbidden)
    {
        string?[] references = [.. typeof(WorkflowRunner).Assembly.GetReferencedAssemblies().Select(a => a.Name)];

        references.Should().Contain("Prism.Gateway.Abstractions");
        references.Should().NotContain(forbidden, "a host adds the gateway's engine and its providers, never the library");
    }

    [Fact]
    public void The_rule_finds_a_client_made_outside_the_gateway()
    {
        // The rule's own check: a method that wraps a client and one that builds one are both found.
        Violations(typeof(Offender).Assembly)
            .Where(v => v.Contains(nameof(Offender), StringComparison.Ordinal))
            .Should().HaveCountGreaterThanOrEqualTo(2);
    }

    private static IEnumerable<string> Violations(Assembly assembly)
    {
        foreach (Type type in Types(assembly))
        {
            foreach (MethodBase method in type.GetMethods(All).Cast<MethodBase>().Concat(type.GetConstructors(All)))
            {
                foreach ((OpCode op, MethodBase called) in Calls(method))
                {
                    if (op == OpCodes.Newobj && called.DeclaringType is { } made && typeof(IChatClient).IsAssignableFrom(made))
                    {
                        yield return $"{type.FullName}.{method.Name} makes {made.FullName}";
                    }
                    else if (ReturnsClient(called) && !IsAllowedSource(called))
                    {
                        yield return $"{type.FullName}.{method.Name} takes a client from {called.DeclaringType?.FullName}.{called.Name}";
                    }
                }
            }
        }
    }

    private const BindingFlags All = BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly;

    private static readonly Dictionary<short, OpCode> OpCodesByValue = typeof(OpCodes)
        .GetFields(BindingFlags.Public | BindingFlags.Static)
        .Select(f => (OpCode)f.GetValue(null)!)
        .ToDictionary(o => o.Value);

    private static IEnumerable<Type> Types(Assembly assembly)
    {
        try
        {
            return assembly.GetTypes();
        }
        catch (ReflectionTypeLoadException partial)
        {
            return partial.Types.OfType<Type>();
        }
    }

    private static bool ReturnsClient(MethodBase method)
    {
        if (method is not MethodInfo info)
        {
            return false;
        }

        Type returned = info.ReturnType;
        if (returned.IsGenericType && (returned.GetGenericTypeDefinition() == typeof(Task<>) || returned.GetGenericTypeDefinition() == typeof(ValueTask<>)))
        {
            returned = returned.GetGenericArguments()[0];
        }

        return typeof(IChatClient).IsAssignableFrom(returned);
    }

    /// <summary>
    /// The methods a method's body calls or constructs. A delegate taken to a method (<c>ldftn</c>) is
    /// not a call: the method it names is scanned as a method of its own.
    /// </summary>
    private static IEnumerable<(OpCode Op, MethodBase Called)> Calls(MethodBase method)
    {
        byte[]? il;
        try
        {
            il = method.GetMethodBody()?.GetILAsByteArray();
        }
        catch (Exception ex) when (ex is InvalidOperationException or NotSupportedException or BadImageFormatException)
        {
            yield break;
        }

        if (il is null)
        {
            yield break;
        }

        Type[]? typeArguments = method.DeclaringType is { IsGenericType: true } declaring ? declaring.GetGenericArguments() : null;
        Type[]? methodArguments = method is MethodInfo { IsGenericMethod: true } generic ? generic.GetGenericArguments() : null;

        int at = 0;
        while (at < il.Length)
        {
            short value = il[at] == 0xFE ? (short)(0xFE00 | il[at + 1]) : il[at];
            at += il[at] == 0xFE ? 2 : 1;
            if (!OpCodesByValue.TryGetValue(value, out OpCode op))
            {
                yield break;
            }

            if (op == OpCodes.Call || op == OpCodes.Callvirt || op == OpCodes.Newobj)
            {
                int token = BitConverter.ToInt32(il, at);
                MethodBase? called = null;
                try
                {
                    called = method.Module.ResolveMethod(token, typeArguments, methodArguments);
                }
                catch (Exception ex) when (ex is ArgumentException or BadImageFormatException or TypeLoadException or FileNotFoundException)
                {
                }

                if (called is not null)
                {
                    yield return (op, called);
                }
            }

            at += OperandSize(op, il, at);
        }
    }

    private static int OperandSize(OpCode op, byte[] il, int at) => op.OperandType switch
    {
        OperandType.InlineNone => 0,
        OperandType.ShortInlineBrTarget or OperandType.ShortInlineI or OperandType.ShortInlineVar => 1,
        OperandType.InlineVar => 2,
        OperandType.InlineI8 or OperandType.InlineR => 8,
        OperandType.InlineSwitch => 4 + (4 * BitConverter.ToInt32(il, at)),
        _ => 4
    };

    /// <summary>Two ways a package must not make a client, for the rule's own check.</summary>
    private static class Offender
    {
        public static IChatClient Wrap(IChatClient inner) => new ChatClientBuilder(inner).Build();

        public static IChatClient Make() => new DelegatingClient(null!);

        private sealed class DelegatingClient(IChatClient inner) : DelegatingChatClient(inner);
    }
}
