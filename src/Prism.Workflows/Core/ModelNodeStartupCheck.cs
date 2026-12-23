using Prism.Gateway;
using Prism.Workflows.Api;
using Prism.Workflows.Dsl.Interpretation;
using Prism.Workflows.Dsl.Model;
using Microsoft.Extensions.AI;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Prism.Workflows.Core;

/// <summary>
/// Checks at start-up where the model node takes its client from (FL-6). Prism Gateway, when
/// <see cref="IModelGateway"/> is registered. The obsolete resolver path (an
/// <see cref="IChatClientResolver"/> or a single <see cref="IChatClient"/>) logs a warning. A price
/// table under <c>Prism:Workflow:Llm:Pricing</c> logs a warning too: the gateway prices calls. With
/// none of the three registered, a registered workflow document with a model node fails the start,
/// with the fix in the message.
/// </summary>
/// <remarks>
/// A workflow written in C# constructs its <c>LlmExecutor</c> with a gateway or a resolver itself, so
/// it cannot reach a run without one; the check covers the documents, which find their client in
/// the host's services.
/// </remarks>
public sealed class ModelNodeStartupCheck : IHostedService
{
    private readonly IServiceProvider _services;
    private readonly IConfiguration? _configuration;
    private readonly ILogger _logger;

    public ModelNodeStartupCheck(IServiceProvider services, IConfiguration? configuration = null, ILogger<ModelNodeStartupCheck>? logger = null)
    {
        _services = services ?? throw new ArgumentNullException(nameof(services));
        _configuration = configuration;
        _logger = logger ?? NullLogger<ModelNodeStartupCheck>.Instance;
    }

    /// <summary>The message of a model node that has no model service, naming the fix.</summary>
    /// <param name="nodes">The nodes, as <c>workflow/node</c> or a node identifier.</param>
    public static string NoModelServiceMessage(params string[] nodes) =>
        $"The model node{(nodes.Length == 1 ? "" : "s")} {string.Join(", ", nodes.Select(n => $"'{n}'"))} " +
        "cannot take a client: no Prism Gateway is registered. Call services.AddPrismGateway(configuration) " +
        "with a model provider (for example .AddOpenAI(), .AddAnthropic() or .AddOllama()) from the PrismAI.Gateway " +
        "packages; the node asks IModelGateway for a client for the instance's tenant.";

    public Task StartAsync(CancellationToken cancellationToken)
    {
        bool gateway = IsRegistered(typeof(IModelGateway));
#pragma warning disable CS0618 // the obsolete resolver path is what this warns about
        bool resolver = IsRegistered(typeof(IChatClientResolver));
#pragma warning restore CS0618
        bool client = IsRegistered(typeof(IChatClient));

        if (!gateway && (resolver || client))
        {
            _logger.LogWarning(
                "The model node takes its client from {Source}, which is obsolete and stops being read in the next major version. " +
                "Register Prism Gateway with services.AddPrismGateway(configuration): the gateway holds the model policy, quotas, " +
                "prices and the usage ledger, and the node uses it before the resolver.",
                resolver ? "IChatClientResolver" : "a registered IChatClient");
        }

        if (LegacyConfigurationKeys.PricingSection(_configuration) is { } pricing && pricing.Exists())
        {
            _logger.LogWarning(
                "Model prices under '{Key}' are obsolete and stop being read in the next major version. Prism Gateway prices " +
                "model calls; {Effect}",
                pricing.Path,
                gateway
                    ? "a gateway is registered, so these prices are not consulted."
                    : "they are used only by the obsolete resolver path until a gateway is registered.");
        }

        if (!gateway && !resolver && !client)
        {
            string[] nodes = ModelNodesOfDocuments();
            if (nodes.Length > 0)
            {
                throw new InvalidOperationException(NoModelServiceMessage(nodes));
            }
        }

        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    private bool IsRegistered(Type type)
        => _services.GetService<IServiceProviderIsService>() is { } isService
            ? isService.IsService(type)
            : _services.GetService(type) is not null;

    private string[] ModelNodesOfDocuments()
    {
        if (_services.GetService<IWorkflowRegistry>() is not { } registry)
        {
            return [];
        }

        return
        [
            .. registry.All
                .Select(d => d.Definition)
                .OfType<DslWorkflowDefinition>()
                .SelectMany(d => d.Document.Nodes.OfType<DslLlmNode>().Select(n => $"{d.Name}/{n.Id}"))
                .Distinct(StringComparer.Ordinal)
        ];
    }
}
