using System.Text.Json;
using Prism.Gateway;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Abstractions.Middleware;
using Prism.Workflows.Core;
using Prism.Workflows.Middlewares;
using Microsoft.Agents.AI.Workflows;
using Microsoft.Extensions.AI;
using Microsoft.Extensions.Logging;

namespace Prism.Workflows.Executors;

public sealed record LlmResult(
    object? Value,
    string? Text,
    long? InputTokens,
    long? OutputTokens,
    string? ModelId,
    string? FinishReason)
{
    /// <summary>
    /// The cost in US dollars, or null: absent, not free. On the gateway path it is the gateway's
    /// cost when the gateway prices in USD (or names no currency); see <see cref="Cost"/> for any currency.
    /// </summary>
    public decimal? CostUsd { get; init; }

    /// <summary>The cost the gateway reported, in <see cref="Currency"/>. Null when the model has no price.</summary>
    public decimal? Cost { get; init; }

    /// <summary>The currency of <see cref="Cost"/>, as the gateway reported it.</summary>
    public string? Currency { get; init; }

    /// <summary>
    /// Where the numbers came from: <c>gateway</c> when Prism Gateway reported the call's usage, otherwise
    /// <c>response</c> (the client's own token counts, priced by the node's obsolete price table).
    /// </summary>
    public string UsageSource { get; init; } = LlmUsageSources.Response;

    public TimeSpan Elapsed { get; init; }
}

/// <summary>The values of <see cref="LlmResult.UsageSource"/>.</summary>
public static class LlmUsageSources
{
    /// <summary>The usage Prism Gateway attached to the response.</summary>
    public const string Gateway = "gateway";

    /// <summary>The token counts of the response itself.</summary>
    public const string Response = "response";
}

public sealed class LlmOptions
{
    /// <summary>
    /// The model. On the gateway path, a model reference <c>connection/model</c>, or the name of a
    /// route of the gateway (any text with no slash). On the obsolete resolver path, whatever the
    /// resolver understands.
    /// </summary>
    public required string Model { get; set; }
    public string? SystemPrompt { get; set; }
    public string? PromptVersion { get; set; }
    public required string UserTemplate { get; set; }
    public Type? StructuredOutput { get; set; }
    public float? Temperature { get; set; }
    public int? MaxTokens { get; set; }
    public bool StreamDeltas { get; set; }
    public int MaxReparseAttempts { get; set; } = 2;

    /// <summary>
    /// Emit one <c>llm.completed</c> per invocation carrying model, tokens, cost and latency.
    /// On by default: the cost of a model call is something a consumer of the run should see.
    /// </summary>
    public bool EmitCompletion { get; set; } = true;

    /// <summary>
    /// The gateway's lane for the call. Null: <see cref="ModelLane.Interactive"/> when the node streams
    /// deltas (someone is watching), otherwise <see cref="ModelLane.Background"/>, which waits for a
    /// rate limit within its deadline rather than being refused. Ignored on the resolver path.
    /// </summary>
    public ModelLane? Lane { get; set; }
}

/// <summary>
/// Invokes a chat model. The client comes from Prism Gateway (<see cref="IModelGateway"/>), which
/// holds the model policy, the usage ledger, quotas and prices for the suite; the node asks it for a
/// client for each call, for the instance's tenant and the feature <see cref="GatewayFeature"/>.
/// </summary>
/// <remarks>
/// The constructor that takes a resolver function is the path from before the gateway. It still
/// works, is obsolete, and is removed in the next major version along with <see cref="IModelPricing"/>.
/// </remarks>
public sealed class LlmExecutor : HostExecutor<object, LlmResult>
{
    /// <summary>The feature the gateway records a workflow node's calls under.</summary>
    public const string GatewayFeature = "workflow.node";

    /// <summary>The extra tag that carries the instance identifier to the gateway's usage record.</summary>
    public const string InstanceTag = "workflow.instance";

    /// <summary>The extra tag that carries the node identifier.</summary>
    public const string NodeTag = "workflow.node";

    /// <summary>The extra tag that carries the workflow's name.</summary>
    public const string WorkflowTag = "workflow.name";

    /// <summary>The extra tag that carries the workflow's version.</summary>
    public const string WorkflowVersionTag = "workflow.version";

    internal const string ResolverObsoleteMessage =
        "Pass an IModelGateway: the model node takes its client from Prism Gateway, which prices and records the call. " +
        "The resolver path and IModelPricing are removed in the next major version.";

    private static int _resolverWarned;

    private readonly LlmOptions _options;
    private readonly IModelGateway? _gateway;
    private readonly Func<string, IChatClient>? _clientResolver;
#pragma warning disable CS0618 // the obsolete resolver path keeps its price table until it is removed
    private readonly IModelPricing? _pricing;
#pragma warning restore CS0618

    /// <summary>A node whose client comes from Prism Gateway.</summary>
    /// <param name="id">The node's identifier.</param>
    /// <param name="options">The node's options.</param>
    /// <param name="gateway">The gateway. Its usage gives the node its token counts and its cost.</param>
    public LlmExecutor(string id, LlmOptions options, IModelGateway gateway)
        : base(id)
    {
        _options = options ?? throw new ArgumentNullException(nameof(options));
        _gateway = gateway ?? throw new ArgumentNullException(nameof(gateway));
    }

    /// <summary>A node whose client comes from a function of the model name. Obsolete.</summary>
    [Obsolete(ResolverObsoleteMessage)]
    public LlmExecutor(
        string id,
        LlmOptions options,
        Func<string, IChatClient> clientResolver,
        IModelPricing? pricing = null)
        : base(id)
    {
        _options = options ?? throw new ArgumentNullException(nameof(options));
        _clientResolver = clientResolver ?? throw new ArgumentNullException(nameof(clientResolver));
        _pricing = pricing;
    }

    /// <summary>Whether the node takes its client from Prism Gateway.</summary>
    public bool UsesGateway => _gateway is not null;

    /// <summary>
    /// The gateway's target for a model name: a model reference when the name has the form
    /// <c>connection/model</c>, otherwise a route of that name.
    /// </summary>
    /// <param name="model">The model name of a node.</param>
    /// <returns>The target.</returns>
    public static ModelTarget TargetOf(string model)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(model);
        return ModelRef.TryParse(model, out ModelRef reference)
            ? new ModelTarget.Model(reference)
            : new ModelTarget.Route(model.Trim());
    }

    public override IReadOnlyDictionary<string, object?> Metadata => new Dictionary<string, object?>
    {
        ["node.kind"] = "llm",
        ["llm.model"] = _options.Model,
        [MiddlewareContextKeys.PromptVersion] = _options.PromptVersion
    };

    protected override async ValueTask<LlmResult> ExecuteCoreAsync(
        object input, IWorkflowContext context, CancellationToken cancellationToken)
    {
        if (_gateway is null)
        {
            return await ExecuteOnResolverAsync(input, context, cancellationToken).ConfigureAwait(false);
        }

        // A thin client for this one call; the gateway refuses here, before any provider is
        // called, when the tenant may not use the model or its quota is spent.
        using IChatClient client = await _gateway.GetChatClientAsync(CreateRequest(), cancellationToken).ConfigureAwait(false);

        List<ChatMessage> messages = Messages(input);
        var chatOptions = new ChatOptions { Temperature = _options.Temperature, MaxOutputTokens = _options.MaxTokens };

        long start = System.Diagnostics.Stopwatch.GetTimestamp();
        (ChatResponse response, ModelCallUsage? usage) = await CallAsync(client, messages, chatOptions, context, cancellationToken)
            .ConfigureAwait(false);
        TimeSpan elapsed = System.Diagnostics.Stopwatch.GetElapsedTime(start);

        string text = response.Text ?? string.Empty;
        LlmResult result;
        if (usage is not null)
        {
            result = new LlmResult(
                Parse(text), text,
                usage.TokensReported ? usage.InputTokens : null,
                usage.TokensReported ? usage.OutputTokens : null,
                usage.Model.ToString(), response.FinishReason?.ToString())
            {
                Cost = usage.Cost,
                Currency = usage.Currency,
                CostUsd = usage.Currency is null || string.Equals(usage.Currency, "USD", StringComparison.OrdinalIgnoreCase)
                    ? usage.Cost
                    : null,
                UsageSource = LlmUsageSources.Gateway,
                Elapsed = elapsed
            };
        }
        else
        {
            // A gateway that attached no usage (a test double, say): the response's own counts,
            // and no cost, because the node no longer prices calls on this path.
            result = new LlmResult(
                Parse(text), text, response.Usage?.InputTokenCount, response.Usage?.OutputTokenCount,
                response.ModelId ?? _options.Model, response.FinishReason?.ToString())
            {
                Elapsed = elapsed
            };
        }

        await ReportAsync(result, usage, cancellationToken).ConfigureAwait(false);
        return result;
    }

    /// <summary>
    /// The request for this call: the instance's tenant (the gateway's default tenant for an instance
    /// that has none), the feature <see cref="GatewayFeature"/>, and the run, the instance and the node
    /// as tags, which reach the gateway's usage record.
    /// </summary>
    internal ModelRequest CreateRequest()
    {
        string tenant = Runtime.TenantId ?? GatewayTenants.Default;
        if (GatewayTenants.Check(tenant) is { } reason)
        {
            // The same call fails the same way every time: nothing a retry can fix.
            throw new WorkflowDeadStopException(
                $"Node '{Id}' cannot call the model: the instance's tenant '{tenant}' is {reason}, and Prism Gateway " +
                "accepts letters, digits, '-', '_' and '.' only.", GatewayErrorCodes.Configuration);
        }

        ExecutorDescriptor descriptor = Runtime.Descriptor;
        var extra = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            [InstanceTag] = Clip(Runtime.InstanceId),
            [NodeTag] = Clip(Id)
        };
        if (!string.IsNullOrEmpty(descriptor.WorkflowName))
        {
            extra[WorkflowTag] = Clip(descriptor.WorkflowName);
        }
        if (!string.IsNullOrEmpty(descriptor.WorkflowVersion))
        {
            extra[WorkflowVersionTag] = Clip(descriptor.WorkflowVersion);
        }

        return new ModelRequest
        {
            Tenant = tenant,
            Target = TargetOf(_options.Model),
            Use = new ModelUse(GatewayFeature)
            {
                Lane = _options.Lane ?? (_options.StreamDeltas ? ModelLane.Interactive : ModelLane.Background),
                Tags = new ModelCallTags
                {
                    RunId = Telemetry.CurrentRunId is { Length: > 0 } run ? Clip(run) : null,
                    ResourceId = Clip(Runtime.InstanceId),
                    Step = Runtime.CurrentSuperstep,
                    Extra = extra
                }
            }
        };
    }

    private static string Clip(string value)
        => value.Length <= ModelCallTags.MaxValueLength ? value : value[..ModelCallTags.MaxValueLength];

    private List<ChatMessage> Messages(object input)
    {
        TemplateBindings bindings = TemplateBindings.From(input);
        var messages = new List<ChatMessage>();
        if (_options.SystemPrompt is { Length: > 0 } system)
        {
            messages.Add(new ChatMessage(ChatRole.System, system));
        }
        messages.Add(new ChatMessage(ChatRole.User, TemplateEngine.Render(_options.UserTemplate, bindings)));
        return messages;
    }

    private object? Parse(string text)
        => _options.StructuredOutput is null
            ? text
            : StructuredOutputParser.Parse(text, _options.StructuredOutput, _options.MaxReparseAttempts);

    private async Task<(ChatResponse Response, ModelCallUsage? Usage)> CallAsync(
        IChatClient client, List<ChatMessage> messages, ChatOptions chatOptions, IWorkflowContext context, CancellationToken cancellationToken)
    {
        if (!_options.StreamDeltas)
        {
            ChatResponse whole = await client.GetResponseAsync(messages, chatOptions, cancellationToken).ConfigureAwait(false);
            return (whole, whole.GetGatewayUsage());
        }

        // Only the last update of a stream carries the gateway's usage.
        ModelCallUsage? usage = null;
        ChatResponse streamed = await StreamAsync(client, messages, chatOptions, context,
            update => usage = update.GetGatewayUsage() ?? usage, cancellationToken).ConfigureAwait(false);
        return (streamed, usage ?? streamed.GetGatewayUsage());
    }

    private async ValueTask<LlmResult> ExecuteOnResolverAsync(
        object input, IWorkflowContext context, CancellationToken cancellationToken)
    {
        if (Interlocked.Exchange(ref _resolverWarned, 1) == 0 && Runtime.Services?.GetService(typeof(ILoggerFactory)) is ILoggerFactory loggers)
        {
            loggers.CreateLogger<LlmExecutor>().LogWarning(
                "Model node '{NodeId}' takes its client from a resolver function, which is obsolete. {Fix}",
                Id, ResolverObsoleteMessage);
        }

        IChatClient client = _clientResolver!(_options.Model);
        List<ChatMessage> messages = Messages(input);

        var chatOptions = new ChatOptions
        {
            ModelId = _options.Model,
            Temperature = _options.Temperature,
            MaxOutputTokens = _options.MaxTokens
        };

        long start = System.Diagnostics.Stopwatch.GetTimestamp();

        ChatResponse response = _options.StreamDeltas
            ? await StreamAsync(client, messages, chatOptions, context, static _ => { }, cancellationToken).ConfigureAwait(false)
            : await client.GetResponseAsync(messages, chatOptions, cancellationToken).ConfigureAwait(false);

        TimeSpan elapsed = System.Diagnostics.Stopwatch.GetElapsedTime(start);
        string text = response.Text ?? string.Empty;

        long? inputTokens = response.Usage?.InputTokenCount;
        long? outputTokens = response.Usage?.OutputTokenCount;
        string modelId = response.ModelId ?? _options.Model;

        decimal? cost = _pricing?.CostOf(modelId, inputTokens ?? 0, outputTokens ?? 0);

        var result = new LlmResult(
            Parse(text), text, inputTokens, outputTokens, modelId, response.FinishReason?.ToString())
        {
            CostUsd = cost,
            Cost = cost,
            Currency = cost is null ? null : "USD",
            Elapsed = elapsed
        };

        await ReportAsync(result, null, cancellationToken).ConfigureAwait(false);
        return result;
    }

    /// <summary>
    /// One event and one log entry per call. The prompt and the response text are deliberately
    /// absent from both: they already travel the executor's input/output path where redaction
    /// applies, and repeating them here would put model output on a stream a UI reads.
    /// </summary>
    private async ValueTask ReportAsync(LlmResult result, ModelCallUsage? usage, CancellationToken cancellationToken)
    {
        if (_options.EmitCompletion && Runtime.Notify is { } notify)
        {
            await notify.EmitReservedAsync(WorkflowEventTypes.LlmCompleted, new
            {
                executorId = Id,
                model = result.ModelId,
                promptVersion = _options.PromptVersion,
                inputTokens = result.InputTokens,
                outputTokens = result.OutputTokens,
                costUsd = result.CostUsd,
                cost = result.Cost,
                currency = result.Currency,
                usageSource = result.UsageSource,
                cachedInputTokens = usage?.CachedInputTokens,
                reasoningTokens = usage?.ReasoningTokens,
                priceVersion = usage?.PriceVersion,
                gatewayAttempts = usage?.Attempts,
                failedOver = usage is { FailedOver.Count: > 0 } ? usage.FailedOver.Select(m => m.ToString()).ToArray() : null,
                elapsedMs = (long)result.Elapsed.TotalMilliseconds,
                finishReason = result.FinishReason,
                attempt = Runtime.Attempt,
                streamed = _options.StreamDeltas
            }, transient: false, cancellationToken).ConfigureAwait(false);
        }

        // Metrics give the aggregate; this makes the same numbers queryable per instance, next to
        // everything else that instance did.
        if (Runtime.Services?.GetService(typeof(ILogStore)) is ILogStore logs)
        {
            await logs.AppendAsync(new InstanceLogEntry
            {
                InstanceId = Runtime.InstanceId,
                Sequence = 0,
                Level = "Information",
                ExecutorId = Id,
                Superstep = Runtime.CurrentSuperstep,
                Message =
                    $"llm usage model={result.ModelId} in={result.InputTokens} out={result.OutputTokens} " +
                    $"cost={(result.Cost is { } c ? c.ToString("F6", System.Globalization.CultureInfo.InvariantCulture) + (result.Currency is { } cur ? " " + cur : "") : "unpriced")} " +
                    $"source={result.UsageSource} " +
                    $"ms={(long)result.Elapsed.TotalMilliseconds} finish={result.FinishReason}",
                LoggedAt = DateTimeOffset.UtcNow
            }, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task<ChatResponse> StreamAsync(
        IChatClient client,
        List<ChatMessage> messages,
        ChatOptions chatOptions,
        IWorkflowContext context,
        Action<ChatResponseUpdate> observe,
        CancellationToken cancellationToken)
    {
        var updates = new List<ChatResponseUpdate>();

        await foreach (ChatResponseUpdate update in client
            .GetStreamingResponseAsync(messages, chatOptions, cancellationToken).ConfigureAwait(false))
        {
            updates.Add(update);
            observe(update);

            if (update.Text is { Length: > 0 })
            {
                // Surfaced to SSE subscribers as llm.delta by the runner's event translation.
                await context.AddEventAsync(new LlmDeltaWorkflowEvent(Id, update.Text), cancellationToken)
                    .ConfigureAwait(false);
            }
        }

        return updates.ToChatResponse();
    }
}


public static class StructuredOutputParser
{
    /// <summary>
    /// Parses model output into <paramref name="targetType"/>, tolerating the usual fenced-code
    /// wrapping. A model that cannot produce the schema will not on a host-level retry, so exhausting
    /// attempts throws <see cref="StructuredOutputException"/> — which classifies as dead-stop.
    /// </summary>
    public static object Parse(string text, Type targetType, int maxAttempts)
    {
        ArgumentNullException.ThrowIfNull(targetType);

        string candidate = Unwrap(text ?? string.Empty);
        Exception? last = null;

        for (int attempt = 1; attempt <= Math.Max(1, maxAttempts); attempt++)
        {
            try
            {
                object? parsed = JsonSerializer.Deserialize(candidate, targetType, JsonOptions.Default);
                if (parsed is not null)
                {
                    return parsed;
                }

                last = new JsonException("Deserialized to null.");
            }
            catch (JsonException ex)
            {
                last = ex;
            }

            // Retry once against the largest embedded JSON object before giving up.
            string extracted = ExtractFirstJsonObject(candidate);
            if (string.Equals(extracted, candidate, StringComparison.Ordinal))
            {
                break;
            }
            candidate = extracted;
        }

        throw new StructuredOutputException(targetType, maxAttempts, last?.Message);
    }

    internal static string Unwrap(string text)
    {
        string trimmed = text.Trim();

        if (!trimmed.StartsWith("```", StringComparison.Ordinal))
        {
            return trimmed;
        }

        int firstNewline = trimmed.IndexOf('\n');
        if (firstNewline < 0)
        {
            return trimmed;
        }

        string body = trimmed[(firstNewline + 1)..];
        int fence = body.LastIndexOf("```", StringComparison.Ordinal);
        return (fence < 0 ? body : body[..fence]).Trim();
    }

    internal static string ExtractFirstJsonObject(string text)
    {
        int start = text.IndexOfAny(['{', '[']);
        if (start < 0)
        {
            return text;
        }

        char open = text[start];
        char close = open == '{' ? '}' : ']';
        int depth = 0;

        for (int i = start; i < text.Length; i++)
        {
            if (text[i] == open)
            {
                depth++;
            }
            else if (text[i] == close)
            {
                depth--;
                if (depth == 0)
                {
                    return text[start..(i + 1)];
                }
            }
        }

        return text;
    }
}
