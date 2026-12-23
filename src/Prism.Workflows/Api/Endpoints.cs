using System.Text.Json;
using System.Text.Json.Serialization;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Prism.Workflows.Api;

public sealed record InstanceDto(
    string InstanceId,
    string WorkflowName,
    string WorkflowVersion,
    string Status,
    string TenantId,
    int AttemptCount,
    string? TerminalReason,
    string? CorrelationId,
    string? RerunOfInstanceId,
    DateTimeOffset CreatedAt,
    DateTimeOffset? CompletedAt);

public sealed record ApprovalDto(
    string ApprovalId,
    string InstanceId,
    string ExecutorId,
    string? Reason,
    string State,
    IReadOnlyList<string> Assignees,
    int RequiredApprovers,
    bool AllowModification,
    DateTimeOffset CreatedAt,
    DateTimeOffset ExpiresAt,
    string DecisionUrl);

public sealed record DecisionRequestDto(string Decision, string? Comment, JsonElement? ModifiedInput);

public sealed record CancelRequestDto(string? Reason);

/// <summary>The answer to a request a run raised through a request port, as the port expects it.</summary>
public sealed record RespondRequestDto(JsonElement Response);

/// <summary>A request a run raised through a request port, and its answer once it has one.</summary>
public sealed record ExternalRequestDto(
    string RequestId, string PortId, string State, JsonElement? Request, JsonElement? Response,
    string? AnsweredBy, DateTimeOffset CreatedAt, DateTimeOffset? AnsweredAt, string RespondUrl);

public sealed record RerunRequestDto(string? Mode, JsonElement? Context, string? FromCheckpointId, string? Reason);

/// <summary>
/// One row of the event log. <c>PayloadJson</c> is re-emitted as a raw JSON value rather than an
/// escaped string, so a caller reads the payload directly instead of parsing it twice.
/// </summary>
public sealed record EventLogDto(
    string InstanceId,
    string? WorkflowName,
    long Sequence,
    string EventType,
    string? ExecutorId,
    int? Superstep,
    string? TenantId,
    [property: JsonConverter(typeof(RawJsonConverter))] string PayloadJson,
    DateTimeOffset OccurredAt);

/// <summary>Writes an already-serialised JSON string through untouched.</summary>
internal sealed class RawJsonConverter : JsonConverter<string>
{
    public override string Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
        => reader.GetString() ?? "{}";

    public override void Write(Utf8JsonWriter writer, string value, JsonSerializerOptions options)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            writer.WriteNullValue();
            return;
        }

        try
        {
            using JsonDocument document = JsonDocument.Parse(value);
            document.RootElement.WriteTo(writer);
        }
        catch (JsonException)
        {
            // A payload that is not valid JSON is written as the string it is, rather than failing
            // the whole response — one malformed row must not hide the rest of the log.
            writer.WriteStringValue(value);
        }
    }
}

public sealed record PublishEventRequestDto(
    string? Topic, JsonElement? Payload, string? CorrelationKey, string? Scope);

public sealed record SubscriptionDto(
    string SubscriptionId,
    string Kind,
    string TopicFilter,
    string? CorrelationKey,
    string? TenantId,
    string? InstanceId,
    string? ExecutorId,
    string? WorkflowName,
    bool Satisfied,
    DateTimeOffset? ExpiresAt,
    DateTimeOffset CreatedAt);

public static class Endpoints
{
    /// <summary>
    /// Maps the route groups <paramref name="groups"/> names, each behind the host's authorisation
    /// policy, with the caller's tenant taken from its <c>tenant_id</c> claim.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The component adds no authentication: the host authenticates, and names the policy every route
    /// requires. Mapping with no policy is refused unless <see cref="WorkflowApiOptions.AllowAnonymous"/>
    /// says this is a development host.
    /// </para>
    /// <para>
    /// Each request runs in a <see cref="TenantScope"/> of its caller's tenant, and every route that takes
    /// an identifier answers 404 for another tenant's instance or approval, as for one that does not exist.
    /// </para>
    /// </remarks>
    public static IEndpointRouteBuilder MapWorkflowApi(
        this IEndpointRouteBuilder app, WorkflowApiGroups groups, string? authorizationPolicy,
        Action<WorkflowApiOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(app);

        var options = new WorkflowApiOptions { AuthorizationPolicy = authorizationPolicy };
        configure?.Invoke(options);

        if (options.AuthorizationPolicy is null && !options.AllowAnonymous)
        {
            throw new InvalidOperationException(
                "MapWorkflowApi needs the host's authorisation policy: the component adds no authentication of its own. " +
                "Pass a policy name, or set WorkflowApiOptions.AllowAnonymous on a development host.");
        }

        RouteGroupBuilder root = app.MapGroup(string.Empty);
        if (options.AuthorizationPolicy is { } policy)
        {
            root.RequireAuthorization(policy);
        }

        root.AddEndpointFilter(new TenantScopeFilter(options));

        if (groups.HasFlag(WorkflowApiGroups.Instances))
        {
            MapCatalog(root);
            MapInstances(root);
        }

        if (groups.HasFlag(WorkflowApiGroups.Control))
        {
            MapStart(root);
            MapControl(root);
        }

        if (groups.HasFlag(WorkflowApiGroups.Approvals))
        {
            MapApprovals(root);
        }

        if (groups.HasFlag(WorkflowApiGroups.NodeConfiguration))
        {
            MapNodeConfiguration(root);
        }

        if (groups.HasFlag(WorkflowApiGroups.Events))
        {
            MapEvents(root);
            MapDomainEvents(root);
        }

        if (groups.HasFlag(WorkflowApiGroups.Diagnostics))
        {
            MapDiagnostics(root);
            MapSubscriptions(root);
        }

        if (groups.HasFlag(WorkflowApiGroups.Administration))
        {
            MapAdministration(root, options);
        }

        return app;
    }

    /// <summary>Maps every route of the 1.0 API with no authorisation, and the tenant header over the claim.</summary>
    /// <remarks>
    /// Kept for one major version so that a host keeps working unchanged. It logs a warning at start-up;
    /// move to <see cref="MapWorkflowApi(IEndpointRouteBuilder, WorkflowApiGroups, string?, Action{WorkflowApiOptions}?)"/>.
    /// </remarks>
    [Obsolete("Map route groups behind the host's authorisation policy: MapWorkflowApi(groups, policy). " +
              "This overload maps every route with no authorisation and lets a header choose the tenant, and is removed in the next major version.")]
    public static IEndpointRouteBuilder MapWorkflowApi(this IEndpointRouteBuilder app)
    {
        ArgumentNullException.ThrowIfNull(app);

        app.ServiceProvider.GetService<ILoggerFactory>()?.CreateLogger("Prism.Workflows.Api")
            .LogWarning("MapWorkflowApi() maps every workflow route with no authorisation and lets the X-Tenant-Id header choose " +
                        "the tenant. Use MapWorkflowApi(groups, authorizationPolicy).");

        return app.MapWorkflowApi(WorkflowApiGroups.Legacy, authorizationPolicy: null, options =>
        {
            options.AllowAnonymous = true;
            options.AllowTenantHeader = true;
#pragma warning disable CS0618 // the obsolete overload keeps the obsolete order, on purpose
            options.HeaderOverridesClaim = true;
#pragma warning restore CS0618
        });
    }

    private static void MapDiagnostics(IEndpointRouteBuilder app)
    {
        app.MapGet("/diagnostics/metrics", async (HttpContext http, IInstanceStore instances, IApprovalStore approvals, CancellationToken ct) =>
        {
            string tenant = http.CallerTenant();
            Page<WorkflowInstance> active = await instances.QueryAsync(new InstanceQuery { TenantId = tenant, Statuses = [InstanceStatus.Running] }, ct);
            Page<WorkflowInstance> completed = await instances.QueryAsync(new InstanceQuery { TenantId = tenant, Statuses = [InstanceStatus.Completed] }, ct);
            Page<WorkflowInstance> failed = await instances.QueryAsync(new InstanceQuery { TenantId = tenant, Statuses = [InstanceStatus.Failed, InstanceStatus.DeadStopped] }, ct);
            Page<WorkflowInstance> pending = await instances.QueryAsync(new InstanceQuery { TenantId = tenant, Statuses = [InstanceStatus.Pending, InstanceStatus.RetryScheduled, InstanceStatus.Dispatchable] }, ct);
            IReadOnlyList<ApprovalRequest> pendingApprovals = await approvals.QueryPendingAsync(tenant, null, 1000, ct);

            return Results.Ok(new
            {
                activeInstances = active.Total,
                completedInstances = completed.Total,
                failedInstances = failed.Total,
                awaitingApproval = pendingApprovals.Count,
                pendingInstances = pending.Total,
                throughputPerMinute = 0.0,
                errorRate = 0.0
            });
        });
    }

    private static void MapCatalog(IEndpointRouteBuilder app)
    {
        app.MapGet("/workflows", (IWorkflowRegistry registry) => Results.Ok(
            registry.All.Select(d => new
            {
                name = d.Name,
                version = d.Version,
                contextType = d.ContextType.Name,
                resultType = d.ResultType.Name
            })));

        app.MapGet("/workflows/{name}", (string name, IWorkflowRegistry registry) =>
        {
            IReadOnlyList<WorkflowDescriptor> versions = registry.VersionsOf(name);
            return versions.Count == 0
                ? Results.NotFound()
                : Results.Ok(new
                {
                    name,
                    versions = versions.Select(v => new
                    {
                        version = v.Version,
                        contextType = v.ContextType.Name,
                        resultType = v.ResultType.Name,

                        // Where this version was authored. "compiled" is the answer for a C#
                        // definition; a document-authored one names its own front end and carries
                        // the hash of the document that produced it, so a deployment can be checked
                        // against the revision it was meant to be running.
                        source = v.Definition is IDocumentAuthoredWorkflow authored
                            ? authored.Source
                            : "compiled",
                        documentHash = v.Definition is IDocumentAuthoredWorkflow hashed
                            ? hashed.DocumentHash
                            : null,

                        // What a subscriber may expect from this workflow beyond the framework's own
                        // events — discoverable, the way node descriptors already advertise gates.
                        notifications = v.Definition is INotifyingWorkflow notifying
                            ? new
                            {
                                level = notifying.Notifications.Level.ToString(),
                                emits = notifying.Notifications.Emits
                                    .Select(e => NodeNotifier.CustomPrefix + e)
                                    .ToArray()
                            }
                            : null
                    })
                });
        });

    }

    /// <summary>
    /// The executor nodes of one workflow version, and the tenant's execution policy over them.
    /// Nodes are autonomous unless the definition declared a gate or the tenant configured one.
    /// </summary>
    private static void MapNodeConfiguration(IEndpointRouteBuilder app)
    {
        app.MapGet("/workflows/{name}/versions/{version}/nodes", async (
            string name, string version, HttpContext http, IGateConfigurationService config, CancellationToken cancellationToken) =>
            (await config.GetNodesAsync(name, version, http.CallerTenant(), cancellationToken).ConfigureAwait(false))
                .ToHttpResult());

        app.MapPut("/workflows/{name}/versions/{version}/nodes", async (
            string name, string version, NodeConfigurationRequestDto? body, HttpContext http,
            IGateConfigurationService config, CancellationToken cancellationToken) =>
        {
            if (body?.Nodes is null)
            {
                return Results.ValidationProblem(new Dictionary<string, string[]>
                {
                    ["nodes"] = ["A map of executor id to policy is required."]
                });
            }

            return (await config
                .SetNodesAsync(name, version, http.CallerTenant(), body.Nodes, http.User, cancellationToken)
                .ConfigureAwait(false))
                .ToHttpResult();
        });

        app.MapPut("/workflows/{name}/versions/{version}/nodes/{executorId}", async (
            string name, string version, string executorId, ExecutionPolicyDto? body, HttpContext http,
            IGateConfigurationService config, CancellationToken cancellationToken) =>
        {
            if (body is null)
            {
                return Results.ValidationProblem(new Dictionary<string, string[]>
                {
                    ["mode"] = ["A policy body is required."]
                });
            }

            return (await config
                .SetNodesAsync(name, version, http.CallerTenant(),
                    new Dictionary<string, ExecutionPolicyDto> { [executorId] = body }, http.User, cancellationToken)
                .ConfigureAwait(false))
                .ToHttpResult();
        });

        app.MapDelete("/workflows/{name}/versions/{version}/nodes/{executorId}", async (
            string name, string version, string executorId, HttpContext http,
            IGateConfigurationService config, CancellationToken cancellationToken) =>
            (await config
                .ResetNodeAsync(name, version, http.CallerTenant(), executorId, http.User, cancellationToken)
                .ConfigureAwait(false))
                .ToHttpResult());
    }

    private static void MapInstances(IEndpointRouteBuilder app)
    {
        app.MapGet("/instances/{id}", async (string id, HttpContext http, IInstanceStore instances, CancellationToken cancellationToken) =>
        {
            WorkflowInstance? instance = await instances.ForCallerAsync(id, http, cancellationToken).ConfigureAwait(false);
            return instance is null ? Results.NotFound() : Results.Ok(instance.ToDto());
        });

        // The instance's state as its own workflow defines it: lifecycle status plus, for a workflow
        // that declares an audit record, the record built so far — grouped by the sections the
        // definition declared, so the presentation follows the declaration rather than this file
        // knowing anything about a particular workflow.
        app.MapGet("/workflows/{name}/instances/{id}/state", async (
            string name,
            string id,
            [FromQuery] string? section,
            HttpContext http,
            IInstanceStore instances,
            IWorkflowRegistry registry,
            IAuditRecordStore auditRecords,
            CancellationToken cancellationToken) =>
        {
            WorkflowInstance? instance = await instances.ForCallerAsync(id, http, cancellationToken).ConfigureAwait(false);

            // A mismatched workflow name is a wrong URL, not a different resource — reading an
            // instance through another workflow's route would make the route meaningless.
            if (instance is null || !string.Equals(instance.WorkflowName, name, StringComparison.OrdinalIgnoreCase))
            {
                return Results.NotFound();
            }

            WorkflowDescriptor? descriptor = await registry
                .ResolveAsync(instance.WorkflowName, instance.WorkflowVersion, instance.TenantId, cancellationToken)
                .ConfigureAwait(false);

            AuditRecordDefinition? definition =
                descriptor?.Definition is IAuditedWorkflowDefinition audited ? audited.AuditRecord : null;

            AuditRecordDocument? document = definition is null
                ? null
                : await auditRecords.GetAsync(id, cancellationToken).ConfigureAwait(false);

            return Results.Ok(new
            {
                instance = instance.ToDto(),
                audit = BuildAuditState(definition, document, section)
            });
        })
        .WithName("GetWorkflowInstanceState")
        .WithSummary("Lifecycle status and the workflow's own audit record for one instance.");

        app.MapGet("/instances", async (
            [FromQuery] string? status,
            [FromQuery] string? workflow,
            [FromQuery] string? correlationId,
            [FromQuery] int? limit,
            [FromQuery] int? offset,
            HttpContext http,
            IInstanceStore instances,
            CancellationToken cancellationToken) =>
        {
            InstanceStatus[]? statuses = status?
                .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                .Select(s => Enum.TryParse(s, ignoreCase: true, out InstanceStatus parsed) ? parsed : (InstanceStatus?)null)
                .Where(s => s is not null)
                .Select(s => s!.Value)
                .ToArray();

            Page<WorkflowInstance> page = await instances.QueryAsync(new InstanceQuery
            {
                TenantId = http.CallerTenant(),
                Statuses = statuses is { Length: > 0 } ? statuses : null,
                WorkflowName = workflow,
                CorrelationId = correlationId,
                Limit = Math.Clamp(limit ?? 50, 1, 200),
                Offset = Math.Max(0, offset ?? 0)
            }, cancellationToken).ConfigureAwait(false);

            return Results.Ok(new { items = page.Items.Select(i => i.ToDto()), total = page.Total });
        });

        app.MapGet("/instances/{id}/logs", async (
            string id, [FromQuery] string? level, [FromQuery] string? executorId, [FromQuery] int? limit,
            HttpContext http, IInstanceStore instances, ILogStore logs, CancellationToken cancellationToken) =>
        {
            if (await instances.ForCallerAsync(id, http, cancellationToken).ConfigureAwait(false) is null)
            {
                return Results.NotFound();
            }

            IReadOnlyList<InstanceLogEntry> entries = await logs
                .QueryAsync(id, level, executorId, Math.Clamp(limit ?? 200, 1, 1000), cancellationToken)
                .ConfigureAwait(false);

            return Results.Ok(new { items = entries });
        });

        app.MapGet("/instances/{id}/checkpoints", async (
            string id, HttpContext http, IInstanceStore instances, ICheckpointDescriber checkpoints, CancellationToken cancellationToken) =>
            await instances.ForCallerAsync(id, http, cancellationToken).ConfigureAwait(false) is null
                ? Results.NotFound()
                : Results.Ok(new
                {
                    items = checkpoints.Describe(id).Select(c => new
                    {
                        checkpointId = c.CheckpointId,
                        sizeBytes = c.SizeBytes,
                        committedAt = c.CommittedAt
                    })
                }));
    }

    private static void MapEvents(IEndpointRouteBuilder app)
    {
        // Pull the same events the SSE stream delivers, in the same shape.
        app.MapGet("/instances/{id}/events/history", async (
            string id,
            [FromQuery] long? from,
            [FromQuery] long? to,
            [FromQuery] int? limit,
            [FromQuery] string? types,
            [FromQuery] string? format,
            HttpContext http,
            IInstanceStore instances,
            IEventStore store,
            CancellationToken cancellationToken) =>
        {
            if (await instances.ForCallerAsync(id, http, cancellationToken).ConfigureAwait(false) is null)
            {
                return Results.NotFound();
            }

            string[]? typeFilter = types?
                .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

            Page<EventEnvelope> page = await store.QueryAsync(
                new EventQuery(id, from ?? 0, to, Math.Clamp(limit ?? 100, 1, 1000), typeFilter), cancellationToken)
                .ConfigureAwait(false);

            if (string.Equals(format, "sse", StringComparison.OrdinalIgnoreCase))
            {
                http.Response.ContentType = "text/event-stream";
                foreach (EventEnvelope envelope in page.Items)
                {
                    await Sse.WriteEventAsync(http.Response, envelope, cancellationToken).ConfigureAwait(false);
                }
                return Results.Empty;
            }

            return Results.Ok(new { items = page.Items, total = page.Total, nextCursor = page.NextCursor });
        });

        app.MapGet("/instances/{id}/events", async (
            string id, HttpContext http, IInstanceStore instances, IEventStore store,
            IServiceProvider services, CancellationToken cancellationToken) =>
        {
            WorkflowInstance? instance = await instances.ForCallerAsync(id, http, cancellationToken).ConfigureAwait(false);
            if (instance is null)
            {
                return Results.NotFound();
            }

            // A log-only workflow would hold this stream open and never write to it, which a client
            // cannot tell apart from a stalled run. Refuse, and say where the events actually are.
            if (await NotificationsOfAsync(services, instance, cancellationToken).ConfigureAwait(false) is { IsLogOnly: true })
            {
                return Results.Problem(
                    title: "This workflow does not stream events",
                    detail: $"'{instance.WorkflowName}' is configured for log-only delivery. Read its events at " +
                            $"/v2/workflows/{instance.WorkflowName}/instances/{id}/events.",
                    statusCode: StatusCodes.Status409Conflict);
            }

            long from = 0;
            string? lastEventId = http.Request.Headers["Last-Event-ID"].FirstOrDefault();
            if (long.TryParse(lastEventId, out long parsed))
            {
                from = parsed;
            }

            SseOptions sse = services.GetService<Microsoft.Extensions.Options.IOptions<WorkflowHostOptions>>()?.Value.Sse ?? new SseOptions();
            using IDisposable? slot = SseSubscribers.TryEnter(id, sse.MaxSubscribersPerInstance);
            if (slot is null)
            {
                return Results.Problem(
                    title: "Too many live streams for this instance",
                    detail: $"This process serves at most {sse.MaxSubscribersPerInstance} live streams of one instance.",
                    statusCode: StatusCodes.Status429TooManyRequests);
            }

            var bus = services.GetService<INotificationBus>();
            await Sse.StreamAsync(http, id, from, instance.Status.IsTerminal(), store, bus, cancellationToken,
                    TimeSpan.FromSeconds(Math.Max(1, sse.HeartbeatSeconds)))
                .ConfigureAwait(false);

            return Results.Empty;
        });

        app.MapGet("/instances/{id}/graph", async (
            string id, HttpContext http, IInstanceStore instances, IEventStore store, CancellationToken cancellationToken) =>
        {
            WorkflowInstance? instance = await instances.ForCallerAsync(id, http, cancellationToken).ConfigureAwait(false);
            if (instance is null)
            {
                return Results.NotFound();
            }

            var events = new List<EventEnvelope>();
            await foreach (EventEnvelope envelope in store.ReadAsync(id, 0, cancellationToken).ConfigureAwait(false))
            {
                events.Add(envelope);
            }

            NodeStates states = NodeStateProjector.Project(events);

            return Results.Ok(new
            {
                instanceId = id,
                status = instance.Status.ToString(),
                nodes = states.States.ToDictionary(kv => kv.Key, kv => kv.Value.ToString()),
                traversedEdges = states.TraversedEdges.Select(e => new { from = e.From, to = e.To }),
                currentExecutorIds = states.Executing,
                failedExecutorIds = states.Failed
            });
        });
    }

    private static void MapControl(IEndpointRouteBuilder app)
    {
        app.MapPost("/instances/{id}/cancel", async (
            string id, CancelRequestDto? body, HttpContext http, IInstanceControl control, CancellationToken cancellationToken) =>
            (await control.CancelAsync(id, body?.Reason, http.User, http.CallerTenant(), cancellationToken).ConfigureAwait(false)).ToHttpResult());

        app.MapPost("/instances/{id}/rerun", async (
            string id, RerunRequestDto? body, HttpContext http, IInstanceControl control, CancellationToken cancellationToken) =>
        {
            RerunMode mode = string.Equals(body?.Mode, "resume", StringComparison.OrdinalIgnoreCase)
                ? RerunMode.Resume
                : RerunMode.Restart;   // safe default: a new instance, source untouched

            ControlResult result = mode == RerunMode.Resume
                ? await control.ResumeAsync(id, body?.FromCheckpointId, body?.Reason, http.User, http.CallerTenant(), cancellationToken).ConfigureAwait(false)
                : await control.RestartAsync(id, body?.Context, body?.Reason, http.User, http.CallerTenant(), cancellationToken).ConfigureAwait(false);

            return result.ToHttpResult();
        });

        app.MapPost("/instances/{id}/retry", async (
            string id, CancelRequestDto? body, HttpContext http, IInstanceControl control, CancellationToken cancellationToken) =>
            (await control.RetryNowAsync(id, body?.Reason, http.User, http.CallerTenant(), cancellationToken).ConfigureAwait(false)).ToHttpResult());

        app.MapPost("/instances/{id}/suspend", async (
            string id, CancelRequestDto? body, HttpContext http, IInstanceControl control, CancellationToken cancellationToken) =>
            (await control.SuspendAsync(id, body?.Reason, http.User, http.CallerTenant(), cancellationToken).ConfigureAwait(false)).ToHttpResult());

        app.MapPost("/instances/{id}/resume", async (
            string id, CancelRequestDto? body, HttpContext http, IInstanceControl control, CancellationToken cancellationToken) =>
            (await control.ResumeSuspendedAsync(id, body?.Reason, http.User, http.CallerTenant(), cancellationToken).ConfigureAwait(false)).ToHttpResult());

        app.MapGet("/instances/{id}/requests", async (
            string id, HttpContext http, IInstanceStore instances, IExternalRequestStore requests, CancellationToken cancellationToken) =>
            await instances.ForCallerAsync(id, http, cancellationToken).ConfigureAwait(false) is null
                ? Results.NotFound()
                : Results.Ok(new
                {
                    items = (await requests.ListForInstanceAsync(id, cancellationToken).ConfigureAwait(false))
                        .Select(request => request.ToDto())
                }));

        app.MapPost("/instances/{id}/requests/{requestId}/response", async (
            string id, string requestId, RespondRequestDto body, HttpContext http, IInstanceControl control,
            CancellationToken cancellationToken) =>
            (await control.RespondAsync(id, requestId, body.Response, http.User, http.CallerTenant(), cancellationToken).ConfigureAwait(false)).ToHttpResult());
    }

    private static void MapApprovals(IEndpointRouteBuilder app)
    {
        app.MapGet("/instances/{id}/approvals", async (
            string id, HttpContext http, IInstanceStore instances, IApprovalStore approvals, CancellationToken cancellationToken) =>
            await instances.ForCallerAsync(id, http, cancellationToken).ConfigureAwait(false) is null
                ? Results.NotFound()
                : Results.Ok(new
                {
                    items = (await approvals.ListForInstanceAsync(id, cancellationToken).ConfigureAwait(false))
                        .Select(a => a.ToDto())
                }));

        app.MapGet("/approvals", async (
            [FromQuery] string? assignee, [FromQuery] int? limit,
            HttpContext http, IApprovalStore approvals, CancellationToken cancellationToken) =>
        {
            string[]? assignees = assignee is { Length: > 0 } ? [assignee] : null;

            IReadOnlyList<ApprovalRequest> pending = await approvals
                .QueryPendingAsync(http.CallerTenant(), assignees, Math.Clamp(limit ?? 50, 1, 200), cancellationToken)
                .ConfigureAwait(false);

            return Results.Ok(new { items = pending.Select(a => a.ToDto()) });
        });

        app.MapGet("/approvals/{approvalId}", async (
            string approvalId, HttpContext http, IApprovalStore approvals, CancellationToken cancellationToken) =>
        {
            ApprovalRequest? approval = await approvals.GetAsync(approvalId, cancellationToken).ConfigureAwait(false);
            return approval is null || !string.Equals(approval.TenantId, http.CallerTenant(), StringComparison.Ordinal)
                ? Results.NotFound()
                : Results.Ok(approval.ToDto());
        });

        app.MapPost("/approvals/{approvalId}/decision", async (
            string approvalId, DecisionRequestDto body, HttpContext http,
            IApprovalService approvals, CancellationToken cancellationToken) =>
        {
            if (!TryParseOutcome(body?.Decision, out ApprovalOutcomeKind outcome))
            {
                return Results.ValidationProblem(new Dictionary<string, string[]>
                {
                    ["decision"] = ["Must be one of: approve, reject, approve_with_modification."]
                });
            }

            DecisionResult result = await approvals.ApplyDecisionAsync(approvalId, new ApprovalDecisionInput
            {
                Decision = outcome,
                Comment = body!.Comment,
                ModifiedInput = body.ModifiedInput
            }, http.User, http.CallerTenant(), cancellationToken).ConfigureAwait(false);

            return result.Kind switch
            {
                DecisionResultKind.Accepted => Results.Accepted(),
                DecisionResultKind.QuorumPending => Results.Accepted(value: new { detail = result.Detail }),
                DecisionResultKind.NotFound => Results.NotFound(),
                DecisionResultKind.Forbidden => Results.Problem(
                    title: "Not authorized to decide", detail: result.Detail, statusCode: StatusCodes.Status403Forbidden),
                DecisionResultKind.InvalidModification => Results.Problem(
                    title: "Modification not permitted", detail: result.Detail, statusCode: StatusCodes.Status400BadRequest),
                _ => Results.Problem(
                    title: "Approval already decided", detail: result.Detail, statusCode: StatusCodes.Status409Conflict)
            };
        });

    }

    private static void MapStart(IEndpointRouteBuilder app)
    {
        app.MapPost("/workflows/{name}/instances", async (
            string name,
            string? version,
            StartInstanceRequest body,
            HttpContext http,
            IInstanceLauncher launcher,
            CancellationToken cancellationToken) =>
        {
            string tenantId = http.CallerTenant();
            string? idempotencyKey = http.Request.Headers["Idempotency-Key"].FirstOrDefault();

            // The initiator is whoever is authenticated, whatever the body says: segregation of duties
            // compares approvers with it, so a caller must not be able to name somebody else.
            StartInstanceRequest request = body ?? new StartInstanceRequest();
            if (http.User?.Identity?.IsAuthenticated == true)
            {
                request = request with
                {
                    InitiatorId = http.User.FindFirst(System.Security.Claims.ClaimTypes.NameIdentifier)?.Value
                                  ?? http.User.FindFirst("sub")?.Value
                                  ?? http.User.Identity?.Name
                };
            }

            StartResult result = await launcher
                .StartAsync(name, version, request, tenantId, idempotencyKey, cancellationToken)
                .ConfigureAwait(false);

            switch (result.Kind)
            {
                case StartResultKind.UnknownWorkflow:
                    return Results.Problem(
                        title: "Unknown workflow",
                        detail: $"No workflow named '{name}'{(version is null ? "" : $" at version '{version}'")} is registered.",
                        statusCode: StatusCodes.Status404NotFound);

                case StartResultKind.InvalidContext:
                    return Results.ValidationProblem(result.Errors!.ToDictionary(kv => kv.Key, kv => kv.Value));

                case StartResultKind.Duplicate:
                    // Idempotent replay returns the original instance rather than creating a second.
                    return Results.Accepted(
                        $"/instances/{result.Instance!.InstanceId}", result.Instance.ToDto());

                default:
                    break;
            }

            string? prefer = http.Request.Headers["Prefer"].FirstOrDefault();
            if (PreferParser.TryGetWait(prefer, out int wait))
            {
                WorkflowInstance? completed = await launcher.WaitForTerminalAsync(
                    result.Instance!.InstanceId, TimeSpan.FromSeconds(Math.Min(wait, 60)), cancellationToken)
                    .ConfigureAwait(false);

                if (completed is not null)
                {
                    return Results.Ok(completed.ToDto());
                }
            }

            return Results.Accepted($"/instances/{result.Instance!.InstanceId}", result.Instance.ToDto());
        });

    }

    private static void MapDomainEvents(IEndpointRouteBuilder app)
    {
        // Publishes a domain message from outside the engine, so an external system can start or
        // resume a workflow without knowing which one is listening. Scoped Local by default: crossing
        // the service boundary is something a caller asks for, not something an endpoint decides.
        app.MapPost("/events", async (
            PublishEventRequestDto body,
            HttpContext http,
            IDomainEventBroker broker,
            CancellationToken cancellationToken) =>
        {
            if (body is null)
            {
                return Results.ValidationProblem(new Dictionary<string, string[]>
                {
                    ["topic"] = ["A topic is required."]
                });
            }

            if (!TopicPattern.IsValidTopic(body.Topic, out string? topicError))
            {
                return Results.ValidationProblem(new Dictionary<string, string[]>
                {
                    ["topic"] = [topicError!]
                });
            }

            if (!Enum.TryParse(body.Scope ?? nameof(DeliveryScope.Local), ignoreCase: true, out DeliveryScope scope))
            {
                return Results.ValidationProblem(new Dictionary<string, string[]>
                {
                    ["scope"] = [$"Must be one of: {nameof(DeliveryScope.Local)}, {nameof(DeliveryScope.Distributed)}."]
                });
            }

            if (scope == DeliveryScope.Distributed && !broker.Capabilities.SupportsDistributed)
            {
                return Results.Problem(
                    title: "Distributed delivery is not configured",
                    detail: "The registered broker delivers within this service only. Publish as Local, " +
                            "or configure a distributed broker.",
                    statusCode: StatusCodes.Status400BadRequest);
            }

            // An idempotency key becomes the message id, so a retried publish is the same message
            // rather than a second one — consumers deduplicate on it.
            string messageId = http.Request.Headers["Idempotency-Key"].FirstOrDefault() is { Length: > 0 } key
                ? key
                : IdGenerator.NewId("msg");

            var message = new DomainEventMessage
            {
                MessageId = messageId,
                Topic = body.Topic!,
                PayloadJson = body.Payload?.GetRawText() ?? "{}",
                Scope = scope,
                CorrelationKey = body.CorrelationKey,
                TenantId = http.CallerTenant()
            };

            await broker.PublishAsync(message, cancellationToken).ConfigureAwait(false);

            return Results.Accepted(value: new { messageId = message.MessageId, topic = message.Topic });
        });

        // The event log as a queryable record rather than a stream. This is the read path for a
        // log-only workflow, and works just as well for a streamed one — the same rows either way.
        // Scoped by workflow name, matching the instance-state route, so the caller states which
        // workflow they believe they are reading and a mismatch is caught rather than assumed.
        app.MapGet("/v2/workflows/{name}/instances/{id}/events", async (
            string name,
            string id,
            [FromQuery] long? from,
            [FromQuery] long? to,
            [FromQuery] int? limit,
            [FromQuery] string? types,
            HttpContext http,
            IInstanceStore instances,
            IEventStore store,
            CancellationToken cancellationToken) =>
        {
            WorkflowInstance? instance = await instances.ForCallerAsync(id, http, cancellationToken).ConfigureAwait(false);
            if (instance is null)
            {
                return Results.NotFound();
            }

            if (!string.Equals(instance.WorkflowName, name, StringComparison.OrdinalIgnoreCase))
            {
                return Results.Problem(
                    title: "Workflow mismatch",
                    detail: $"Instance '{id}' belongs to '{instance.WorkflowName}', not '{name}'.",
                    statusCode: StatusCodes.Status404NotFound);
            }

            string[]? typeFilter = types?
                .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

            Page<EventEnvelope> page = await store.QueryAsync(
                new EventQuery(id, from ?? 0, to, Math.Clamp(limit ?? 100, 1, 1000), typeFilter), cancellationToken)
                .ConfigureAwait(false);

            return Results.Ok(new
            {
                instanceId = id,
                workflowName = instance.WorkflowName,
                workflowVersion = instance.WorkflowVersion,
                tenantId = instance.TenantId,
                total = page.Total,
                nextCursor = page.NextCursor,

                // WorkflowName is denormalised onto each row too, so a caller collecting events from
                // several instances keeps the attribution without carrying the envelope's context.
                items = page.Items.Select(e => new EventLogDto(
                    e.InstanceId, e.WorkflowName ?? instance.WorkflowName, e.Sequence, e.EventType,
                    e.ExecutorId, e.Superstep, e.TenantId, e.PayloadJson, e.OccurredAt))
            });
        });

    }

    private static void MapSubscriptions(IEndpointRouteBuilder app)
    {
        // What is listening, and what is waiting. An instance parked on an event with no visible
        // reason is the worst version of this feature.
        app.MapGet("/subscriptions", async (
            [FromQuery] string? instanceId,
            [FromQuery] string? topic,
            [FromQuery] string? kind,
            [FromQuery] bool? pendingOnly,
            [FromQuery] int? limit,
            HttpContext http,
            IDomainEventSubscriptionStore subscriptions,
            CancellationToken cancellationToken) =>
        {
            DomainSubscriptionKind? parsedKind = null;
            if (kind is { Length: > 0 })
            {
                if (!Enum.TryParse(kind, ignoreCase: true, out DomainSubscriptionKind value))
                {
                    return Results.ValidationProblem(new Dictionary<string, string[]>
                    {
                        ["kind"] = [$"Must be one of: {nameof(DomainSubscriptionKind.Trigger)}, {nameof(DomainSubscriptionKind.Wait)}."]
                    });
                }
                parsedKind = value;
            }

            if (topic is { Length: > 0 } && !TopicPattern.IsValidTopic(topic, out string? topicError))
            {
                return Results.ValidationProblem(new Dictionary<string, string[]> { ["topic"] = [topicError!] });
            }

            IReadOnlyList<DomainEventSubscription> items = await subscriptions.QueryAsync(new DomainSubscriptionQuery
            {
                InstanceId = instanceId,
                Topic = topic,
                Kind = parsedKind,
                PendingOnly = pendingOnly ?? false,
                Limit = Math.Clamp(limit ?? 50, 1, 200)
            }, cancellationToken).ConfigureAwait(false);

            // The caller's tenant's subscriptions, and the host's own triggers, which belong to none.
            string tenant = http.CallerTenant();
            return Results.Ok(new
            {
                items = items
                    .Where(s => s.TenantId is null || string.Equals(s.TenantId, tenant, StringComparison.Ordinal))
                    .Select(s => s.ToDto())
            });
        });
    }

    /// <summary>
    /// Shapes an audit record for the wire. The declared sections drive the shape — every declared
    /// section appears, empty ones included, so a caller can see what the workflow has yet to record
    /// as readily as what it has. Undeclared entries are ignored the same way the recorder refuses
    /// them. Returns null when the workflow keeps no record at all.
    /// </summary>
    private static object? BuildAuditState(
        AuditRecordDefinition? definition, AuditRecordDocument? document, string? sectionFilter)
    {
        if (definition is null) return null;

        string[]? wanted = sectionFilter?
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

        IEnumerable<AuditSectionDefinition> sections = definition.Sections;
        if (wanted is { Length: > 0 })
        {
            sections = sections.Where(s => wanted.Contains(s.Kind, StringComparer.OrdinalIgnoreCase));
        }

        var shaped = sections.Select(s => new
        {
            s.Kind,
            s.Description,
            s.Multiple,
            entries = (document?.Entries ?? [])
                .Where(e => string.Equals(e.SectionKind, s.Kind, StringComparison.OrdinalIgnoreCase))
                .OrderBy(e => e.Sequence)
                .Select(e => new { e.Key, e.Sequence, e.RecordedUtc, payload = ParseJson(e.PayloadJson) })
        });

        return new
        {
            rootKind = definition.RootKind,
            definition.Description,
            // Null until the workflow opens the record — the shape is known from the definition
            // before any run has recorded anything against it.
            rootKey = document?.Root.RootKey,
            status = document?.Root.Status,
            openedUtc = document?.Root.OpenedUtc,
            closedUtc = document?.Root.ClosedUtc,
            attributes = document is null ? null : ParseJson(document.Root.AttributesJson),
            sections = shaped
        };
    }

    /// <summary>
    /// Payloads are stored as JSON text. Re-emitting them as elements keeps the response readable
    /// rather than nesting escaped strings inside it.
    /// </summary>
    private static JsonElement? ParseJson(string json)
    {
        if (string.IsNullOrWhiteSpace(json)) return null;

        try
        {
            return JsonDocument.Parse(json).RootElement.Clone();
        }
        catch (JsonException)
        {
            return null;
        }
    }

    internal static bool TryParseOutcome(string? value, out ApprovalOutcomeKind outcome)
    {
        switch (value?.ToLowerInvariant())
        {
            case "approve":
                outcome = ApprovalOutcomeKind.Approve;
                return true;
            case "reject":
                outcome = ApprovalOutcomeKind.Reject;
                return true;
            case "approve_with_modification":
            case "approvewithmodification":
                outcome = ApprovalOutcomeKind.ApproveWithModification;
                return true;
            default:
                outcome = default;
                return false;
        }
    }

    public static InstanceDto ToDto(this WorkflowInstance instance) => new(
        instance.InstanceId, instance.WorkflowName, instance.WorkflowVersion, instance.Status.ToString(),
        instance.TenantId, instance.AttemptCount, instance.TerminalReason, instance.CorrelationId,
        instance.RerunOfInstanceId, instance.CreatedAt, instance.CompletedAt);

    public static ExternalRequestDto ToDto(this ExternalRequestRecord request) => new(
        request.RequestId, request.PortId, request.State.ToString(),
        request.RequestJson is null ? null : JsonSerializer.Deserialize<JsonElement>(request.RequestJson),
        request.ResponseJson is null ? null : JsonSerializer.Deserialize<JsonElement>(request.ResponseJson),
        request.AnsweredBy, request.CreatedAt, request.AnsweredAt,
        $"/instances/{request.InstanceId}/requests/{request.RequestId}/response");

    public static ApprovalDto ToDto(this ApprovalRequest approval) => new(
        approval.ApprovalId, approval.InstanceId, approval.ExecutorId, approval.Reason, approval.State.ToString(),
        approval.Assignees, approval.RequiredApprovers, approval.AllowModification, approval.CreatedAt,
        approval.ExpiresAt, $"/approvals/{approval.ApprovalId}/decision");

    /// <summary>
    /// The notification policy the instance's own workflow version declared, or null when it
    /// declared none. Resolved by the instance's version, not the newest, so an in-flight run keeps
    /// the behaviour it started under.
    /// </summary>
    private static async ValueTask<NotificationPolicy?> NotificationsOfAsync(
        IServiceProvider services, WorkflowInstance instance, CancellationToken cancellationToken)
    {
        if (services.GetService<IWorkflowRegistry>() is not { } registry)
        {
            return null;
        }

        WorkflowDescriptor? descriptor = await registry
            .ResolveAsync(instance.WorkflowName, instance.WorkflowVersion, instance.TenantId, cancellationToken)
            .ConfigureAwait(false);

        return descriptor?.Definition is INotifyingWorkflow notifying ? notifying.Notifications : null;
    }

    /// <summary>
    /// The delivered payload is deliberately absent: it is domain data that has already been
    /// redacted on its way to the event stream, and repeating it unredacted here would undo that.
    /// </summary>
    public static SubscriptionDto ToDto(this DomainEventSubscription subscription) => new(
        subscription.SubscriptionId, subscription.Kind.ToString(), subscription.TopicFilter,
        subscription.CorrelationKey, subscription.TenantId, subscription.InstanceId, subscription.ExecutorId,
        subscription.WorkflowName, subscription.IsSatisfied, subscription.ExpiresAt, subscription.CreatedAt);

    public static IResult ToHttpResult(this GateConfigResult result) => result.Kind switch
    {
        GateConfigResultKind.Ok => Results.Ok(result.Nodes),
        GateConfigResultKind.UnknownWorkflow => Results.NotFound(),
        GateConfigResultKind.UnknownExecutor => Results.Problem(
            title: "Unknown executor", detail: result.Detail, statusCode: StatusCodes.Status404NotFound),
        GateConfigResultKind.NotConfigurable => Results.Problem(
            title: "Executor is not configurable", detail: result.Detail, statusCode: StatusCodes.Status400BadRequest),
        GateConfigResultKind.Rejected => Results.Problem(
            title: "Policy rejected by the workflow definition", detail: result.Detail,
            statusCode: StatusCodes.Status409Conflict),
        _ => Results.ValidationProblem(
            result.Errors?.ToDictionary(kv => kv.Key, kv => kv.Value) ?? new Dictionary<string, string[]>())
    };

    public static IResult ToHttpResult(this ControlResult result) => result.Kind switch
    {
        ControlResultKind.Accepted => Results.Accepted(
            result.Instance is null ? null : $"/instances/{result.Instance.InstanceId}",
            result.Instance?.ToDto()),
        ControlResultKind.NotFound => Results.NotFound(),
        ControlResultKind.AlreadyTerminal => Results.Problem(
            title: "Instance already terminal", detail: result.Detail, statusCode: StatusCodes.Status409Conflict),
        ControlResultKind.NotResumable => Results.Problem(
            title: "Instance is not resumable", detail: result.Detail, statusCode: StatusCodes.Status409Conflict),
        ControlResultKind.UnknownWorkflow => Results.Problem(
            title: "Workflow unavailable", detail: result.Detail, statusCode: StatusCodes.Status409Conflict),
        ControlResultKind.AlreadyAnswered => Results.Problem(
            title: "Request already answered", detail: result.Detail, statusCode: StatusCodes.Status409Conflict),
        _ => Results.Problem(
            title: "Invalid state for this action", detail: result.Detail, statusCode: StatusCodes.Status409Conflict)
    };

    /// <summary>The tenant of a request as Prism AI Workflow 1.0 read it: the header over the claim.</summary>
    [Obsolete("Use CallerTenant, which takes the claim over the header and honours WorkflowApiOptions.")]
    public static string TenantId(this HttpContext http)
        => http.Request.Headers[WorkflowApiOptions.TenantHeader].FirstOrDefault()
           ?? http.User?.FindFirst(WorkflowApiOptions.TenantClaim)?.Value
           ?? Tenancy.Default;

    /// <summary>
    /// The caller's tenant, as the route group resolved it: the <c>tenant_id</c> claim; the
    /// <c>X-Tenant-Id</c> header only where no claim is present and the host allowed it; else the
    /// default tenant.
    /// </summary>
    public static string CallerTenant(this HttpContext http)
    {
        ArgumentNullException.ThrowIfNull(http);
        return http.Items.TryGetValue(TenantScopeFilter.ItemKey, out object? tenant) && tenant is string resolved
            ? resolved
            : TenantScopeFilter.Resolve(http, new WorkflowApiOptions());
    }

    /// <summary>The instance when it is the caller's tenant's; another tenant's reads as absent.</summary>
    internal static async ValueTask<WorkflowInstance?> ForCallerAsync(
        this IInstanceStore instances, string instanceId, HttpContext http, CancellationToken cancellationToken)
    {
        WorkflowInstance? instance = await instances.GetAsync(instanceId, cancellationToken).ConfigureAwait(false);
        return instance is not null && string.Equals(instance.TenantId, http.CallerTenant(), StringComparison.Ordinal)
            ? instance
            : null;
    }

    public static IResult ToHttpResult(this ErasureResult result) => result.Kind switch
    {
        ErasureResultKind.Erased => Results.Ok(new { removed = result.Removed, total = result.Total }),
        ErasureResultKind.NotFound => Results.NotFound(),
        ErasureResultKind.Running => Results.Problem(
            title: "Instance is running", detail: result.Detail, statusCode: StatusCodes.Status409Conflict),
        _ => Results.Problem(
            title: "Erasure is not supported by a registered store", detail: result.Detail,
            statusCode: StatusCodes.Status501NotImplemented)
    };

    private static void MapAdministration(IEndpointRouteBuilder app, WorkflowApiOptions options)
    {
        // Erasure on request, for one instance of the caller's tenant.
        app.MapDelete("/instances/{id}", async (
            string id, HttpContext http, IInstanceEraser eraser, CancellationToken cancellationToken) =>
        {
            if (!Allowed(http, options, options.ErasePermission))
            {
                return Results.Problem(title: "Not permitted", detail: $"Erasing an instance needs '{options.ErasePermission}'.",
                    statusCode: StatusCodes.Status403Forbidden);
            }

            return (await eraser.EraseInstanceAsync(id, http.CallerTenant(), ActorOf(http), cancellationToken).ConfigureAwait(false))
                .ToHttpResult();
        });

        // Erasure of a whole tenant: offboarding. Only the caller's own tenant, and only with the permission.
        app.MapDelete("/tenants/{tenantId}", async (
            string tenantId, HttpContext http, IInstanceEraser eraser, CancellationToken cancellationToken) =>
        {
            if (!Allowed(http, options, options.TenantErasePermission))
            {
                return Results.Problem(title: "Not permitted", detail: $"Erasing a tenant needs '{options.TenantErasePermission}'.",
                    statusCode: StatusCodes.Status403Forbidden);
            }

            if (!string.Equals(tenantId, http.CallerTenant(), StringComparison.Ordinal) && !options.AllowCrossTenantErasure)
            {
                return Results.NotFound();
            }

            if (!Tenancy.CanOwnInstance(tenantId))
            {
                return Results.ValidationProblem(new Dictionary<string, string[]>
                {
                    ["tenantId"] = [$"'{tenantId}' is not a tenant."]
                });
            }

            return (await eraser.EraseTenantAsync(tenantId, ActorOf(http), cancellationToken).ConfigureAwait(false)).ToHttpResult();
        });
    }

    /// <summary>
    /// A development host mapped anonymously lets an anonymous caller through; otherwise the permission is
    /// required of an authenticated caller.
    /// </summary>
    private static bool Allowed(HttpContext http, WorkflowApiOptions options, string? permission)
    {
        bool authenticated = http.User?.Identity?.IsAuthenticated == true;
        return permission is not { Length: > 0 }
               || (!authenticated && options.AllowAnonymous && options.AuthorizationPolicy is null)
               || (authenticated && ApprovalCoordinator.HoldsPermission(http.User!, permission));
    }

    private static string ActorOf(HttpContext http)
        => http.User?.FindFirst(System.Security.Claims.ClaimTypes.NameIdentifier)?.Value
           ?? http.User?.FindFirst("sub")?.Value
           ?? http.User?.Identity?.Name
           ?? "anonymous";
}

/// <summary>The route groups of the HTTP API, mapped separately.</summary>
[Flags]
public enum WorkflowApiGroups
{
    None = 0,

    /// <summary>Read instances: the catalog, instances, their state, logs, checkpoints, requests and graph.</summary>
    Instances = 1,

    /// <summary>Start, cancel, rerun, retry, suspend and resume instances, and answer their requests.</summary>
    Control = 2,

    /// <summary>The approval queue, one approval, and decisions.</summary>
    Approvals = 4,

    /// <summary>Read and write a tenant's gate policies.</summary>
    NodeConfiguration = 8,

    /// <summary>The event stream, the event history, and publishing a domain event.</summary>
    Events = 16,

    /// <summary>Metrics and domain-event subscriptions.</summary>
    Diagnostics = 32,

    /// <summary>Erasure of an instance and of a tenant.</summary>
    Administration = 64,

    /// <summary>What Prism AI Workflow 1.0 mapped: every group but administration.</summary>
    Legacy = Instances | Control | Approvals | NodeConfiguration | Events | Diagnostics,

    All = Legacy | Administration
}

/// <summary>Options of <see cref="Endpoints.MapWorkflowApi(IEndpointRouteBuilder, WorkflowApiGroups, string?, Action{WorkflowApiOptions}?)"/>.</summary>
public sealed class WorkflowApiOptions
{
    public const string TenantClaim = "tenant_id";
    public const string TenantHeader = "X-Tenant-Id";

    /// <summary>The host's authorisation policy, required by every route.</summary>
    public string? AuthorizationPolicy { get; set; }

    /// <summary>Lets the routes be mapped with no policy. For a development host only.</summary>
    public bool AllowAnonymous { get; set; }

    /// <summary>
    /// Honours <c>X-Tenant-Id</c> for a request that carries no <c>tenant_id</c> claim. Off by default:
    /// a header is the caller's say-so, a claim the host's.
    /// </summary>
    public bool AllowTenantHeader { get; set; }

    /// <summary>Restores the order of 1.0, where the header wins over the claim.</summary>
    [Obsolete("Lets an authenticated caller choose another tenant by header. Restores the 1.0 order for one major version.")]
    public bool HeaderOverridesClaim { get; set; }

    /// <summary>What a caller must hold to erase an instance.</summary>
    public string? ErasePermission { get; set; } = "prism.workflow.erase";

    /// <summary>What a caller must hold to erase a tenant.</summary>
    public string? TenantErasePermission { get; set; } = "prism.workflow.erase-tenant";

    /// <summary>Lets a caller erase a tenant other than its own, for an operator console.</summary>
    public bool AllowCrossTenantErasure { get; set; }
}

/// <summary>Resolves the caller's tenant and runs the route in its <see cref="TenantScope"/>.</summary>
internal sealed class TenantScopeFilter(WorkflowApiOptions options) : IEndpointFilter
{
    public const string ItemKey = "prism.workflow.tenant";

    public async ValueTask<object?> InvokeAsync(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
    {
        HttpContext http = context.HttpContext;
        string tenant = Resolve(http, options);
        http.Items[ItemKey] = tenant;

        // The all-tenants scope owns no instance; a caller that names it acts for the host, which is the
        // system scope. Only a host that lets it through its policy gets here.
        using IDisposable scope = Tenancy.IsAllTenants(tenant)
            ? TenantScope.BeginSystem("http: all-tenants caller")
            : TenantScope.Begin(tenant);
        return await next(context).ConfigureAwait(false);
    }

    public static string Resolve(HttpContext http, WorkflowApiOptions options)
    {
        string? claim = http.User?.FindFirst(WorkflowApiOptions.TenantClaim)?.Value;
        string? header = http.Request.Headers[WorkflowApiOptions.TenantHeader].FirstOrDefault();

#pragma warning disable CS0618 // the compatibility order is read here, and only here
        if (options.HeaderOverridesClaim && header is { Length: > 0 })
        {
            return header;
        }
#pragma warning restore CS0618

        if (claim is { Length: > 0 })
        {
            return claim;
        }

        return options.AllowTenantHeader && header is { Length: > 0 } ? header : Tenancy.Default;
    }
}

/// <summary>Counts the live streams this process serves per instance.</summary>
internal static class SseSubscribers
{
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, int> Counts = new(StringComparer.Ordinal);

    public static IDisposable? TryEnter(string instanceId, int max)
    {
        int now = Counts.AddOrUpdate(instanceId, 1, (_, count) => count + 1);
        if (max > 0 && now > max)
        {
            Leave(instanceId);
            return null;
        }

        return new Slot(instanceId);
    }

    private static void Leave(string instanceId)
    {
        if (Counts.AddOrUpdate(instanceId, 0, (_, count) => count - 1) <= 0)
        {
            Counts.TryRemove(KeyValuePair.Create(instanceId, 0));
        }
    }

    private sealed class Slot(string instanceId) : IDisposable
    {
        private int _left;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _left, 1) == 0)
            {
                Leave(instanceId);
            }
        }
    }
}
