using System.Text.Json;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Abstractions.Middleware;
using Microsoft.Agents.AI.Workflows;
using Microsoft.Agents.AI.Workflows.Checkpointing;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Prism.Workflows.Core;

public sealed record RunOutcome(InstanceStatus Status, object? Result, string? TerminalReason, Exception? Exception)
{
    public static RunOutcome Completed(object? result) => new(InstanceStatus.Completed, result, null, null);
}

public sealed class WorkflowRunnerDependencies
{
    public required IWorkflowRegistry Registry { get; init; }
    public required IInstanceStore Instances { get; init; }
    public required INotificationSink Events { get; init; }
    public required NotificationSequencer Sequencer { get; init; }
    public required MiddlewarePipelineFactory Pipelines { get; init; }
    public required ICheckpointStore<JsonElement> Checkpoints { get; init; }
    public IApprovalStore? Approvals { get; init; }
    public IApprovalService? ApprovalService { get; init; }

    /// <summary>
    /// Where request-port questions and their answers are kept. Without it a run that asks parks in
    /// <see cref="InstanceStatus.AwaitingInput"/> and nothing can answer it.
    /// </summary>
    public IExternalRequestStore? ExternalRequests { get; init; }
    public IGatePolicyStore? GatePolicies { get; init; }
    public IAuditStore? Audit { get; init; }

    /// <summary>
    /// Backing store for workflow audit records. Only consulted for definitions that implement
    /// <see cref="IAuditedWorkflowDefinition"/>.
    /// </summary>
    public IAuditRecordStore? AuditRecords { get; init; }

    /// <summary>Present when the host runs the event broker; used to drop waits on termination.</summary>
    public IDomainEventSubscriptionStore? EventSubscriptions { get; init; }
    public ILogStore? Logs { get; init; }
    public IServiceProvider? Services { get; init; }
    public WorkflowHostOptions Options { get; init; } = new();
    public TimeProvider Clock { get; init; } = TimeProvider.System;
    public ILogger Logger { get; init; } = NullLogger.Instance;
}

/// <summary>
/// Owns one instance's execution on one replica: builds the graph, drives the engine, translates
/// events, and applies the workflow's failure disposition.
/// </summary>
public sealed class WorkflowRunner
{
    private readonly WorkflowRunnerDependencies _deps;
    private int _currentSuperstep;

    /// <summary>
    /// The last checkpoint whose superstep the run loop has seen complete, or the one the run resumed
    /// from. Where a parked run resumes: a gate or a wait halts the engine in the middle of a superstep,
    /// and the checkpoint the engine may still commit for that superstep lacks the parked delivery.
    /// </summary>
    private string? _latestCheckpointId;

    /// <summary>
    /// Writes each checkpoint on the instance as the engine commits it, so a replica that dies
    /// between two supersteps leaves the latest one behind even when the run loop, which lags the
    /// engine, had not reached that superstep's completion yet.
    /// </summary>
    private CommittedCheckpointRecorder? _recorder;

    /// <summary>A request to stop at the next superstep boundary, from a node or from the drain.</summary>
    private readonly RunYield _yield = new();

    /// <summary>
    /// Approvals raised in this run that were pending when raised, so that the raising node halted the
    /// engine. A run that ends with any of them parks, even when they were decided before it looked:
    /// otherwise a fast decision would let the run finish with the gated node never having run.
    /// </summary>
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, byte> _haltedOn = new(StringComparer.Ordinal);

    /// <summary>Requests the engine raised in this run that have no answer yet.</summary>
    private readonly HashSet<string> _unanswered = new(StringComparer.Ordinal);
    /// <summary>
    /// Executors attached through <see cref="WorkflowBuildContext.Node(IHostExecutor, Action{ApprovalGateBuilder}?)"/>:
    /// host executors and wrapped framework executors, which may announce a delivery themselves when
    /// it parks. Fixed once the graph is built and only read afterwards.
    /// </summary>
    private readonly HashSet<string> _attached = new(StringComparer.Ordinal);

    /// <summary>
    /// Who records each delivery's <c>executor.invoked</c> for an attached executor. Normally the run
    /// loop does, from the engine's event, in stream order — after the previous node's completion,
    /// which is what the graph projection infers edges from. A delivery that parks announces itself
    /// first if the run loop has not reached its event yet, so the invocation precedes the approval.
    /// One lock covers both sides, so each delivery is recorded once whichever gets there first.
    /// </summary>
    /// <remarks>
    /// Replaces handlers announcing every delivery from inside the handler. The run loop lags the
    /// engine, so an announcement could be stored before the previous node's completion — the graph
    /// then lost the edge between them — and the queue that de-duplicated the engine's event raced the
    /// run loop and recorded some invocations twice.
    /// </remarks>
    private readonly SemaphoreSlim _invocationRecord = new(1, 1);
    private readonly Dictionary<string, int> _deliveriesStarted = new(StringComparer.Ordinal);
    private readonly Dictionary<string, int> _engineInvocationsSeen = new(StringComparer.Ordinal);
    private readonly Dictionary<string, int> _announcedThrough = new(StringComparer.Ordinal);

    /// <summary>
    /// Resolved once per run rather than per event, so the hot path is a dictionary lookup. Defaults
    /// to emitting everything when the definition declares no policy.
    /// </summary>
    private NotificationPolicy _notifications = NotificationPolicy.Default;

    public WorkflowRunner(WorkflowRunnerDependencies dependencies)
        => _deps = dependencies ?? throw new ArgumentNullException(nameof(dependencies));

    /// <summary>
    /// Asks the run to stop at the next superstep boundary: the checkpoint of the superstep in progress
    /// is committed, the instance is made claimable from it, and no further superstep starts here. The
    /// drain asks this of every run, so that a shutdown loses no superstep and waits for none.
    /// </summary>
    public void RequestYield() => _yield.Request();

    /// <summary>True once a yield has been asked for.</summary>
    public bool YieldRequested => _yield.Requested;

    public async Task<RunOutcome> RunAsync(WorkflowInstance instance, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(instance);

        // Everything this run writes is the instance's tenant's: its stores see that tenant only.
        using IDisposable scope = TenantScope.Begin(instance.TenantId);
        string runId = instance.CorrelationId ?? instance.InstanceId;
        using IDisposable run = Middlewares.Telemetry.BeginRun(runId);
        using IDisposable? logScope = _deps.Logger.BeginScope(new Dictionary<string, object?>
        {
            [Middlewares.Telemetry.TenantIdAttribute] = instance.TenantId,
            [Middlewares.Telemetry.RunIdAttribute] = runId,
            ["workflow.instance_id"] = instance.InstanceId
        });

        WorkflowDescriptor? descriptor;
        try
        {
            descriptor = await _deps.Registry
                .ResolveAsync(instance.WorkflowName, instance.WorkflowVersion, instance.TenantId, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // A source that cannot say right now is an outage, not a verdict. Left to the caller it
            // would only release the lease, and the instance would be re-claimed at once, in a loop.
            return await ScheduleRetryAsync(instance, ex, cancellationToken).ConfigureAwait(false);
        }

        // Null is the verdict: the version is gone, and no number of retries brings it back.
        if (descriptor is null)
        {
            await FinalizeAsync(instance, InstanceStatus.DeadStopped, null, "WorkflowVersionUnavailable", cancellationToken)
                .ConfigureAwait(false);
            return new RunOutcome(InstanceStatus.DeadStopped, null, "WorkflowVersionUnavailable", null);
        }

        _deps.Sequencer.Seed(instance.InstanceId, await MaxSequenceAsync(instance.InstanceId, cancellationToken).ConfigureAwait(false));

        var invocation = new WorkflowInvocationContext
        {
            InstanceId = instance.InstanceId,
            TenantId = instance.TenantId,
            WorkflowName = instance.WorkflowName,
            WorkflowVersion = instance.WorkflowVersion,
            Attempt = instance.AttemptCount + 1,
            RunId = instance.CorrelationId ?? instance.InstanceId,
            Context = instance.ContextJson,
            Services = _deps.Services
        };

        WorkflowDelegate pipeline = _deps.Pipelines.BuildWorkflowPipeline(
            (ctx, ct) => ExecuteRunAsync(instance, descriptor, ctx, ct));

        try
        {
            await pipeline(invocation, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            invocation.Exception = ex;
        }

        if (invocation.Items.TryGetValue("outcome", out object? outcome) && outcome is RunOutcome runOutcome)
        {
            return runOutcome;
        }

        if (invocation.Exception is { } failure)
        {
            return await ApplyFailureAsync(instance, descriptor, "workflow", failure, cancellationToken).ConfigureAwait(false);
        }

        return RunOutcome.Completed(invocation.Result);
    }

    private async ValueTask ExecuteRunAsync(
        WorkflowInstance instance,
        WorkflowDescriptor descriptor,
        WorkflowInvocationContext invocation,
        CancellationToken cancellationToken)
    {
        var gates = new Dictionary<string, ApprovalGate>(StringComparer.Ordinal);

        _notifications = descriptor.Definition is INotifyingWorkflow notifying
            ? notifying.Notifications
            : NotificationPolicy.Default;

        // A definition that declares an audit record gets a recorder bound to its declared shape;
        // one that doesn't gets null, and the hook costs it nothing.
        IWorkflowAuditRecorder? auditRecorder = CreateAuditRecorder(instance, descriptor);

        var buildContext = new WorkflowBuildContext(
            instance.InstanceId, instance.TenantId, instance.WorkflowName, instance.WorkflowVersion,
            invocation.Attempt, _deps.Services,
            (executor, gate) => Attach(executor, gate, instance, invocation, gates, auditRecorder),
            auditRecorder);

        Workflow workflow = await descriptor.Definition.BuildAsync(buildContext, cancellationToken).ConfigureAwait(false);

        _recorder = new CommittedCheckpointRecorder(_deps.Checkpoints, _deps.Instances, instance.InstanceId, _yield);
        CheckpointManager checkpointManager = CheckpointManager.CreateJson(_recorder);
        _latestCheckpointId = instance.LatestCheckpointId;

        await PublishAsync(instance, WorkflowEventTypes.WorkflowStarted, new
        {
            workflow = instance.WorkflowName,
            version = instance.WorkflowVersion,
            attempt = invocation.Attempt,
            resumed = instance.LatestCheckpointId is not null
        }, null, cancellationToken).ConfigureAwait(false);

        StreamingRun run = instance.LatestCheckpointId is { Length: > 0 } checkpointId
            ? await InProcessExecution.ResumeStreamingAsync(
                workflow, new CheckpointInfo(instance.InstanceId, checkpointId), checkpointManager, cancellationToken)
                .ConfigureAwait(false)
            : await StartTypedAsync(
                workflow, descriptor, DeserializeContext(descriptor, instance.ContextJson),
                checkpointManager, instance.InstanceId, cancellationToken).ConfigureAwait(false);

        // The engine runs on its own once started: the token passed in stops the watching, not the run. A run told to
        // stop — a lost lease, an operator's cancel, a replica shutting down — stops the engine too, so that no node
        // goes on here while another replica takes the instance over. Disposed either way, so that a run that parked
        // or finished leaves nothing behind.
        await using (run.ConfigureAwait(false))
        {
            RunOutcome outcome;
            using var pumping = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            Task watchdog = _yield.StopPumpWhenReachedAsync(pumping, cancellationToken);
            try
            {
                outcome = await PumpAsync(run, instance, descriptor, invocation, pumping.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                _yield.Release();
                await run.CancelRunAsync().ConfigureAwait(false);
                throw;
            }
            catch (OperationCanceledException) when (_yield.ReachedCheckpointId is { } yieldedAt)
            {
                outcome = await YieldAsync(run, instance, yieldedAt, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                _yield.Release();
                await watchdog.ConfigureAwait(false);
            }

            invocation.Items["outcome"] = outcome;
            invocation.Result = outcome.Result;
        }
    }

    private async Task<RunOutcome> PumpAsync(
        StreamingRun run,
        WorkflowInstance instance,
        WorkflowDescriptor descriptor,
        WorkflowInvocationContext invocation,
        CancellationToken cancellationToken)
    {
        object? output = null;
        bool answered;

        // The stream is watched without blocking on a pending request: it ends when the engine halts
        // waiting for one, and the instance parks with no process holding it. A request whose answer
        // is already stored is answered as it is raised; the engine may then have halted before it saw
        // the answer, so the stream is watched again until a pass answers nothing.
        do
        {
            answered = false;

            // Every case here is listed in TranslatedEngineEvents, and the order matters: a subclass is
            // matched before its base, because three framework events are subclasses of others with a
            // different meaning (agent updates and responses are outputs; sub-workflow errors and
            // warnings are workflow errors and warnings).
            await foreach (WorkflowEvent evt in run.WatchStreamAsync(blockOnPendingRequest: false, cancellationToken).ConfigureAwait(false))
            {
                _yield.Touch();
                switch (evt)
                {
                    case SuperStepStartedEvent started:
                        // Set on the way in, so the executor events of this superstep carry its number
                        // rather than the previous one's.
                        _currentSuperstep = started.StepNumber;
                        await PublishAsync(instance, WorkflowEventTypes.SuperstepStarted,
                            new { superstep = started.StepNumber }, null, cancellationToken).ConfigureAwait(false);
                        break;

                    case SuperStepCompletedEvent step:
                        _currentSuperstep = step.StepNumber;
                        if (step.CompletionInfo?.Checkpoint is { } checkpoint)
                        {
                            _latestCheckpointId = checkpoint.CheckpointId;
                        }

                        await PublishAsync(instance, WorkflowEventTypes.SuperstepCompleted,
                            new { superstep = step.StepNumber }, null, cancellationToken).ConfigureAwait(false);
                        break;

                    case ExecutorInvokedEvent invoked:
                        await RecordEngineInvocationAsync(instance, invoked.ExecutorId, cancellationToken).ConfigureAwait(false);
                        break;

                    case ExecutorCompletedEvent completed:
                        await PublishAsync(instance, WorkflowEventTypes.ExecutorCompleted,
                            new { executorId = completed.ExecutorId, superstep = _currentSuperstep },
                            completed.ExecutorId, cancellationToken).ConfigureAwait(false);
                        break;

                    case ExecutorFailedEvent failed:
                    {
                        Exception error = failed.Data ?? new InvalidOperationException("Executor failed without an exception.");
                        await PublishAsync(instance, WorkflowEventTypes.ExecutorFailed, new
                        {
                            executorId = failed.ExecutorId,
                            superstep = _currentSuperstep,
                            exceptionType = error.GetType().Name,
                            message = error.Message
                        }, failed.ExecutorId, cancellationToken).ConfigureAwait(false);

                        await LogAsync(instance, "Error", failed.ExecutorId, error, cancellationToken).ConfigureAwait(false);
                        return await ApplyFailureAsync(instance, descriptor, failed.ExecutorId ?? "unknown", error, cancellationToken)
                            .ConfigureAwait(false);
                    }

                    // Raised when a request port asks, and again whenever the run resumes from a
                    // checkpoint that still holds the request.
                    case RequestInfoEvent request:
                        answered |= await HandleRequestAsync(run, instance, request.Request, cancellationToken).ConfigureAwait(false);
                        break;

                    // Before WorkflowOutputEvent, which it derives from. Matched there, each fragment
                    // was stored as an output and became the instance's result in turn.
                    case AgentResponseUpdateEvent update:
                    {
                        var payload = new
                        {
                            executorId = update.ExecutorId,
                            text = update.Update.Text,
                            role = update.Update.Role?.Value,
                            messageId = update.Update.MessageId,
                            contents = ContentsOf(update.Update)
                        };

                        // Stream-only unless the workflow keeps them: a client that reconnects in the
                        // middle of an answer, or a host that replays runs, needs the fragments stored.
                        if (_notifications.LogAgentUpdates)
                        {
                            await PublishAsync(instance, WorkflowEventTypes.AgentUpdate, payload, update.ExecutorId, cancellationToken)
                                .ConfigureAwait(false);
                        }
                        else
                        {
                            await PublishTransientAsync(instance, WorkflowEventTypes.AgentUpdate, payload, update.ExecutorId, cancellationToken)
                                .ConfigureAwait(false);
                        }

                        break;
                    }

                    // Also before WorkflowOutputEvent. Still the run's output candidate — the framework
                    // means it as one, and an agent that ends a graph has nothing else to give — but
                    // recorded as what it is, with its usage.
                    case AgentResponseEvent response:
                        output = response.Response;
                        await PublishAsync(instance, WorkflowEventTypes.AgentResponse, new
                        {
                            executorId = response.ExecutorId,
                            text = response.Response.Text,
                            usage = response.Response.Usage is { } usage
                                ? new { inputTokens = usage.InputTokenCount, outputTokens = usage.OutputTokenCount, totalTokens = usage.TotalTokenCount }
                                : null
                        }, response.ExecutorId, cancellationToken).ConfigureAwait(false);
                        break;

                    case WorkflowOutputEvent outputEvent:
                        output = outputEvent.Data;
                        await PublishAsync(instance, WorkflowEventTypes.WorkflowOutput,
                            new { executorId = outputEvent.ExecutorId, result = Describe(outputEvent.Data) },
                            outputEvent.ExecutorId, cancellationToken).ConfigureAwait(false);
                        break;

                    // Before WorkflowErrorEvent: a failed sub-workflow is a failed node of this graph,
                    // reported against the node that hosts it rather than against the whole workflow.
                    case SubworkflowErrorEvent subworkflowError:
                    {
                        Exception error = ErrorOf(subworkflowError);
                        await PublishAsync(instance, WorkflowEventTypes.ExecutorFailed, new
                        {
                            executorId = subworkflowError.SubworkflowId,
                            superstep = _currentSuperstep,
                            exceptionType = error.GetType().Name,
                            message = error.Message
                        }, subworkflowError.SubworkflowId, cancellationToken).ConfigureAwait(false);

                        await LogAsync(instance, "Error", subworkflowError.SubworkflowId, error, cancellationToken).ConfigureAwait(false);
                        return await ApplyFailureAsync(instance, descriptor, subworkflowError.SubworkflowId ?? "unknown", error, cancellationToken)
                            .ConfigureAwait(false);
                    }

                    case WorkflowErrorEvent errorEvent:
                        return await ApplyFailureAsync(instance, descriptor, "workflow", ErrorOf(errorEvent), cancellationToken)
                            .ConfigureAwait(false);

                    case SubworkflowWarningEvent subworkflowWarning:
                        await PublishAsync(instance, WorkflowEventTypes.WorkflowWarning, new
                        {
                            message = subworkflowWarning.Data?.ToString(),
                            subworkflowId = subworkflowWarning.SubWorkflowId
                        }, subworkflowWarning.SubWorkflowId, cancellationToken).ConfigureAwait(false);
                        break;

                    case WorkflowWarningEvent warning:
                        await PublishAsync(instance, WorkflowEventTypes.WorkflowWarning,
                            new { message = warning.Data?.ToString() }, null, cancellationToken).ConfigureAwait(false);
                        break;

                    case LlmDeltaWorkflowEvent delta:
                        await PublishTransientAsync(instance, WorkflowEventTypes.LlmDelta,
                            new { executorId = delta.ExecutorId, delta = delta.Delta },
                            delta.ExecutorId, cancellationToken).ConfigureAwait(false);
                        break;

                    // Prism Workflow publishes its own workflow.started, with the attempt and whether it resumed.
                    case WorkflowStartedEvent:
                        break;

                    default:
                        // An event the engine raised is recorded or streamed; none is dropped. This used
                        // to log at Debug and discard, which is how llm.delta stayed broken while being
                        // written down in three places, and how a raw executor's own events vanished.
                        await PublishEngineEventAsync(instance, evt, cancellationToken).ConfigureAwait(false);
                        break;
                }
            }
            // The engine ends the stream quietly when this run is told to stop — a lost lease, an
            // operator's cancel, a replica shutting down. That is not a finished graph: the instance
            // rests at its last recorded checkpoint for whoever claims it next, and nothing is
            // written that would read as an outcome.
            cancellationToken.ThrowIfCancellationRequested();
        }
        while (answered);

        // Stream ended. An approval raised during this run parks the instance rather than completing it.
        if (_deps.Approvals is not null)
        {
            IReadOnlyList<ApprovalRequest> pending =
                await _deps.Approvals.ListForInstanceAsync(instance.InstanceId, cancellationToken).ConfigureAwait(false);

            // A node halted on an approval this run raised: park, even if it is already decided, and the
            // look after the park wakes the instance so that the node runs again with the decision.
            if (!_haltedOn.IsEmpty || pending.Any(a => a.State == ApprovalState.Pending))
            {
                await ParkAsync(instance, InstanceStatus.AwaitingApproval, "approval", cancellationToken).ConfigureAwait(false);
                await WakeIfDecidedMeanwhileAsync(instance, cancellationToken).ConfigureAwait(false);
                return new RunOutcome(InstanceStatus.AwaitingApproval, null, null, null);
            }
        }

        // The engine halted on a request nobody has answered yet: park with no process holding the
        // instance, at the checkpoint that holds the request. An answer wakes it, on any replica.
        if (_unanswered.Count > 0)
        {
            await ParkAsync(instance, InstanceStatus.AwaitingInput, "request", cancellationToken).ConfigureAwait(false);
            await WakeIfAnsweredMeanwhileAsync(instance, cancellationToken).ConfigureAwait(false);
            return new RunOutcome(InstanceStatus.AwaitingInput, null, null, null);
        }

        // Same reasoning for an event wait: the executor halted and emitted nothing, so the stream
        // ended with the graph unfinished. Without this the instance would look Completed while a
        // downstream node had never run.
        if (_deps.EventSubscriptions is { } subscriptions)
        {
            IReadOnlyList<DomainEventSubscription> waits = await subscriptions.QueryAsync(new DomainSubscriptionQuery
            {
                InstanceId = instance.InstanceId,
                Kind = DomainSubscriptionKind.Wait,
                PendingOnly = true
            }, cancellationToken).ConfigureAwait(false);

            if (waits.Count > 0)
            {
                await ParkAsync(instance, InstanceStatus.AwaitingInput, "event", cancellationToken).ConfigureAwait(false);
                return new RunOutcome(InstanceStatus.AwaitingInput, null, null, null);
            }
        }

        await FinalizeAsync(instance, InstanceStatus.Completed, output, null, cancellationToken).ConfigureAwait(false);
        return RunOutcome.Completed(output);
    }

    /// <summary>
    /// Builds the per-instance audit recorder when the definition declares a record shape. Returns
    /// null otherwise — auditing is opt-in per workflow, not a tax on every one.
    /// </summary>
    private IWorkflowAuditRecorder? CreateAuditRecorder(WorkflowInstance instance, WorkflowDescriptor descriptor)
    {
        if (descriptor.Definition is not IAuditedWorkflowDefinition audited) return null;

        if (_deps.AuditRecords is not { } store)
        {
            _deps.Logger.LogWarning(
                "Workflow '{Workflow}' declares an audit record but no IAuditRecordStore is registered; auditing is off.",
                instance.WorkflowName);
            return null;
        }

        return new WorkflowAuditRecorder(
            audited.AuditRecord,
            store,
            instance.InstanceId,
            instance.WorkflowName,
            instance.WorkflowVersion,
            _deps.Clock,
            _deps.Logger);
    }

    private ExecutorBinding Attach(
        IHostExecutor executor,
        ApprovalGate gate,
        WorkflowInstance instance,
        WorkflowInvocationContext invocation,
        Dictionary<string, ApprovalGate> gates,
        IWorkflowAuditRecorder? audit)
    {
        gates[executor.Id] = gate;
        _attached.Add(executor.Id);

        // Middleware sees the executor the author wrote, not the adapter standing in for it.
        Type executorType = executor is FrameworkExecutorAdapter adapter ? adapter.Inner.GetType() : executor.GetType();

        var descriptor = new ExecutorDescriptor(
            executor.Id, executorType, instance.WorkflowName, instance.WorkflowVersion, gate.Mode)
        {
            Metadata = new Dictionary<string, object?>(executor.Metadata)
            {
                ["attempt"] = invocation.Attempt,
                ["instanceId"] = instance.InstanceId
            }
        };

        ExecutorDelegate terminal = ResolveTerminal(executor);
        ExecutorDelegate pipeline = _deps.Pipelines.BuildExecutorPipeline(descriptor, terminal);

        executor.Runtime = new HostExecutorRuntime
        {
            InstanceId = instance.InstanceId,
            TenantId = instance.TenantId,
            Descriptor = descriptor,
            Attempt = invocation.Attempt,
            Pipeline = pipeline,
            Gates = new GateEvaluator(
                instance.WorkflowName, instance.WorkflowVersion, instance.TenantId, gates,
                _deps.GatePolicies, _deps.Approvals),
            Approvals = _deps.ApprovalService is { } approvalService
                ? new HaltRecordingCoordinator(approvalService, _haltedOn)
                : null,
            Services = _deps.Services,
            Audit = audit,
            Notify = new NodeNotifier(
                instance.InstanceId, instance.TenantId, executor.Id,
                _deps.Events, _deps.Sequencer, _notifications,
                () => _currentSuperstep, _deps.Clock, instance.WorkflowName),
            DeliveryStarted = StartDelivery,
            RequestYield = _yield.Request,
            AnnounceBeforePark = (executorId, delivery) => AnnounceBeforeParkAsync(instance, executorId, delivery),
            SuperstepAccessor = () => _currentSuperstep
        };

        return (Executor)executor;
    }

    private int StartDelivery(string executorId)
    {
        lock (_deliveriesStarted)
        {
            int delivery = _deliveriesStarted.GetValueOrDefault(executorId) + 1;
            _deliveriesStarted[executorId] = delivery;
            return delivery;
        }
    }

    /// <summary>The engine's invoked event, recorded unless a parking delivery already announced it.</summary>
    private async ValueTask RecordEngineInvocationAsync(WorkflowInstance instance, string executorId, CancellationToken cancellationToken)
    {
        if (!_attached.Contains(executorId))
        {
            await PublishInvokedAsync(instance, executorId, cancellationToken).ConfigureAwait(false);
            return;
        }

        await _invocationRecord.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            int delivery = _engineInvocationsSeen.GetValueOrDefault(executorId) + 1;
            _engineInvocationsSeen[executorId] = delivery;

            if (_announcedThrough.GetValueOrDefault(executorId) < delivery)
            {
                await PublishInvokedAsync(instance, executorId, cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            _invocationRecord.Release();
        }
    }

    /// <summary>A parking delivery's invocation, recorded unless the run loop already recorded it.</summary>
    private async ValueTask AnnounceBeforeParkAsync(WorkflowInstance instance, string executorId, int delivery)
    {
        await _invocationRecord.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_engineInvocationsSeen.GetValueOrDefault(executorId) >= delivery)
            {
                return;
            }

            _announcedThrough[executorId] = delivery;
            await PublishInvokedAsync(instance, executorId, CancellationToken.None).ConfigureAwait(false);
        }
        finally
        {
            _invocationRecord.Release();
        }
    }

    private ValueTask PublishInvokedAsync(WorkflowInstance instance, string executorId, CancellationToken cancellationToken)
        => PublishAsync(instance, WorkflowEventTypes.ExecutorInvoked,
            new { executorId, superstep = _currentSuperstep }, executorId, cancellationToken);

    private static ExecutorDelegate ResolveTerminal(IHostExecutor executor)
    {
        // ExecuteTerminalAsync is declared on the closed generic base; bind it without reflection cost
        // per invocation by resolving the delegate once here.
        Type type = executor.GetType();
        System.Reflection.MethodInfo? method = type.GetMethod(
            nameof(HostExecutor<object, object>.ExecuteTerminalAsync),
            [typeof(ExecutorInvocationContext), typeof(CancellationToken)]);

        if (method is null)
        {
            throw new InvalidOperationException($"Executor '{executor.Id}' does not expose a terminal delegate.");
        }

        return (ExecutorDelegate)Delegate.CreateDelegate(typeof(ExecutorDelegate), executor, method);
    }

    private async Task<RunOutcome> ApplyFailureAsync(
        WorkflowInstance instance,
        WorkflowDescriptor descriptor,
        string executorId,
        Exception error,
        CancellationToken cancellationToken)
    {
        // A checkpoint the engine commits after the failure lacks the failed delivery; a retry must
        // not resume past it.
        _recorder?.Stop();

        var failure = new WorkflowFailure(
            executorId, error, instance.AttemptCount + 1, _currentSuperstep, new Dictionary<string, object?>());

        FailureDisposition disposition;
        try
        {
            disposition = descriptor.Definition.Classify(failure);
        }
        catch (Exception classifierError)
        {
            _deps.Logger.LogError(classifierError,
                "Failure classifier threw for instance {InstanceId}; treating as DeadStop.", instance.InstanceId);
            disposition = FailureDisposition.DeadStop;
        }

        return await ApplyDispositionAsync(instance, disposition, error, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// A failure with no definition to classify it — the registry could not resolve one — treated
    /// as a classified <see cref="FailureDisposition.Retry"/>: the same attempts, lifetime and
    /// backoff, and the same <see cref="InstanceStatus.Failed"/> once they run out.
    /// </summary>
    private Task<RunOutcome> ScheduleRetryAsync(WorkflowInstance instance, Exception error, CancellationToken cancellationToken)
    {
        _deps.Logger.LogWarning(error,
            "Could not resolve {Workflow} {Version} for instance {InstanceId}; scheduling a retry.",
            instance.WorkflowName, instance.WorkflowVersion, instance.InstanceId);

        return ApplyDispositionAsync(instance, FailureDisposition.Retry, error, cancellationToken);
    }

    private async Task<RunOutcome> ApplyDispositionAsync(
        WorkflowInstance instance, FailureDisposition disposition, Exception error, CancellationToken cancellationToken)
    {
        DateTimeOffset now = _deps.Clock.GetUtcNow();
        int nextAttempt = instance.AttemptCount + 1;
        bool attemptsExhausted = nextAttempt >= instance.MaxAttempts;
        // Time spent running, not since creation: a run that waited two days for an approver and then
        // meets a transient failure is retried. The instance's own lifetime wins over the host's.
        TimeSpan lifetime = instance.MaxLifetime ?? _deps.Options.Retry.MaxLifetime;
        bool lifetimeExceeded = instance.ActiveTime(now) > lifetime;

        switch (disposition)
        {
            case FailureDisposition.Retry when !attemptsExhausted && !lifetimeExceeded:
            {
                TimeSpan delay = Backoff.Exponential(
                    nextAttempt, _deps.Options.Retry.BackoffBase, _deps.Options.Retry.BackoffCap, _deps.Options.Retry.Jitter);

                await _deps.Instances.UpdateAsync(instance.InstanceId, m =>
                {
                    m.Status = InstanceStatus.RetryScheduled;
                    m.AttemptCount = nextAttempt;
                    m.NextRetryAt = now + delay;
                    m.TerminalReason = Describe(error);
                    m.ClearLease = true;
                }, cancellationToken).ConfigureAwait(false);

                return new RunOutcome(InstanceStatus.RetryScheduled, null, Describe(error), error);
            }

            case FailureDisposition.Escalate:
                await _deps.Instances.UpdateAsync(instance.InstanceId, m =>
                {
                    m.Status = InstanceStatus.AwaitingInput;
                    m.AttemptCount = nextAttempt;
                    m.TerminalReason = Describe(error);
                    m.ClearLease = true;
                }, cancellationToken).ConfigureAwait(false);

                return new RunOutcome(InstanceStatus.AwaitingInput, null, Describe(error), error);

            case FailureDisposition.DeadStop:
                await FinalizeAsync(instance, InstanceStatus.DeadStopped, null, Describe(error), cancellationToken)
                    .ConfigureAwait(false);
                return new RunOutcome(InstanceStatus.DeadStopped, null, Describe(error), error);

            case FailureDisposition.Retry:
            default:
                await FinalizeAsync(instance, InstanceStatus.Failed, null, Describe(error), cancellationToken)
                    .ConfigureAwait(false);
                return new RunOutcome(InstanceStatus.Failed, null, Describe(error), error);
        }
    }

    private async Task FinalizeAsync(
        WorkflowInstance instance, InstanceStatus status, object? result, string? reason, CancellationToken cancellationToken)
    {
        DateTimeOffset now = _deps.Clock.GetUtcNow();

        await _deps.Instances.UpdateAsync(instance.InstanceId, m =>
        {
            m.Status = status;
            m.CompletedAt = now;
            m.TerminalReason = reason;
            m.ResultJson = result is null ? null : SafeSerialize(result);
            m.ClearLease = true;
        }, cancellationToken).ConfigureAwait(false);

        // A wait outliving its instance would keep matching messages forever and log a warning for
        // each one. Terminal means nothing is listening any more.
        if (_deps.EventSubscriptions is { } subscriptions)
        {
            await subscriptions.RemoveForInstanceAsync(instance.InstanceId, cancellationToken).ConfigureAwait(false);
        }

        await PublishAsync(instance, WorkflowEventTypes.WorkflowTerminated, new
        {
            status = status.ToString(),
            reason,
            correlationId = instance.CorrelationId
        }, null, cancellationToken).ConfigureAwait(false);
    }

    private async Task TransitionAsync(
        WorkflowInstance instance, InstanceStatus status, string? reason, CancellationToken cancellationToken)
        => await _deps.Instances.UpdateAsync(instance.InstanceId, m =>
        {
            m.Status = status;
            m.TerminalReason = reason;
            m.LatestCheckpointId = _latestCheckpointId;
            m.ClearLease = true;
        }, cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// Parks the instance and says so on its stream. The status is written first, so a watcher that
    /// sees <see cref="WorkflowEventTypes.WorkflowWaiting"/> finds the instance already parked.
    /// </summary>
    /// <remarks>
    /// The instance keeps the last checkpoint the engine committed. A gate or a wait halts the engine
    /// in the middle of a superstep, before that superstep's checkpoint, so the resume runs the parked
    /// node again with its decision in place, and nothing before it. A request is held by the
    /// checkpoint of the superstep that raised it, so the resume raises it again and takes its answer.
    /// </remarks>
    private async Task ParkAsync(WorkflowInstance instance, InstanceStatus status, string reason, CancellationToken cancellationToken)
    {
        _recorder?.Stop();
        await TransitionAsync(instance, status, null, cancellationToken).ConfigureAwait(false);
        await PublishAsync(instance, WorkflowEventTypes.WorkflowWaiting, new
        {
            status = status.ToString(),
            reason,
            requests = reason == "request" ? _unanswered.Order(StringComparer.Ordinal).ToArray() : null,
            checkpointId = _latestCheckpointId
        }, null, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Closes the race with a decision taken while this run still held the instance: the decision found
    /// it running and could not wake it, and the run parked afterwards. Whichever of the two sees the
    /// other's write wakes the instance; if both do, the second transition is refused.
    /// </summary>
    private async Task WakeIfDecidedMeanwhileAsync(WorkflowInstance instance, CancellationToken cancellationToken)
    {
        if (_deps.Approvals is not { } approvals)
        {
            return;
        }

        IReadOnlyList<ApprovalRequest> all =
            await approvals.ListForInstanceAsync(instance.InstanceId, cancellationToken).ConfigureAwait(false);
        if (all.Any(a => a.State == ApprovalState.Pending))
        {
            return;
        }

        await _deps.Instances.TryTransitionAsync(
            instance.InstanceId, InstanceStatus.AwaitingApproval, InstanceStatus.Dispatchable,
            m => m.ClearLease = true, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Ends the run at the boundary the engine is held at: the instance is made claimable from the
    /// checkpoint just committed, the yield is announced, and the engine is stopped before it takes
    /// another superstep.
    /// </summary>
    private async Task<RunOutcome> YieldAsync(StreamingRun run, WorkflowInstance instance, string checkpointId, CancellationToken cancellationToken)
    {
        _recorder?.Stop();
        _latestCheckpointId = checkpointId;

        bool yielded = await _deps.Instances.TryTransitionAsync(
            instance.InstanceId, InstanceStatus.Running, InstanceStatus.Dispatchable, m =>
            {
                m.LatestCheckpointId = checkpointId;
                m.ClearLease = true;
            }, CancellationToken.None).ConfigureAwait(false);

        if (yielded)
        {
            await PublishAsync(instance, WorkflowEventTypes.WorkflowYielded, new
            {
                superstep = _currentSuperstep,
                checkpointId
            }, null, CancellationToken.None).ConfigureAwait(false);
        }

        _yield.Release();
        await run.CancelRunAsync().ConfigureAwait(false);
        return new RunOutcome(InstanceStatus.Dispatchable, null, "Yielded", null);
    }

    /// <summary>
    /// The checkpoint store as the engine sees it in one run: a committed checkpoint is written on the
    /// instance as it is committed, one pointer per superstep, while the instance is running and until
    /// the run decides it is over. A write that arrives after the run parked or failed is refused by
    /// the store's transition, so it cannot move a parked instance past the delivery it parked on.
    /// </summary>
    private sealed class CommittedCheckpointRecorder(
        ICheckpointStore<JsonElement> inner, IInstanceStore instances, string instanceId, RunYield yield) : ICheckpointStore<JsonElement>
    {
        private volatile bool _recording = true;

        /// <summary>Stops recording: what the engine commits from here on is not where the instance resumes.</summary>
        public void Stop() => _recording = false;

        public async ValueTask<CheckpointInfo> CreateCheckpointAsync(string sessionId, JsonElement value, CheckpointInfo? parent = null)
        {
            CheckpointInfo committed = await inner.CreateCheckpointAsync(sessionId, value, parent).ConfigureAwait(false);
            if (_recording)
            {
                await instances.TryTransitionAsync(
                    instanceId, InstanceStatus.Running, InstanceStatus.Running,
                    m => m.LatestCheckpointId = committed.CheckpointId, CancellationToken.None).ConfigureAwait(false);

                // A yield was asked for: hold the engine here, between the superstep just committed
                // and the next, until the run loop has parked the instance; then stop it.
                if (yield.Requested)
                {
                    await yield.HoldAtBoundaryAsync(committed.CheckpointId).ConfigureAwait(false);
                    throw new OperationCanceledException("The run yielded at a superstep boundary.");
                }
            }

            return committed;
        }

        public ValueTask<JsonElement> RetrieveCheckpointAsync(string sessionId, CheckpointInfo key)
            => inner.RetrieveCheckpointAsync(sessionId, key);

        public ValueTask<IEnumerable<CheckpointInfo>> RetrieveIndexAsync(string sessionId, CheckpointInfo? withParent = null)
            => inner.RetrieveIndexAsync(sessionId, withParent);
    }

    /// <summary>
    /// Records a request the first time the engine raises it, and answers it at once when its answer
    /// is already stored. Returns true when an answer was sent.
    /// </summary>
    private async ValueTask<bool> HandleRequestAsync(
        StreamingRun run, WorkflowInstance instance, ExternalRequest request, CancellationToken cancellationToken)
    {
        if (_deps.ExternalRequests is not { } store)
        {
            await PublishRequestPendingAsync(instance, request, cancellationToken).ConfigureAwait(false);
            _unanswered.Add(request.RequestId);
            return false;
        }

        ExternalRequestRecord? record = await store.GetAsync(instance.InstanceId, request.RequestId, cancellationToken).ConfigureAwait(false);
        if (record is null)
        {
            record = await store.AddAsync(new ExternalRequestRecord
            {
                InstanceId = instance.InstanceId,
                RequestId = request.RequestId,
                TenantId = instance.TenantId,
                PortId = request.PortInfo.PortId,
                RequestJson = RequestJson(request),
                ResponseType = TypeName(request.PortInfo.ResponseType),
                State = ExternalRequestState.Pending,
                CreatedAt = _deps.Clock.GetUtcNow()
            }, cancellationToken).ConfigureAwait(false);

            // Announced once, when first raised. A resume raises it again, and the log already has it.
            await PublishRequestPendingAsync(instance, request, cancellationToken).ConfigureAwait(false);
        }

        if (record.State != ExternalRequestState.Answered || record.ResponseJson is null)
        {
            _unanswered.Add(request.RequestId);
            return false;
        }

        _unanswered.Remove(request.RequestId);
        await run.SendResponseAsync(ResponseFor(request, record)).ConfigureAwait(false);
        return true;
    }

    private ValueTask PublishRequestPendingAsync(WorkflowInstance instance, ExternalRequest request, CancellationToken cancellationToken)
        => PublishAsync(instance, WorkflowEventTypes.RequestPending, new
        {
            requestId = request.RequestId,
            portId = request.PortInfo.PortId,
            data = RequestJson(request) is { } json ? JsonSerializer.Deserialize<JsonElement>(json) : (JsonElement?)null
        }, null, cancellationToken);

    /// <summary>
    /// Closes the race with an answer accepted while this run still held the instance: the answer
    /// found it running and could not wake it, and the run parked afterwards. Whichever of the two
    /// sees the other's write wakes the instance; if both do, the second transition is refused.
    /// </summary>
    private async Task WakeIfAnsweredMeanwhileAsync(WorkflowInstance instance, CancellationToken cancellationToken)
    {
        if (_deps.ExternalRequests is not { } store)
        {
            return;
        }

        foreach (string requestId in _unanswered)
        {
            if (await store.GetAsync(instance.InstanceId, requestId, cancellationToken).ConfigureAwait(false) is
                { State: ExternalRequestState.Answered })
            {
                await _deps.Instances.TryTransitionAsync(
                    instance.InstanceId, InstanceStatus.AwaitingInput, InstanceStatus.Dispatchable,
                    m => m.ClearLease = true, cancellationToken).ConfigureAwait(false);
                return;
            }
        }
    }

    /// <summary>The stored answer bound to the type the port expects.</summary>
    private static ExternalResponse ResponseFor(ExternalRequest request, ExternalRequestRecord record)
    {
        string typeName = record.ResponseType ?? TypeName(request.PortInfo.ResponseType);
        Type responseType = Type.GetType(typeName, throwOnError: false)
            ?? throw new InvalidOperationException(
                $"The answer to request '{request.RequestId}' cannot be bound: type '{typeName}' is not loaded.");

        object? value = JsonSerializer.Deserialize(record.ResponseJson!, responseType, JsonOptions.Default);
        return request.CreateResponse(value!);
    }

    private static string TypeName(Microsoft.Agents.AI.Workflows.Checkpointing.TypeId type)
        => $"{type.TypeName}, {type.AssemblyName}";

    /// <summary>The request's data as JSON, or null when it has none.</summary>
    private static string? RequestJson(ExternalRequest request)
    {
        if (request.TryGetDataAs(out JsonElement element))
        {
            return element.GetRawText();
        }

        return request.Data.As<object>() is { } value ? SafeSerialize(value) : null;
    }

    /// <summary>
    /// An agent update's contents — text, reasoning, tool calls and their results — with the type of
    /// each, so a stored update can be read back for what it carried, not only its text.
    /// </summary>
    private static JsonElement? ContentsOf(Microsoft.Agents.AI.AgentResponseUpdate update)
    {
        if (update.Contents is not { Count: > 0 } contents)
        {
            return null;
        }

        try
        {
            return JsonSerializer.SerializeToElement(contents, Microsoft.Extensions.AI.AIJsonUtilities.DefaultOptions);
        }
        catch (Exception ex) when (ex is JsonException or NotSupportedException or InvalidOperationException)
        {
            return null;
        }
    }

    private ValueTask PublishAsync(
        WorkflowInstance instance, string eventType, object payload, string? executorId, CancellationToken cancellationToken)
    {
        // Before Next(), never after. A suppressed event that had already consumed a sequence number
        // would leave a hole in the gapless sequence, and Last-Event-ID catch-up would wait forever
        // for an event that is never coming.
        if (!_notifications.ShouldEmit(eventType, executorId))
        {
            return ValueTask.CompletedTask;
        }

        return _deps.Events.PublishAsync(
            NotificationFactory.Create(
                instance.InstanceId, _deps.Sequencer.Next(instance.InstanceId), eventType, payload,
                executorId, _currentSuperstep, instance.TenantId, _deps.Clock.GetUtcNow(),
                instance.WorkflowName, _notifications.DeliveryFor(EventDeliveryMode.StreamAndLog)),
            cancellationToken);
    }

    /// <summary>
    /// Live fan-out with no durable record and no sequence number. Used for streamed tokens, where
    /// the complete text is in the executor's output and a replayed chunk would mean nothing.
    /// </summary>
    private ValueTask PublishTransientAsync(
        WorkflowInstance instance, string eventType, object payload, string? executorId, CancellationToken cancellationToken)
    {
        if (!_notifications.ShouldEmit(eventType, executorId))
        {
            return ValueTask.CompletedTask;
        }

        // Stream-only under a log-only workflow means nowhere, which is the correct reading: opting
        // out of streaming opts out of streamed tokens too.
        if (_notifications.IsLogOnly)
        {
            return ValueTask.CompletedTask;
        }

        return _deps.Events.PublishAsync(
            NotificationFactory.Create(
                instance.InstanceId, 0, eventType, payload,
                executorId, _currentSuperstep, instance.TenantId, _deps.Clock.GetUtcNow(),
                instance.WorkflowName, EventDeliveryMode.StreamOnly),
            cancellationToken);
    }

    /// <summary>
    /// The engine event types the run loop translates by name. Kept beside the switch so an Agent
    /// Framework upgrade that adds an event fails a test that enumerates the framework's events,
    /// instead of the new event quietly taking the <c>custom.*</c> fallback.
    /// </summary>
    internal static IReadOnlyCollection<Type> TranslatedEngineEvents { get; } =
    [
        typeof(SuperStepStartedEvent), typeof(SuperStepCompletedEvent),
        typeof(ExecutorInvokedEvent), typeof(ExecutorCompletedEvent), typeof(ExecutorFailedEvent),
        typeof(RequestInfoEvent),
        typeof(AgentResponseUpdateEvent), typeof(AgentResponseEvent), typeof(WorkflowOutputEvent),
        typeof(SubworkflowErrorEvent), typeof(WorkflowErrorEvent),
        typeof(SubworkflowWarningEvent), typeof(WorkflowWarningEvent),
        typeof(WorkflowStartedEvent),
        typeof(LlmDeltaWorkflowEvent)
    ];

    /// <summary>
    /// Records an engine event the run loop has no case for, as <c>custom.&lt;kebab-case type
    /// name&gt;</c> with its data serialised.
    /// </summary>
    /// <remarks>
    /// The <c>custom.</c> prefix is the one <see cref="INodeNotifier.NotifyAsync"/> already uses, so an
    /// executor's own events share a namespace with workflow-defined ones: they cannot shadow a
    /// framework event, they pass through redaction, and the workflow's notification policy still
    /// decides whether they are emitted.
    /// </remarks>
    private ValueTask PublishEngineEventAsync(WorkflowInstance instance, WorkflowEvent evt, CancellationToken cancellationToken)
    {
        Type type = evt.GetType();

        // The framework's own non-public events are signals between its parts — a halt request, an
        // internal stop — not things that happened in the workflow.
        if (type.Assembly == typeof(WorkflowEvent).Assembly && !type.IsVisible)
        {
            return ValueTask.CompletedTask;
        }

        string? executorId = (evt as ExecutorEvent)?.ExecutorId;

        return PublishAsync(instance, NodeNotifier.CustomPrefix + KebabName(type), new
        {
            executorId,
            eventType = type.FullName,
            data = ToJsonValue(evt.Data),
            properties = PropertiesOf(evt)
        }, executorId, cancellationToken);
    }

    /// <summary>
    /// Every public property of an event the run loop has no case for, when the event serialises as
    /// a whole. An executor's own event often carries what matters in properties of its own rather
    /// than in <see cref="WorkflowEvent.Data"/>; without them a stored event could not be read back
    /// for what it said. Named as the event's type names them, so a reader that knows the type can
    /// bind them back to it.
    /// </summary>
    private static JsonElement? PropertiesOf(WorkflowEvent evt)
    {
        try
        {
            return JsonSerializer.SerializeToElement(evt, evt.GetType());
        }
        catch (Exception ex) when (ex is JsonException or NotSupportedException or InvalidOperationException)
        {
            return null;
        }
    }

    /// <summary><c>MagenticPlanCreatedEvent</c> becomes <c>magentic-plan-created</c>.</summary>
    internal static string KebabName(Type type)
    {
        string name = type.Name;

        int arity = name.IndexOf('`', StringComparison.Ordinal);
        if (arity >= 0)
        {
            name = name[..arity];
        }

        // Every engine event ends in "Event"; repeating it in the name adds nothing.
        if (name.Length > "Event".Length && name.EndsWith("Event", StringComparison.Ordinal))
        {
            name = name[..^"Event".Length];
        }

        var kebab = new System.Text.StringBuilder(name.Length + 8);
        for (int i = 0; i < name.Length; i++)
        {
            char c = name[i];
            if (char.IsUpper(c) && i > 0 &&
                (char.IsLower(name[i - 1]) || char.IsDigit(name[i - 1]) ||
                 (i + 1 < name.Length && char.IsLower(name[i + 1]) && char.IsUpper(name[i - 1]))))
            {
                kebab.Append('-');
            }

            kebab.Append(char.ToLowerInvariant(c));
        }

        return kebab.ToString();
    }

    /// <summary>
    /// The event's data as JSON when it serialises, and as text when it does not: an unknown type's
    /// payload is recorded either way rather than costing the event.
    /// </summary>
    private static object? ToJsonValue(object? data)
    {
        if (data is null)
        {
            return null;
        }

        try
        {
            return JsonSerializer.SerializeToElement(data, data.GetType(), JsonOptions.Default);
        }
        catch (Exception ex) when (ex is JsonException or NotSupportedException or InvalidOperationException)
        {
            return data.ToString();
        }
    }

    private static Exception ErrorOf(WorkflowErrorEvent errorEvent)
        => errorEvent.Exception
           ?? errorEvent.Data as Exception
           ?? new InvalidOperationException(errorEvent.Data?.ToString() ?? "Workflow error.");

    private ValueTask LogAsync(
        WorkflowInstance instance, string level, string? executorId, Exception error, CancellationToken cancellationToken)
        => _deps.Logs is null
            ? ValueTask.CompletedTask
            : _deps.Logs.AppendAsync(new InstanceLogEntry
            {
                InstanceId = instance.InstanceId,
                Sequence = _deps.Sequencer.Peek(instance.InstanceId),
                Level = level,
                ExecutorId = executorId,
                Superstep = _currentSuperstep,
                Message = error.Message,
                ExceptionType = error.GetType().FullName,
                StackTrace = error.StackTrace,
                LoggedAt = _deps.Clock.GetUtcNow()
            }, cancellationToken);

    private async ValueTask<long> MaxSequenceAsync(string instanceId, CancellationToken cancellationToken)
    {
        if (_deps.Services?.GetService(typeof(IEventStore)) is IEventStore store)
        {
            return await store.MaxSequenceAsync(instanceId, cancellationToken).ConfigureAwait(false);
        }
        return _deps.Sequencer.Peek(instanceId);
    }

    /// <summary>
    /// Starts the run with the context bound to its <em>declared</em> type.
    /// </summary>
    /// <remarks>
    /// <c>RunStreamingAsync&lt;TInput&gt;</c> infers <c>TInput</c> from the static type of the argument.
    /// Passing an <c>object</c>-typed context would make the start message an <c>object</c>, which
    /// matches no typed executor route — the workflow would complete having invoked nothing. The
    /// generic method is therefore closed over the descriptor's context type at run time.
    /// </remarks>
    private static async ValueTask<StreamingRun> StartTypedAsync(
        Workflow workflow,
        WorkflowDescriptor descriptor,
        object context,
        CheckpointManager checkpointManager,
        string sessionId,
        CancellationToken cancellationToken)
    {
        System.Reflection.MethodInfo definition = typeof(InProcessExecution)
            .GetMethods(System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.Static)
            .Single(m => m.Name == nameof(InProcessExecution.RunStreamingAsync)
                         && m.IsGenericMethodDefinition
                         && m.GetParameters().Length == 5
                         && m.GetParameters()[2].ParameterType == typeof(CheckpointManager));

        object? result = definition
            .MakeGenericMethod(context.GetType())
            .Invoke(null, [workflow, context, checkpointManager, sessionId, cancellationToken]);

        return await (ValueTask<StreamingRun>)result!;
    }

    private static object DeserializeContext(WorkflowDescriptor descriptor, string? contextJson)
    {
        if (string.IsNullOrWhiteSpace(contextJson))
        {
            return Activator.CreateInstance(descriptor.ContextType)
                ?? throw new InvalidOperationException($"Cannot construct empty context of '{descriptor.ContextType.Name}'.");
        }

        return JsonSerializer.Deserialize(contextJson, descriptor.ContextType, JsonOptions.Default)
            ?? throw new WorkflowValidationException("context", "Context payload deserialized to null.");
    }

    /// <summary>
    /// The terminal reason of a failure: its type and message, and the stable code of a gateway
    /// refusal or a declared dead-stop, so a reader can act on <c>quota.exceeded</c> without parsing prose.
    /// </summary>
    private static string Describe(Exception error) => error switch
    {
        Prism.Gateway.ModelException { Code: { Length: > 0 } code } => $"{error.GetType().Name} ({code}): {error.Message}",
        WorkflowDeadStopException { Code: { Length: > 0 } code } => $"{error.GetType().Name} ({code}): {error.Message}",
        _ => $"{error.GetType().Name}: {error.Message}"
    };

    private static string? Describe(object? value)
        => value is null ? null : SafeSerialize(value);

    private static string SafeSerialize(object value)
    {
        try
        {
            return JsonSerializer.Serialize(value, JsonOptions.Default);
        }
        catch (Exception ex) when (ex is JsonException or NotSupportedException)
        {
            return JsonSerializer.Serialize(value.ToString());
        }
    }
}

/// <summary>
/// The yield of one run: asked for by a node or the drain, reached when the engine commits its next
/// checkpoint, where the engine is held until the run loop has parked the instance.
/// </summary>
/// <remarks>
/// The run loop lags the engine, so a flag it checked itself would let the engine start the next
/// superstep before the loop saw the boundary. The checkpoint store is the one place the engine waits
/// for us between two supersteps; holding it there is what makes "no further superstep" exact.
/// </remarks>
internal sealed class RunYield
{
    /// <summary>How long the run loop may stay idle, after the boundary is reached, before it is stopped.</summary>
    internal static TimeSpan QuietPeriod { get; set; } = TimeSpan.FromMilliseconds(100);

    private readonly TaskCompletionSource<string> _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private volatile bool _requested;
    private long _lastActivity = Environment.TickCount64;

    public bool Requested => _requested;

    /// <summary>The checkpoint the engine is held at, once it is.</summary>
    public string? ReachedCheckpointId => _reached.Task.IsCompletedSuccessfully ? _reached.Task.Result : null;

    public void Request() => _requested = true;

    /// <summary>The run loop saw an event.</summary>
    public void Touch() => Interlocked.Exchange(ref _lastActivity, Environment.TickCount64);

    /// <summary>Lets a held engine go on, to be stopped. Safe to call more than once.</summary>
    public void Release() => _released.TrySetResult();

    /// <summary>Called by the checkpoint recorder: holds the engine at the boundary until released.</summary>
    public Task HoldAtBoundaryAsync(string checkpointId)
    {
        _reached.TrySetResult(checkpointId);
        return _released.Task;
    }

    /// <summary>
    /// Once the boundary is reached, lets the run loop drain the events the engine raised before it,
    /// then stops the loop so that the runner can park the instance.
    /// </summary>
    public async Task StopPumpWhenReachedAsync(CancellationTokenSource pumping, CancellationToken cancellationToken)
    {
        try
        {
            Task finished = await Task.WhenAny(_reached.Task, _released.Task, Task.Delay(Timeout.Infinite, cancellationToken)).ConfigureAwait(false);
            if (finished != _reached.Task)
            {
                return;
            }

            while (!_released.Task.IsCompleted
                   && Environment.TickCount64 - Interlocked.Read(ref _lastActivity) < QuietPeriod.TotalMilliseconds)
            {
                await Task.Delay(QuietPeriod / 4, cancellationToken).ConfigureAwait(false);
            }

            if (!_released.Task.IsCompleted)
            {
                await pumping.CancelAsync().ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            // the run is stopping anyway
        }
        catch (ObjectDisposedException)
        {
            // the run finished first
        }
    }
}

/// <summary>
/// The approval coordinator as a run's executors see it: records each raise that leaves its approval
/// pending, which is a raise its node halts the engine on.
/// </summary>
internal sealed class HaltRecordingCoordinator(
    IApprovalCoordinator inner, System.Collections.Concurrent.ConcurrentDictionary<string, byte> haltedOn) : IApprovalCoordinator
{
    public async ValueTask<ApprovalRequest> RaiseAsync(
        string instanceId, string executorId, ApprovalGate gate, object? input, int superstep, CancellationToken cancellationToken)
        => Record(await inner.RaiseAsync(instanceId, executorId, gate, input, superstep, cancellationToken).ConfigureAwait(false));

    public async ValueTask<ApprovalRequest> RaiseAsync(
        string instanceId, string executorId, ApprovalGate gate, object? input, int superstep,
        ApprovalRaiseOptions options, CancellationToken cancellationToken)
        => Record(await inner.RaiseAsync(instanceId, executorId, gate, input, superstep, options, cancellationToken).ConfigureAwait(false));

    public ValueTask<ApprovalOutcome?> GetOutcomeAsync(string approvalId, CancellationToken cancellationToken)
        => inner.GetOutcomeAsync(approvalId, cancellationToken);

    private ApprovalRequest Record(ApprovalRequest approval)
    {
        if (approval.State == ApprovalState.Pending)
        {
            haltedOn.TryAdd(approval.ApprovalId, 0);
        }

        return approval;
    }
}
