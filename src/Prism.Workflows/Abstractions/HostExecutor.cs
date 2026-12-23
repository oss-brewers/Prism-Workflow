using System.Diagnostics;
using System.Runtime.ExceptionServices;
using Prism.Workflows.Abstractions.Middleware;
using Microsoft.Agents.AI.Workflows;

namespace Prism.Workflows.Abstractions;

/// <summary>Non-generic view of a host executor, used by the graph builder and the runtime.</summary>
public interface IHostExecutor
{
    string Id { get; }
    HostExecutorRuntime Runtime { get; set; }
    Type InputType { get; }
    Type OutputType { get; }
    IReadOnlyDictionary<string, object?> Metadata { get; }
}

/// <summary>
/// Lets a node put something on its instance's event stream, so a watcher can see work the framework
/// has no way to describe on the author's behalf.
/// </summary>
public interface INodeNotifier
{
    /// <summary>
    /// Emits <c>custom.&lt;name&gt;</c>. The prefix is applied here and cannot be opted out of, so a
    /// workflow can never shadow a framework event however it names its own.
    /// </summary>
    /// <exception cref="ArgumentException">
    /// The name is empty, contains whitespace, or has a leading or trailing dot. A malformed type is
    /// indistinguishable from an event that was never sent, so this throws rather than emitting one.
    /// </exception>
    ValueTask NotifyAsync(string name, object payload, CancellationToken cancellationToken);

    /// <summary>
    /// Framework-facing: emits a reserved event type with a published shape, such as
    /// <see cref="WorkflowEventTypes.LlmCompleted"/>.
    /// </summary>
    /// <remarks>
    /// Public because the built-in executors live outside this assembly's core, but guarded — the
    /// type must be one the framework declares, which is what keeps <see cref="NotifyAsync"/> the
    /// only door open to workflow authors.
    /// </remarks>
    ValueTask EmitReservedAsync(string eventType, object payload, bool transient, CancellationToken cancellationToken);
}

/// <summary>What a gate evaluation concluded for one invocation.</summary>
public enum GateOutcomeKind
{
    /// <summary>No gate, or the predicate did not trip. Run normally.</summary>
    Proceed,

    /// <summary>A decision already exists and approved this invocation. Run, possibly with modified input.</summary>
    ProceedApproved,

    /// <summary>Gate tripped and no decision exists. Raise an approval and park.</summary>
    Pause,

    /// <summary>A decision exists and rejected this invocation.</summary>
    Rejected,

    /// <summary>
    /// A decision exists and rejected this invocation, and the gate hands the rejection to the node:
    /// the node runs with <see cref="GateOutcome.Outcome"/>, and the instance continues.
    /// </summary>
    ProceedRejected
}

public sealed record GateOutcome(
    GateOutcomeKind Kind,
    ApprovalGate? Gate = null,
    object? ModifiedInput = null,
    string? ApprovalId = null,
    string? Comment = null,
    ApprovalOutcome? Outcome = null)
{
    public static GateOutcome Proceed { get; } = new(GateOutcomeKind.Proceed);
}

public interface IGateEvaluator
{
    /// <summary>Decides whether this invocation runs, pauses, or fails. Never mutates workflow state.</summary>
    ValueTask<GateOutcome> EvaluateAsync(string instanceId, string executorId, object? input, CancellationToken cancellationToken);
}

public interface IApprovalCoordinator
{
    /// <summary>Persists an approval request for a tripped gate. Called before the instance parks.</summary>
    ValueTask<ApprovalRequest> RaiseAsync(
        string instanceId, string executorId, ApprovalGate gate, object? input, int superstep, CancellationToken cancellationToken);

    /// <summary>
    /// Persists an approval request with the options a node that raises one itself needs: an idempotency
    /// key, so that a replayed superstep raises nothing new, and an initiator, where it is not the
    /// instance's.
    /// </summary>
    /// <remarks>
    /// A default member, so that a coordinator written before it still compiles; that one ignores the
    /// options.
    /// </remarks>
    ValueTask<ApprovalRequest> RaiseAsync(
        string instanceId, string executorId, ApprovalGate gate, object? input, int superstep,
        ApprovalRaiseOptions options, CancellationToken cancellationToken)
        => RaiseAsync(instanceId, executorId, gate, input, superstep, cancellationToken);

    /// <summary>The outcome of a settled approval as a node receives it; null while it is pending or unknown.</summary>
    /// <remarks>A default member returning null, for a coordinator written before nodes raised approvals themselves.</remarks>
    ValueTask<ApprovalOutcome?> GetOutcomeAsync(string approvalId, CancellationToken cancellationToken)
        => ValueTask.FromResult<ApprovalOutcome?>(null);
}

/// <summary>
/// The approval outcome of the delivery in progress, when there is one: the approval that let a gated
/// node run, or the rejection a <see cref="RejectionAction.ReturnToNode"/> gate handed to it.
/// </summary>
/// <remarks>
/// Ambient, because a node's <c>ExecuteCoreAsync</c> takes its own input type and nothing else. A node
/// whose input type is <see cref="ApprovalOutcome"/>, or <see cref="object"/>, receives a rejection as
/// its input as well.
/// </remarks>
public static class ApprovalContext
{
    private static readonly AsyncLocal<ApprovalOutcome?> CurrentValue = new();

    /// <summary>The outcome that applies to the delivery in progress, or null.</summary>
    public static ApprovalOutcome? Current => CurrentValue.Value;

    internal static IDisposable Begin(ApprovalOutcome? outcome)
    {
        ApprovalOutcome? previous = CurrentValue.Value;
        CurrentValue.Value = outcome;
        return new Restore(previous);
    }

    private sealed class Restore(ApprovalOutcome? previous) : IDisposable
    {
        public void Dispose() => CurrentValue.Value = previous;
    }
}

/// <summary>Options of a raise; see <see cref="IApprovalCoordinator.RaiseAsync(string, string, ApprovalGate, object?, int, ApprovalRaiseOptions, CancellationToken)"/>.</summary>
public sealed record ApprovalRaiseOptions
{
    /// <summary>
    /// A second raise for the same instance with the same key returns the first approval. A node
    /// should derive it from what it is asking about, so that a replay of the superstep asks the same.
    /// </summary>
    public string? IdempotencyKey { get; init; }

    /// <summary>The principal segregation of duties compares the decider with. Null copies the instance's initiator.</summary>
    public string? InitiatorId { get; init; }

    /// <summary>
    /// True when a node raises the approval itself rather than a gate in front of it. Its outcome is
    /// then returned to the node, rejection included, and the instance never dead-stops on it.
    /// </summary>
    public bool RaisedByNode { get; init; }
}

/// <summary>
/// Per-instance context injected into an executor by the graph builder. Executors are constructed by
/// the workflow definition before the instance id is known, so this cannot be constructor-injected.
/// </summary>
public sealed class HostExecutorRuntime
{
    /// <summary>
    /// Used when an executor is exercised outside a host (unit tests, local composition): no gate,
    /// no middleware, direct invocation.
    /// </summary>
    public static HostExecutorRuntime Unattached { get; } = new()
    {
        InstanceId = "unattached",
        Descriptor = new ExecutorDescriptor("unattached", typeof(object), "unattached", "0.0.0", ExecutionMode.Autonomous)
    };

    public required string InstanceId { get; init; }

    /// <summary>
    /// The instance's tenant. Needed by executors that emit something outside the run — a broker
    /// message must carry it, or a consumer cannot tell whose data it is holding (FR-4.7).
    /// </summary>
    public string? TenantId { get; init; }

    public required ExecutorDescriptor Descriptor { get; init; }
    public int Attempt { get; init; } = 1;
    public ExecutorDelegate? Pipeline { get; init; }
    public IGateEvaluator? Gates { get; init; }
    public IApprovalCoordinator? Approvals { get; init; }
    public IServiceProvider? Services { get; init; }

    /// <summary>
    /// The audit hook for this instance, present when the workflow definition declares an audit
    /// record. Executors call it to add their own constructs — plans, inputs, outputs — as the run
    /// progresses. Null when the workflow keeps no audit record.
    /// </summary>
    public IWorkflowAuditRecorder? Audit { get; init; }

    /// <summary>
    /// Present when the executor is attached to a host. Null outside one, exactly like
    /// <see cref="Audit"/>, so an executor exercised in isolation costs nothing.
    /// </summary>
    public INodeNotifier? Notify { get; init; }

    /// <summary>
    /// Called first thing when an executor begins handling a message, before anything is awaited.
    /// Returns the delivery's number within this run for this executor — the first message is 1 —
    /// which is how <see cref="AnnounceBeforePark"/> says which delivery it means.
    /// </summary>
    public Func<string, int>? DeliveryStarted { get; init; }

    /// <summary>
    /// Called when a delivery is about to park on an approval gate, before the approval is raised,
    /// with the number <see cref="DeliveryStarted"/> gave it.
    /// </summary>
    /// <remarks>
    /// An executor does not announce its invocations otherwise: the run loop records the engine's own
    /// invoked event, in stream order, after the previous node's completion. Only parking needs
    /// <c>executor.invoked</c> on the stream before the run loop might reach it, so that it precedes
    /// the approval the delivery raises. The run loop publishes each delivery's invocation exactly
    /// once, whichever of the two reaches it first.
    /// </remarks>
    public Func<string, int, ValueTask>? AnnounceBeforePark { get; init; }

    /// <summary>
    /// Asks the run to stop at the next superstep boundary and park, claimable from that superstep's
    /// checkpoint, as the drain asks of every run at shutdown. Null outside a host.
    /// </summary>
    public Action? RequestYield { get; init; }

    /// <summary>Ambient superstep, updated by the run loop as the engine advances.</summary>
    public Func<int>? SuperstepAccessor { get; init; }

    public int CurrentSuperstep => SuperstepAccessor?.Invoke() ?? 0;
}

/// <summary>
/// Base for every host executor. <see cref="HandleAsync"/> is sealed: gate evaluation and the
/// executor middleware pipeline live there and cannot be overridden away. Authors implement
/// <see cref="ExecuteCoreAsync"/>.
/// </summary>
/// <remarks>
/// <typeparamref name="TOut"/> is constrained to a reference type because the pause path returns
/// <c>null</c>, and the engine only auto-sends non-null handler results — that is what lets a gated
/// executor park without emitting a bogus message.
/// </remarks>
public abstract class HostExecutor<TIn, TOut> : Executor<TIn, TOut>, IHostExecutor
    where TOut : class
{
    protected HostExecutor(string id, ExecutorOptions? options = null) : base(id, options) { }

    public HostExecutorRuntime Runtime { get; set; } = HostExecutorRuntime.Unattached;

    public Type InputType => typeof(TIn);
    public Type OutputType => typeof(TOut);

    public virtual IReadOnlyDictionary<string, object?> Metadata => EmptyMetadata;

    private static readonly IReadOnlyDictionary<string, object?> EmptyMetadata =
        new Dictionary<string, object?>();

    public sealed override async ValueTask<TOut> HandleAsync(
        TIn message, IWorkflowContext context, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context);

        object? input = message;
        int delivery = Runtime.DeliveryStarted?.Invoke(Id) ?? 0;

        if (Runtime.Gates is { } gates)
        {
            GateOutcome outcome = await gates
                .EvaluateAsync(Runtime.InstanceId, Id, message, cancellationToken)
                .ConfigureAwait(false);

            switch (outcome.Kind)
            {
                case GateOutcomeKind.Rejected:
                    throw new ApprovalRejectedException(Id, outcome.ApprovalId ?? "unknown", outcome.Comment);

                case GateOutcomeKind.Pause:
                    // Nothing downstream of this point has run, so no side effect has occurred.
                    if (Runtime.AnnounceBeforePark is { } announce)
                    {
                        await announce(Id, delivery).ConfigureAwait(false);
                    }

                    if (Runtime.Approvals is { } approvals)
                    {
                        await approvals.RaiseAsync(
                            Runtime.InstanceId, Id, outcome.Gate ?? ApprovalGate.Autonomous,
                            message, Runtime.CurrentSuperstep, cancellationToken).ConfigureAwait(false);
                    }

                    await context.RequestHaltAsync().ConfigureAwait(false);
                    return null!;   // never auto-sent: the engine skips null handler results

                case GateOutcomeKind.ProceedApproved:
                    input = outcome.ModifiedInput is { } amended ? BindAmended(amended) : message;
                    break;

                case GateOutcomeKind.ProceedRejected:
                    // The node takes the rejection as its input when it can accept one; otherwise it
                    // runs on the message it parked on, with the rejection in ApprovalContext.
                    if (outcome.Outcome is { } rejection && rejection is TIn asInput)
                    {
                        input = asInput;
                    }

                    break;

                case GateOutcomeKind.Proceed:
                default:
                    break;
            }

            using (ApprovalContext.Begin(outcome.Outcome))
            {
                return await InvokeThroughPipelineAsync(input, context, cancellationToken).ConfigureAwait(false);
            }
        }

        return await InvokeThroughPipelineAsync(input, context, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Asks for an approval from inside the node, for something the node decides on itself — a tool
    /// call, a payment line — rather than for the node's whole input, which a gate covers.
    /// </summary>
    /// <param name="context">The workflow context of the delivery in progress.</param>
    /// <param name="subject">What the approval is for, stored as its executor id; for example <c>tool:refund</c>. Not this node's own id.</param>
    /// <param name="gate">Assignees, quorum, expiry and escalation of the approval.</param>
    /// <param name="view">What an approver is shown, stored as the proposed input. Keep secrets out of it.</param>
    /// <param name="idempotencyKey">
    /// Names this request among the instance's approvals. Derive it from what is asked, so that a replay
    /// of the superstep asks the same and finds the approval it raised before.
    /// </param>
    /// <returns>
    /// The outcome once the approval is settled — approved, rejected or expired, never a dead stop.
    /// Null while it is pending: the run has been asked to halt, and the node should return without
    /// sending anything. The instance parks, and when the approval is settled the node is delivered the
    /// same message again; this call then returns the outcome.
    /// </returns>
    protected async ValueTask<ApprovalOutcome?> RequestApprovalAsync(
        IWorkflowContext context, string subject, ApprovalGate gate, object? view, string idempotencyKey,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentException.ThrowIfNullOrWhiteSpace(subject);
        ArgumentNullException.ThrowIfNull(gate);
        ArgumentException.ThrowIfNullOrWhiteSpace(idempotencyKey);

        IApprovalCoordinator approvals = Runtime.Approvals
            ?? throw new InvalidOperationException(
                $"Executor '{Id}' asked for an approval, but it is not attached to a host that raises them.");

        ApprovalRequest approval = await approvals.RaiseAsync(
            Runtime.InstanceId, subject, gate, view, Runtime.CurrentSuperstep,
            new ApprovalRaiseOptions { IdempotencyKey = idempotencyKey, RaisedByNode = true },
            cancellationToken).ConfigureAwait(false);

        if (approval.State != ApprovalState.Pending
            && await approvals.GetOutcomeAsync(approval.ApprovalId, cancellationToken).ConfigureAwait(false) is { } outcome)
        {
            return outcome;
        }

        await context.RequestHaltAsync().ConfigureAwait(false);
        return null;
    }

    /// <summary>
    /// An approver's amendment arrives as the JSON they submitted, and the node must run on its
    /// declared input type. Passed through untouched, the amendment failed the cast in
    /// <see cref="ExecuteTerminalAsync"/> and dead-stopped an instance whose approval read Approved.
    /// </summary>
    private TIn BindAmended(object amended)
    {
        if (amended is TIn typed)
        {
            return typed;
        }

        if (amended is not System.Text.Json.JsonElement json)
        {
            throw new InvalidOperationException(
                $"Executor '{Id}' was approved with a modified input of type '{amended.GetType().Name}', " +
                $"which is neither its input type '{typeof(TIn).Name}' nor JSON.");
        }

        try
        {
            return System.Text.Json.JsonSerializer.Deserialize<TIn>(json, Core.JsonOptions.Default)
                ?? throw new InvalidOperationException(
                    $"Executor '{Id}' was approved with a modified input that binds to null.");
        }
        catch (System.Text.Json.JsonException ex)
        {
            throw new InvalidOperationException(
                $"Executor '{Id}' was approved with a modified input that does not bind to '{typeof(TIn).Name}': {ex.Message}", ex);
        }
    }

    private async ValueTask<TOut> InvokeThroughPipelineAsync(
        object? input, IWorkflowContext context, CancellationToken cancellationToken)
    {
        var invocation = new ExecutorInvocationContext
        {
            InstanceId = Runtime.InstanceId,
            Descriptor = Runtime.Descriptor,
            Superstep = Runtime.CurrentSuperstep,
            Attempt = Runtime.Attempt,
            Input = input,
            WorkflowContext = context,
            Services = Runtime.Services
        };
        invocation.Items[MiddlewareContextKeys.ApprovalOutcome] = ApprovalContext.Current;

        long start = Stopwatch.GetTimestamp();
        try
        {
            ExecutorDelegate pipeline = Runtime.Pipeline ?? ExecuteTerminalAsync;
            await pipeline(invocation, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            invocation.Elapsed = Stopwatch.GetElapsedTime(start);
        }

        if (invocation.Exception is { } exception)
        {
            // Preserves the original stack for the workflow's classifier.
            ExceptionDispatchInfo.Capture(exception).Throw();
        }

        return (TOut)invocation.Output!;
    }

    /// <summary>
    /// The innermost delegate of the executor pipeline. Exceptions are captured rather than thrown so
    /// middleware can observe, replace, or swallow them as it unwinds.
    /// </summary>
    public async ValueTask ExecuteTerminalAsync(ExecutorInvocationContext context, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        try
        {
            context.Output = await ExecuteCoreAsync(
                (TIn)context.Input!, context.WorkflowContext!, cancellationToken).ConfigureAwait(false);
            context.Exception = null;
        }
        catch (Exception ex)
        {
            context.Exception = ex;
            context.Output = null;
        }
    }

    /// <summary>Author-implemented work.</summary>
    protected abstract ValueTask<TOut> ExecuteCoreAsync(TIn input, IWorkflowContext context, CancellationToken cancellationToken);
}
