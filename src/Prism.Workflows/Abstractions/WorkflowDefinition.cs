using Microsoft.Agents.AI.Workflows;

namespace Prism.Workflows.Abstractions;

/// <summary>Non-generic definition surface used by the registry and runner.</summary>
public interface IWorkflowDefinition
{
    string Name { get; }
    string Version { get; }
    Type ContextType { get; }
    Type ResultType { get; }

    ValueTask<Workflow> BuildAsync(WorkflowBuildContext context, CancellationToken cancellationToken);

    FailureDisposition Classify(WorkflowFailure failure);
}

/// <summary>Typed workflow definition. Authors implement this and nothing else.</summary>
public interface IWorkflowDefinition<TContext, TResult> : IWorkflowDefinition
    where TContext : notnull
{
    Type IWorkflowDefinition.ContextType => typeof(TContext);

    Type IWorkflowDefinition.ResultType => typeof(TResult);

    FailureDisposition IWorkflowDefinition.Classify(WorkflowFailure failure)
        => DefaultFailureClassifier.Instance.Classify(failure);
}

/// <summary>
/// Implemented by a definition that was authored somewhere other than C#, so the catalog can say
/// where a workflow came from and which revision of that source is running.
/// </summary>
/// <remarks>
/// <para>
/// The framework names no front end, the bundled DSL included: a front end answers for itself, and
/// the catalog reports <c>compiled</c> for any definition that does not implement this. That keeps
/// provenance discoverable without the runtime knowing what front ends exist, so one written outside
/// this assembly is reported on the same terms as the one shipped inside it.
/// </para>
/// <para>
/// <see cref="DocumentHash"/> is what makes two hosts comparable: same name, same version and same
/// hash is the same workflow, and a differing hash for a published version is a deployment fault
/// rather than a curiosity.
/// </para>
/// </remarks>
public interface IDocumentAuthoredWorkflow
{
    /// <summary>The front end that produced this definition, lowercase — for example <c>dsl</c>.</summary>
    string Source { get; }

    /// <summary>The canonical hash of the source document.</summary>
    string DocumentHash { get; }
}

/// <summary>
/// One executor node of a workflow graph as the definition declared it. Produced during a build and
/// surfaced by the catalog API so a tenant can see what there is to configure.
/// </summary>
/// <remarks>
/// <c>Configurable</c> is false for <see cref="WorkflowBuildContext.RawNode"/> bindings: they run
/// outside the host executor pipeline and therefore cannot carry an approval gate at all.
/// </remarks>
public sealed record WorkflowNodeDescriptor(
    string ExecutorId,
    string ExecutorType,
    string? InputType,
    string? OutputType,
    ApprovalGate DeclaredGate,
    bool Configurable);

/// <summary>
/// Supplied to <see cref="IWorkflowDefinition.BuildAsync"/>. The single place approval gates are
/// declared and the only supported way to attach an executor to the host runtime.
/// </summary>
public sealed class WorkflowBuildContext
{
    private readonly Func<IHostExecutor, ApprovalGate, ExecutorBinding> _attach;

    public WorkflowBuildContext(
        string instanceId,
        string tenantId,
        string workflowName,
        string workflowVersion,
        int attempt,
        IServiceProvider? services,
        Func<IHostExecutor, ApprovalGate, ExecutorBinding> attach,
        IWorkflowAuditRecorder? audit = null)
    {
        InstanceId = instanceId;
        TenantId = tenantId;
        WorkflowName = workflowName;
        WorkflowVersion = workflowVersion;
        Attempt = attempt;
        Services = services;
        Audit = audit;
        _attach = attach ?? throw new ArgumentNullException(nameof(attach));
    }

    public string InstanceId { get; }
    public string TenantId { get; }
    public string WorkflowName { get; }
    public string WorkflowVersion { get; }
    public int Attempt { get; }
    public IServiceProvider? Services { get; }

    /// <summary>
    /// The audit hook for this instance, present when the definition implements
    /// <see cref="IAuditedWorkflowDefinition"/>. Available here so a definition can hand it to the
    /// executors it constructs; executors attached with <see cref="Node(IHostExecutor, Action{ApprovalGateBuilder}?)"/> also reach it through
    /// <see cref="HostExecutorRuntime.Audit"/>.
    /// </summary>
    public IWorkflowAuditRecorder? Audit { get; }

    /// <summary>Gates declared during this build, by executor id. Read by the runtime.</summary>
    public IReadOnlyDictionary<string, ApprovalGate> Gates => _gates;

    /// <summary>
    /// Every node attached during this build, in declaration order. Read by the catalog API to
    /// describe what a tenant may configure.
    /// </summary>
    public IReadOnlyList<WorkflowNodeDescriptor> Nodes => _nodes;

    private readonly Dictionary<string, ApprovalGate> _gates = [];
    private readonly List<WorkflowNodeDescriptor> _nodes = [];

    /// <summary>
    /// Attaches a host executor: wires the middleware pipeline, the gate, and the instance runtime,
    /// and returns the binding to use in the graph.
    /// </summary>
    public ExecutorBinding Node(IHostExecutor executor, Action<ApprovalGateBuilder>? gate = null)
    {
        ArgumentNullException.ThrowIfNull(executor);

        return AttachNode(executor, gate, executor.GetType().Name, executor.InputType.Name, executor.OutputType.Name);
    }

    /// <inheritdoc cref="Node(IHostExecutor, Action{ApprovalGateBuilder}?)"/>
    /// <remarks>
    /// Present so a host executor passed as itself binds here rather than to the
    /// <see cref="Executor"/> overload, which every host executor also matches.
    /// </remarks>
    public ExecutorBinding Node<TExecutor>(TExecutor executor, Action<ApprovalGateBuilder>? gate = null)
        where TExecutor : IHostExecutor
        => Node((IHostExecutor)executor, gate);

    /// <summary>
    /// Attaches an Agent Framework executor the author did not write as a host executor — a canvas
    /// node, a library's executor — so it can be gated, runs inside the executor middleware pipeline,
    /// and appears in the catalog as configurable.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The executor is wrapped by an adapter with the same id and the same accepted, sent and yielded
    /// types, so the graph is wired exactly as it would be with <see cref="RawNode"/>, and the run
    /// records the same events. Its lifecycle hooks are forwarded, so state it keeps in fields and
    /// saves in its checkpoint hooks survives a resume.
    /// </para>
    /// <para>
    /// For an executor instance only. <c>AIAgent</c> bindings, request ports and sub-workflows are
    /// factories rather than instances: bind those with <see cref="RawNode"/>, and put
    /// <see cref="Gate{TMessage}"/> in front of one to require approval before it runs.
    /// </para>
    /// </remarks>
    public ExecutorBinding Node(Executor executor, Action<ApprovalGateBuilder>? gate = null)
    {
        ArgumentNullException.ThrowIfNull(executor);

        // A host executor reached here through a variable typed as Executor. Wrapping it would gate it
        // twice and run its middleware twice.
        if (executor is IHostExecutor host)
        {
            return Node(host, gate);
        }

        var adapter = new Core.FrameworkExecutorAdapter(executor);
        return AttachNode(adapter, gate, executor.GetType().Name, adapter.InputTypeName, adapter.OutputTypeName);
    }

    /// <summary>
    /// Attaches a host executor that must never be gated: it runs inside the middleware pipeline as a
    /// <see cref="Node(IHostExecutor, Action{ApprovalGateBuilder}?)"/> does, but a tenant's gate policy
    /// for it is refused when written and ignored at run time.
    /// </summary>
    /// <remarks>
    /// For a node whose pausing would break the workflow — an agent's turn loop, a node that must answer
    /// within a deadline. Such a node can still ask for approval of something it decides itself, through
    /// <c>RequestApprovalAsync</c>.
    /// </remarks>
    public ExecutorBinding UngatedNode(IHostExecutor executor)
    {
        ArgumentNullException.ThrowIfNull(executor);
        return AttachNode(executor, null, executor.GetType().Name, executor.InputType.Name, executor.OutputType.Name, ungated: true);
    }

    /// <inheritdoc cref="UngatedNode(IHostExecutor)"/>
    /// <remarks>Present so a host executor passed as itself binds here rather than to the <see cref="Executor"/> overload.</remarks>
    public ExecutorBinding UngatedNode<TExecutor>(TExecutor executor)
        where TExecutor : IHostExecutor
        => UngatedNode((IHostExecutor)executor);

    /// <inheritdoc cref="UngatedNode(IHostExecutor)"/>
    public ExecutorBinding UngatedNode(Executor executor)
    {
        ArgumentNullException.ThrowIfNull(executor);
        if (executor is IHostExecutor host)
        {
            return UngatedNode(host);
        }

        var adapter = new Core.FrameworkExecutorAdapter(executor);
        return AttachNode(adapter, null, executor.GetType().Name, adapter.InputTypeName, adapter.OutputTypeName, ungated: true);
    }

    private ExecutorBinding AttachNode(
        IHostExecutor executor, Action<ApprovalGateBuilder>? gate, string executorType, string? inputType, string? outputType,
        bool ungated = false)
    {
        ApprovalGate configured = ApprovalGate.Autonomous;
        if (gate is not null)
        {
            var builder = new ApprovalGateBuilder();
            gate(builder);
            configured = builder.Build();
        }

        if (ungated)
        {
            configured = ApprovalGate.Autonomous with { Ungated = true };
        }

        _gates[executor.Id] = configured;
        Record(new WorkflowNodeDescriptor(executor.Id, executorType, inputType, outputType, configured, Configurable: !ungated));

        return _attach(executor, configured);
    }

    /// <summary>
    /// Puts an approval gate in front of whatever the author wires after it: an identity node that
    /// passes its <typeparamref name="TMessage"/> on once the gate allows it.
    /// </summary>
    /// <remarks>
    /// The way to require approval before a node that cannot carry a gate itself — a raw framework
    /// executor, an <c>AIAgent</c> binding, a sub-workflow. Nothing after it runs until the gate has
    /// decided, an approver may amend the message when the gate permits it, and a tenant can configure
    /// it like any other node. It is a node of its own, so the graph gains one id and one pair of
    /// executor events; it does not bring executor middleware to the node behind it.
    /// </remarks>
    /// <param name="id">The gate node's own id, distinct from the node it protects.</param>
    /// <param name="gate">The gate, as <see cref="Node(IHostExecutor, Action{ApprovalGateBuilder}?)"/> takes it.</param>
    public ExecutorBinding Gate<TMessage>(string id, Action<ApprovalGateBuilder> gate)
        where TMessage : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(id);
        ArgumentNullException.ThrowIfNull(gate);

        return Node(new Executors.GateExecutor<TMessage>(id), gate);
    }

    /// <summary>
    /// Escape hatch for raw framework executors and <c>AIAgent</c> bindings. These participate in the
    /// graph but not in executor middleware, and cannot be approval-gated themselves; put
    /// <see cref="Gate{TMessage}"/> in front of one to require approval before it runs.
    /// </summary>
    public ExecutorBinding RawNode(ExecutorBinding binding, Action<ApprovalGateBuilder>? gate = null)
    {
        ArgumentNullException.ThrowIfNull(binding);

        if (gate is not null)
        {
            throw new InvalidOperationException(
                $"Executor '{binding.Id}' is bound via RawNode and cannot be approval-gated. " +
                $"Wire context.Gate<TMessage>(\"approve-{binding.Id}\", gate => ...) in front of it to require " +
                "approval before it runs, or make it a HostExecutor<TIn, TOut> and attach it with Node.");
        }

        Record(new WorkflowNodeDescriptor(
            binding.Id, binding.GetType().Name, null, null, ApprovalGate.Autonomous, Configurable: false));

        return binding;
    }

    /// <summary>Last declaration of an id wins, matching how <see cref="Gates"/> is built.</summary>
    private void Record(WorkflowNodeDescriptor node)
    {
        int existing = _nodes.FindIndex(n => string.Equals(n.ExecutorId, node.ExecutorId, StringComparison.Ordinal));
        if (existing >= 0)
        {
            _nodes[existing] = node;
        }
        else
        {
            _nodes.Add(node);
        }
    }

    /// <summary>Build context for read-only inspection (graph rendering), with no runtime attachment.</summary>
    public static WorkflowBuildContext ForInspection(
        string workflowName, string workflowVersion, IServiceProvider? services = null)
        => new("inspection", "inspection", workflowName, workflowVersion, 0, services,
            (executor, _) =>
            {
                executor.Runtime = HostExecutorRuntime.Unattached;
                return (Executor)executor;
            });
}
