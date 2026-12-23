using System.Text.Json.Serialization;

namespace Prism.Workflows.Abstractions;

/// <summary>Whether an executor runs on its own or pauses for a human decision (PRD FR-9.1).</summary>
public enum ExecutionMode
{
    Autonomous,
    RequireApproval,
    Conditional
}

/// <summary>What happens when an approval window closes with no decision (PRD FR-9.9).</summary>
public enum ExpiryAction
{
    DeadStop,
    Reject,
    AutoApprove,
    Escalate
}

/// <summary>What a rejection at a gate does to the instance.</summary>
public enum RejectionAction
{
    /// <summary>The instance dead-stops. Today's behaviour, and the default.</summary>
    DeadStop,

    /// <summary>
    /// The node runs with the rejection as its input, an <see cref="ApprovalOutcome"/> carrying the
    /// decider and the reason, and the instance continues. The node must accept that type.
    /// </summary>
    ReturnToNode
}

public enum ApprovalState
{
    Pending,
    Approved,
    Rejected,
    Expired,
    Cancelled
}

public enum ApprovalOutcomeKind
{
    Approve,
    Reject,
    ApproveWithModification
}

/// <summary>
/// Gate configuration for one executor. Immutable; produced by <see cref="ApprovalGateBuilder"/>.
/// </summary>
public sealed record ApprovalGate
{
    public static ApprovalGate Autonomous { get; } = new();

    public ExecutionMode Mode { get; init; } = ExecutionMode.Autonomous;

    /// <summary>Evaluated only when <see cref="Mode"/> is <see cref="ExecutionMode.Conditional"/>.</summary>
    /// <remarks>
    /// Never serialized: gates round-trip through the policy store as data, and a predicate only
    /// exists on the gate the definition itself declared.
    /// </remarks>
    [JsonIgnore]
    public Func<object, ValueTask<bool>>? Predicate { get; init; }

    public string? Reason { get; init; }
    public IReadOnlyList<string> Assignees { get; init; } = [];
    public int RequiredApprovers { get; init; } = 1;
    public TimeSpan Expiry { get; init; } = TimeSpan.FromHours(24);
    public ExpiryAction OnExpiry { get; init; } = ExpiryAction.DeadStop;
    public IReadOnlyList<string> EscalationAssignees { get; init; } = [];

    /// <summary>
    /// How much longer an escalated approval stays open. Null extends it by <see cref="Expiry"/> again.
    /// </summary>
    public TimeSpan? EscalationWindow { get; init; }

    public bool AllowModification { get; init; }
    public bool RequireSegregationOfDuties { get; init; }

    /// <summary>What a rejection does: dead-stop the instance, or hand the rejection to the node.</summary>
    public RejectionAction OnRejection { get; init; } = RejectionAction.DeadStop;

    /// <summary>
    /// The definition declared the node as taking no gate: a tenant's policy for it is refused when
    /// written and ignored when evaluated. Set by <see cref="WorkflowBuildContext.UngatedNode(IHostExecutor)"/>.
    /// </summary>
    public bool Ungated { get; init; }

    /// <summary>
    /// Marks this gate as the author's floor. Tenant configuration may still tighten a locked gate,
    /// but may never loosen it — the API rejects such a write and the evaluator re-tightens anything
    /// that reached the policy store by another route.
    /// </summary>
    public bool Locked { get; init; }
}

public sealed class ApprovalGateBuilder
{
    private ApprovalGate _gate = new() { Mode = ExecutionMode.RequireApproval };

    public ApprovalGateBuilder Mode(ExecutionMode mode)
    {
        _gate = _gate with { Mode = mode };
        return this;
    }

    /// <summary>Typed predicate. A message of an unexpected type never trips the gate.</summary>
    public ApprovalGateBuilder When<T>(Func<T, bool> predicate)
    {
        ArgumentNullException.ThrowIfNull(predicate);
        _gate = _gate with
        {
            Mode = ExecutionMode.Conditional,
            Predicate = input => new ValueTask<bool>(input is T typed && predicate(typed))
        };
        return this;
    }

    public ApprovalGateBuilder WhenAsync(Func<object, ValueTask<bool>> predicate)
    {
        ArgumentNullException.ThrowIfNull(predicate);
        _gate = _gate with { Mode = ExecutionMode.Conditional, Predicate = predicate };
        return this;
    }

    public ApprovalGateBuilder Reason(string reason)
    {
        _gate = _gate with { Reason = reason };
        return this;
    }

    public ApprovalGateBuilder AssignTo(params string[] assignees)
    {
        _gate = _gate with { Assignees = assignees };
        return this;
    }

    public ApprovalGateBuilder RequireApprovers(int count)
    {
        if (count < 1) throw new ArgumentOutOfRangeException(nameof(count), "At least one approver is required.");
        _gate = _gate with { RequiredApprovers = count };
        return this;
    }

    public ApprovalGateBuilder ExpiresAfter(TimeSpan expiry)
    {
        if (expiry <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(expiry));
        _gate = _gate with { Expiry = expiry };
        return this;
    }

    public ApprovalGateBuilder OnExpiry(ExpiryAction action, params string[] escalationAssignees)
    {
        _gate = _gate with { OnExpiry = action, EscalationAssignees = escalationAssignees };
        return this;
    }

    /// <summary>How much longer an escalated approval stays open; see <see cref="ApprovalGate.EscalationWindow"/>.</summary>
    public ApprovalGateBuilder EscalationWindow(TimeSpan window)
    {
        if (window <= TimeSpan.Zero) throw new ArgumentOutOfRangeException(nameof(window));
        _gate = _gate with { EscalationWindow = window };
        return this;
    }

    /// <summary>What a rejection does; see <see cref="ApprovalGate.OnRejection"/>.</summary>
    public ApprovalGateBuilder OnRejection(RejectionAction action)
    {
        _gate = _gate with { OnRejection = action };
        return this;
    }

    public ApprovalGateBuilder AllowModification(bool allow = true)
    {
        _gate = _gate with { AllowModification = allow };
        return this;
    }

    public ApprovalGateBuilder RequireSegregationOfDuties(bool require = true)
    {
        _gate = _gate with { RequireSegregationOfDuties = require };
        return this;
    }

    /// <summary>Forbids tenant configuration from loosening this gate (PRD FR-9.2).</summary>
    public ApprovalGateBuilder Locked(bool locked = true)
    {
        _gate = _gate with { Locked = locked };
        return this;
    }

    public ApprovalGate Build() => _gate;
}

/// <summary>A durable approval request. Persisted before the instance parks.</summary>
public sealed record ApprovalRequest
{
    public required string ApprovalId { get; init; }
    public required string InstanceId { get; init; }
    public required string TenantId { get; init; }
    public required string ExecutorId { get; init; }
    public int Superstep { get; init; }
    public string? CheckpointId { get; init; }
    public string? Reason { get; init; }
    public string? ProposedInputJson { get; init; }
    public IReadOnlyList<string> Assignees { get; init; } = [];
    public int RequiredApprovers { get; init; } = 1;
    public bool AllowModification { get; init; }
    public bool RequireSegregationOfDuties { get; init; }

    /// <summary>Principal that started the instance. Compared against the decider when SoD is on.</summary>
    public string? InitiatorId { get; init; }

    public ApprovalState State { get; init; } = ApprovalState.Pending;
    public required DateTimeOffset CreatedAt { get; init; }
    public required DateTimeOffset ExpiresAt { get; init; }
    public ExpiryAction OnExpiry { get; init; } = ExpiryAction.DeadStop;
    public bool EscalatedOnce { get; init; }

    /// <summary>Who an escalation hands the approval to.</summary>
    public IReadOnlyList<string> EscalationAssignees { get; init; } = [];

    /// <summary>How long an escalation extends the approval by. Null extends it by its original window.</summary>
    public TimeSpan? EscalationWindow { get; init; }

    /// <summary>What a rejection does to the instance.</summary>
    public RejectionAction OnRejection { get; init; } = RejectionAction.DeadStop;

    /// <summary>
    /// Makes a raise idempotent: a second raise for the same instance with the same key returns the first
    /// approval. A replayed superstep raises with the key it raised with before, so it creates nothing new.
    /// </summary>
    public string? IdempotencyKey { get; init; }

    /// <summary>
    /// True for an approval a node raised itself through <see cref="IApprovalCoordinator"/>, rather than a
    /// gate in front of the node. Such an approval always returns its outcome to the node.
    /// </summary>
    public bool RaisedByNode { get; init; }
}

/// <summary>
/// The outcome of an approval, as a node receives it: after a gate with
/// <see cref="RejectionAction.ReturnToNode"/> rejects, or when a node that raised an approval itself
/// is resumed.
/// </summary>
public sealed record ApprovalOutcome
{
    public required string ApprovalId { get; init; }

    /// <summary>The state the approval ended in: approved, rejected or expired.</summary>
    public required ApprovalState State { get; init; }

    public bool Approved => State == ApprovalState.Approved;

    /// <summary>Who decided; for an expiry, the system principal that applied it.</summary>
    public string? DeciderId { get; init; }

    /// <summary>The decider's comment, which for a rejection is the reason.</summary>
    public string? Reason { get; init; }

    /// <summary>An approver's amended input, as JSON, when the gate allowed modification.</summary>
    public string? ModifiedInputJson { get; init; }

    /// <summary>The input the approval was raised over, as JSON.</summary>
    public string? ProposedInputJson { get; init; }
}

public sealed record ApprovalDecision
{
    public required string ApprovalId { get; init; }
    public required string DeciderId { get; init; }
    public required ApprovalOutcomeKind Outcome { get; init; }
    public string? Comment { get; init; }
    public string? ModifiedInputJson { get; init; }
    public required DateTimeOffset DecidedAt { get; init; }
    public bool AutoApproved { get; init; }
}

/// <summary>Result of applying a decision, mapped to HTTP by the API layer.</summary>
public enum DecisionResultKind
{
    Accepted,
    AlreadyDecided,
    NotFound,
    Forbidden,
    InvalidModification,
    QuorumPending
}

public sealed record DecisionResult(DecisionResultKind Kind, ApprovalRequest? Approval = null, string? Detail = null)
{
    public bool IsSuccess => Kind is DecisionResultKind.Accepted or DecisionResultKind.QuorumPending;
}
