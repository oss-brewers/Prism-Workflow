using System.Security.Claims;
using System.Text.Json;
using Prism.Workflows.Abstractions;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Prism.Workflows.Core;

public interface IApprovalService : IApprovalCoordinator
{
    /// <summary>
    /// Applies a decision in the ambient <see cref="TenantScope"/>, with no tenant of its own.
    /// </summary>
    /// <remarks>
    /// Kept for one major version. Outside a tenant scope it checks no tenant, which is what it did
    /// before; a caller that knows the tenant it acts for passes it to the overload that takes one.
    /// </remarks>
    [Obsolete("Pass the caller's tenant: ApplyDecisionAsync(approvalId, input, user, tenantId, cancellationToken). " +
              "This overload checks a tenant only inside a TenantScope, and is removed in the next major version.")]
    ValueTask<DecisionResult> ApplyDecisionAsync(
        string approvalId, ApprovalDecisionInput input, ClaimsPrincipal? user, CancellationToken cancellationToken);

    /// <summary>
    /// Applies a decision for a caller acting for <paramref name="tenantId"/>. An approval of another
    /// tenant is refused with <see cref="DecisionResultKind.NotFound"/>, the answer an approval that
    /// does not exist gets, and the refusal is audited.
    /// </summary>
    /// <param name="tenantId">The caller's tenant; null in the system scope, which may decide any approval.</param>
    ValueTask<DecisionResult> ApplyDecisionAsync(
        string approvalId, ApprovalDecisionInput input, ClaimsPrincipal? user, string? tenantId, CancellationToken cancellationToken)
#pragma warning disable CS0618 // the default forwards to the overload it replaces, for implementations written before it
        => ApplyDecisionAsync(approvalId, input, user, cancellationToken);
#pragma warning restore CS0618

    ValueTask<int> SweepExpiredAsync(CancellationToken cancellationToken);
}

public sealed record ApprovalDecisionInput
{
    public required ApprovalOutcomeKind Decision { get; init; }
    public string? Comment { get; init; }
    public JsonElement? ModifiedInput { get; init; }
    public string? DeciderIdOverride { get; init; }
}

/// <summary>
/// Owns the approval lifecycle: raising a request when a gate trips or a node asks, applying decisions
/// under single-winner concurrency, and applying expiry policy.
/// </summary>
/// <remarks>
/// <para>
/// <b>The order of a decision.</b> The decision is stored, then the instance is woken, then the event
/// and the audit record are written. An audit store that fails therefore never leaves a decided
/// approval with a parked instance: its write is retried, and a failure is logged, never propagated.
/// </para>
/// <para>
/// <b>A wake is conditional.</b> It moves an instance from <see cref="InstanceStatus.AwaitingApproval"/>
/// to <see cref="InstanceStatus.Dispatchable"/> and nothing else: an instance a runner still holds is
/// left to that runner, which looks for decided approvals again after it parks. It also waits for the
/// last pending approval of the instance, so several approvals of one superstep resume the run once.
/// A rejection that dead-stops wakes at once.
/// </para>
/// </remarks>
public sealed class ApprovalCoordinator : IApprovalService
{
    /// <summary>The principal that applies expiry policy, recorded as the decider of what it decides.</summary>
    public const string ExpiryPrincipal = "system:expiry";

    private const int AuditAttempts = 3;

    private readonly IApprovalStore _approvals;
    private readonly IInstanceStore _instances;
    private readonly INotificationSink _events;
    private readonly NotificationSequencer _sequencer;
    private readonly IAuditStore? _audit;
    private readonly IEventStore? _eventStore;
    private readonly TimeProvider _clock;
    private readonly ApprovalOptions _options;
    private readonly ILogger _logger;

    public ApprovalCoordinator(
        IApprovalStore approvals,
        IInstanceStore instances,
        INotificationSink events,
        NotificationSequencer sequencer,
        IAuditStore? audit = null,
        TimeProvider? clock = null,
        IEventStore? eventStore = null,
        ApprovalOptions? options = null,
        ILogger<ApprovalCoordinator>? logger = null)
    {
        _approvals = approvals;
        _instances = instances;
        _events = events;
        _sequencer = sequencer ?? throw new ArgumentNullException(nameof(sequencer));
        _audit = audit;
        _eventStore = eventStore;
        _clock = clock ?? TimeProvider.System;
        _options = options ?? new ApprovalOptions();
        _logger = (ILogger?)logger ?? NullLogger.Instance;
    }

    /// <summary>
    /// Approval events share the instance's sequence space with progress events — that is what puts
    /// them on the same SSE stream and inside the same Last-Event-ID replay guarantee. The store assigns
    /// the number; the sequencer's guess only matters to a store written before it did.
    /// </summary>
    private async ValueTask PublishAsync(EventEnvelope envelope, CancellationToken cancellationToken)
        => await _events.PublishAsync(
            envelope with
            {
                Sequence = await _sequencer.NextAfterStoredAsync(envelope.InstanceId, _eventStore, cancellationToken).ConfigureAwait(false)
            },
            cancellationToken).ConfigureAwait(false);

    public ValueTask<ApprovalRequest> RaiseAsync(
        string instanceId, string executorId, ApprovalGate gate, object? input, int superstep, CancellationToken cancellationToken)
        => RaiseAsync(instanceId, executorId, gate, input, superstep, new ApprovalRaiseOptions(), cancellationToken);

    public async ValueTask<ApprovalRequest> RaiseAsync(
        string instanceId, string executorId, ApprovalGate gate, object? input, int superstep,
        ApprovalRaiseOptions options, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(gate);
        ArgumentNullException.ThrowIfNull(options);

        // A replayed superstep raises again with the key it raised with before: the first approval is
        // returned, decided or not, and nothing new is created or announced.
        if (options.IdempotencyKey is { Length: > 0 } key &&
            await _approvals.FindByIdempotencyKeyAsync(instanceId, key, cancellationToken).ConfigureAwait(false) is { } earlier)
        {
            return earlier;
        }

        WorkflowInstance? instance = await _instances.GetAsync(instanceId, cancellationToken).ConfigureAwait(false);
        DateTimeOffset now = _clock.GetUtcNow();

        var request = new ApprovalRequest
        {
            ApprovalId = IdGenerator.NewId("apr"),
            InstanceId = instanceId,
            TenantId = instance?.TenantId ?? TenantScope.CurrentTenant ?? "unknown",
            ExecutorId = executorId,
            Superstep = superstep,
            CheckpointId = instance?.LatestCheckpointId,
            Reason = gate.Reason,
            ProposedInputJson = input is null ? null : JsonSerializer.Serialize(input),
            Assignees = gate.Assignees,
            RequiredApprovers = gate.RequiredApprovers,
            AllowModification = gate.AllowModification,
            RequireSegregationOfDuties = gate.RequireSegregationOfDuties,
            InitiatorId = options.InitiatorId ?? instance?.InitiatorId,
            State = ApprovalState.Pending,
            CreatedAt = now,
            ExpiresAt = now + gate.Expiry,
            OnExpiry = gate.OnExpiry,
            EscalationAssignees = gate.EscalationAssignees,
            EscalationWindow = gate.EscalationWindow,
            OnRejection = options.RaisedByNode ? RejectionAction.ReturnToNode : gate.OnRejection,
            IdempotencyKey = options.IdempotencyKey,
            RaisedByNode = options.RaisedByNode
        };

        ApprovalRequest created = await _approvals.CreateAsync(request, cancellationToken).ConfigureAwait(false);

        // Of two concurrent raises with one key, the store keeps one; only its raiser announces it.
        if (string.Equals(created.ApprovalId, request.ApprovalId, StringComparison.Ordinal))
        {
            await PublishAsync(NotificationFactory.ApprovalRequested(created), cancellationToken).ConfigureAwait(false);
        }

        return created;
    }

    [Obsolete("Pass the caller's tenant.")]
    public ValueTask<DecisionResult> ApplyDecisionAsync(
        string approvalId, ApprovalDecisionInput input, ClaimsPrincipal? user, CancellationToken cancellationToken)
        => ApplyDecisionAsync(approvalId, input, user, TenantScope.CurrentTenant, cancellationToken);

    public async ValueTask<DecisionResult> ApplyDecisionAsync(
        string approvalId, ApprovalDecisionInput input, ClaimsPrincipal? user, string? tenantId, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(input);

        ApprovalRequest? approval = await _approvals.GetAsync(approvalId, cancellationToken).ConfigureAwait(false);

        string deciderId = input.DeciderIdOverride
            ?? user?.FindFirst(ClaimTypes.NameIdentifier)?.Value
            ?? user?.FindFirst("sub")?.Value
            ?? "anonymous";

        // Another tenant's approval gets the answer an unknown one gets, so that a caller cannot learn
        // that it exists. The attempt is still worth recording.
        if (approval is not null && tenantId is not null && !string.Equals(approval.TenantId, tenantId, StringComparison.Ordinal))
        {
            await WriteAuditAsync(new AuditEntry
            {
                Action = "approval.refused",
                InstanceId = approval.InstanceId,
                ApprovalId = approvalId,
                TenantId = approval.TenantId,
                ActorId = deciderId,
                Reason = "cross-tenant",
                Detail = $"A caller of tenant '{tenantId}' tried to decide an approval of another tenant.",
                OccurredAt = _clock.GetUtcNow()
            }, cancellationToken).ConfigureAwait(false);
            return new DecisionResult(DecisionResultKind.NotFound);
        }

        if (approval is null)
        {
            return new DecisionResult(DecisionResultKind.NotFound);
        }

        if (approval.State != ApprovalState.Pending)
        {
            return new DecisionResult(DecisionResultKind.AlreadyDecided, approval, $"Already {approval.State}.");
        }

        if (!IsAuthorized(approval, deciderId, user, _options.ApproverPermission, out string? denial))
        {
            await WriteAuditAsync(new AuditEntry
            {
                Action = "approval.refused",
                InstanceId = approval.InstanceId,
                ApprovalId = approvalId,
                TenantId = approval.TenantId,
                ActorId = deciderId,
                Reason = denial,
                OccurredAt = _clock.GetUtcNow()
            }, cancellationToken).ConfigureAwait(false);
            return new DecisionResult(DecisionResultKind.Forbidden, approval, denial);
        }

        if (input.Decision == ApprovalOutcomeKind.ApproveWithModification && !approval.AllowModification)
        {
            return new DecisionResult(DecisionResultKind.InvalidModification, approval,
                "This gate does not permit input modification.");
        }

        var decision = new ApprovalDecision
        {
            ApprovalId = approvalId,
            DeciderId = deciderId,
            Outcome = input.Decision,
            Comment = input.Comment,
            ModifiedInputJson = input.ModifiedInput?.GetRawText(),
            DecidedAt = _clock.GetUtcNow()
        };

        IReadOnlyList<ApprovalDecision> existing =
            await _approvals.GetDecisionsAsync(approvalId, cancellationToken).ConfigureAwait(false);

        if (existing.Any(d => string.Equals(d.DeciderId, deciderId, StringComparison.OrdinalIgnoreCase)))
        {
            return new DecisionResult(DecisionResultKind.AlreadyDecided, approval, "This principal already voted.");
        }

        int approvals = existing.Count(d => d.Outcome != ApprovalOutcomeKind.Reject)
            + (input.Decision == ApprovalOutcomeKind.Reject ? 0 : 1);

        ApprovalState? newState = input.Decision == ApprovalOutcomeKind.Reject
            ? ApprovalState.Rejected
            : approvals >= approval.RequiredApprovers
                ? ApprovalState.Approved
                : null;   // quorum not yet met — stay Pending

        bool recorded = await _approvals
            .TryRecordDecisionAsync(approvalId, decision, newState, cancellationToken)
            .ConfigureAwait(false);

        if (!recorded)
        {
            ApprovalRequest? current = await _approvals.GetAsync(approvalId, cancellationToken).ConfigureAwait(false);
            return new DecisionResult(DecisionResultKind.AlreadyDecided, current ?? approval, "Lost a concurrent decision.");
        }

        // Wake first: nothing after this point may leave a decided approval with a parked instance.
        if (newState is { } decided)
        {
            await WakeAsync(approval with { State = decided }, cancellationToken).ConfigureAwait(false);
        }

        await PublishSafelyAsync(NotificationFactory.ApprovalDecided(approval, decision, newState), cancellationToken).ConfigureAwait(false);

        await WriteAuditAsync(new AuditEntry
        {
            Action = $"approval.{input.Decision}".ToLowerInvariant(),
            InstanceId = approval.InstanceId,
            ApprovalId = approvalId,
            TenantId = approval.TenantId,
            ActorId = deciderId,
            Reason = input.Comment,
            OccurredAt = decision.DecidedAt
        }, cancellationToken).ConfigureAwait(false);

        if (newState is null)
        {
            return new DecisionResult(DecisionResultKind.QuorumPending, approval,
                $"{approvals} of {approval.RequiredApprovers} approvals recorded.");
        }

        return new DecisionResult(DecisionResultKind.Accepted, approval with { State = newState.Value });
    }

    public async ValueTask<ApprovalOutcome?> GetOutcomeAsync(string approvalId, CancellationToken cancellationToken)
    {
        ApprovalRequest? approval = await _approvals.GetAsync(approvalId, cancellationToken).ConfigureAwait(false);
        if (approval is null or { State: ApprovalState.Pending })
        {
            return null;
        }

        IReadOnlyList<ApprovalDecision> decisions =
            await _approvals.GetDecisionsAsync(approvalId, cancellationToken).ConfigureAwait(false);

        return OutcomeOf(approval, decisions);
    }

    /// <summary>The outcome a node receives for a settled approval.</summary>
    public static ApprovalOutcome OutcomeOf(ApprovalRequest approval, IReadOnlyList<ApprovalDecision> decisions)
    {
        ArgumentNullException.ThrowIfNull(approval);
        ArgumentNullException.ThrowIfNull(decisions);

        ApprovalDecision? deciding = approval.State switch
        {
            ApprovalState.Rejected => decisions.LastOrDefault(d => d.Outcome == ApprovalOutcomeKind.Reject),
            ApprovalState.Approved => decisions.LastOrDefault(d => d.Outcome != ApprovalOutcomeKind.Reject),
            _ => null
        };

        ApprovalDecision? modification = decisions
            .Where(d => d.Outcome == ApprovalOutcomeKind.ApproveWithModification && d.ModifiedInputJson is not null)
            .OrderByDescending(d => d.DecidedAt)
            .FirstOrDefault();

        return new ApprovalOutcome
        {
            ApprovalId = approval.ApprovalId,
            State = approval.State,
            DeciderId = deciding?.DeciderId ?? (approval.State == ApprovalState.Expired ? ExpiryPrincipal : null),
            Reason = deciding?.Comment ?? (approval.State == ApprovalState.Expired ? "The approval expired." : null),
            ModifiedInputJson = approval.State == ApprovalState.Approved ? modification?.ModifiedInputJson : null,
            ProposedInputJson = approval.ProposedInputJson
        };
    }

    public async ValueTask<int> SweepExpiredAsync(CancellationToken cancellationToken)
    {
        // Expiry spans tenants by design; a caller that already chose a scope keeps it.
        using IDisposable? scope = TenantScope.Current is null ? TenantScope.BeginSystem("approval expiry sweep") : null;
        DateTimeOffset now = _clock.GetUtcNow();
        IReadOnlyList<ApprovalRequest> expired =
            await _approvals.ClaimExpiredAsync(now, 100, cancellationToken).ConfigureAwait(false);

        foreach (ApprovalRequest approval in expired)
        {
            await ApplyExpiryAsync(approval, now, cancellationToken).ConfigureAwait(false);
        }

        return expired.Count;
    }

    private async ValueTask ApplyExpiryAsync(ApprovalRequest approval, DateTimeOffset now, CancellationToken cancellationToken)
    {
        switch (approval.OnExpiry)
        {
            case ExpiryAction.AutoApprove:
                if (await _approvals.TryRecordDecisionAsync(approval.ApprovalId, new ApprovalDecision
                    {
                        ApprovalId = approval.ApprovalId,
                        DeciderId = ExpiryPrincipal,
                        Outcome = ApprovalOutcomeKind.Approve,
                        Comment = "Auto-approved on expiry.",
                        DecidedAt = now,
                        AutoApproved = true
                    }, ApprovalState.Approved, cancellationToken).ConfigureAwait(false))
                {
                    await WakeAsync(approval with { State = ApprovalState.Approved }, cancellationToken).ConfigureAwait(false);
                }

                break;

            case ExpiryAction.Reject:
                if (await _approvals.TrySetStateAsync(approval.ApprovalId, ApprovalState.Rejected, cancellationToken).ConfigureAwait(false))
                {
                    await WakeAsync(approval with { State = ApprovalState.Rejected }, cancellationToken).ConfigureAwait(false);
                }

                break;

            case ExpiryAction.Escalate when !approval.EscalatedOnce:
                await EscalateAsync(approval, now, cancellationToken).ConfigureAwait(false);
                return;   // still pending: no approval.expired event

            case ExpiryAction.Escalate:
            case ExpiryAction.DeadStop:
            default:
                await _approvals.TrySetStateAsync(approval.ApprovalId, ApprovalState.Expired, cancellationToken)
                    .ConfigureAwait(false);

                // An approval a node raised, or a gate that hands its rejection to the node, never
                // dead-stops the instance: the node receives the expiry as its outcome.
                if (approval.RaisedByNode || approval.OnRejection == RejectionAction.ReturnToNode)
                {
                    await WakeAsync(approval with { State = ApprovalState.Expired }, cancellationToken).ConfigureAwait(false);
                    break;
                }

                await _instances.UpdateAsync(approval.InstanceId, m =>
                {
                    m.Status = InstanceStatus.DeadStopped;
                    m.TerminalReason = "ApprovalExpired";
                    m.CompletedAt = now;
                    m.ClearLease = true;
                }, cancellationToken).ConfigureAwait(false);
                break;
        }

        await PublishSafelyAsync(NotificationFactory.ApprovalExpired(approval), cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// The first expiry of an escalating approval: the escalation assignees join the approvers, the
    /// window is extended once, and the change is announced and audited. A second expiry applies the
    /// gate's final action.
    /// </summary>
    private async ValueTask EscalateAsync(ApprovalRequest approval, DateTimeOffset now, CancellationToken cancellationToken)
    {
        IReadOnlyList<string> assignees = approval.Assignees.Count == 0 && approval.EscalationAssignees.Count == 0
            ? []
            : [.. approval.Assignees.Concat(approval.EscalationAssignees).Distinct(StringComparer.OrdinalIgnoreCase)];

        TimeSpan window = approval.EscalationWindow
            ?? (approval.ExpiresAt > approval.CreatedAt ? approval.ExpiresAt - approval.CreatedAt : TimeSpan.FromHours(_options.DefaultExpiryHours));
        DateTimeOffset expiresAt = now + window;

        if (!await _approvals.TryEscalateAsync(approval.ApprovalId, assignees, expiresAt, cancellationToken).ConfigureAwait(false))
        {
            return;
        }

        await PublishSafelyAsync(NotificationFactory.Create(approval.InstanceId, 0, WorkflowEventTypes.ApprovalEscalated, new
        {
            approvalId = approval.ApprovalId,
            executorId = approval.ExecutorId,
            assignees,
            expiresAt
        }, approval.ExecutorId, approval.Superstep, approval.TenantId, now), cancellationToken).ConfigureAwait(false);

        await WriteAuditAsync(new AuditEntry
        {
            Action = "approval.escalated",
            InstanceId = approval.InstanceId,
            ApprovalId = approval.ApprovalId,
            TenantId = approval.TenantId,
            ActorId = ExpiryPrincipal,
            Detail = $"Assignees: {string.Join(", ", assignees)}; expires {expiresAt:O}.",
            OccurredAt = now
        }, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Makes a parked instance claimable once its approvals no longer hold it: at once for a rejection
    /// that will dead-stop it, otherwise when no other approval of the instance is pending. Never
    /// touches an instance that is not parked on an approval.
    /// </summary>
    private async ValueTask WakeAsync(ApprovalRequest settled, CancellationToken cancellationToken)
    {
        bool deadStops = settled.State is ApprovalState.Rejected or ApprovalState.Expired
                         && !settled.RaisedByNode
                         && settled.OnRejection == RejectionAction.DeadStop;

        if (!deadStops)
        {
            IReadOnlyList<ApprovalRequest> all =
                await _approvals.ListForInstanceAsync(settled.InstanceId, cancellationToken).ConfigureAwait(false);
            if (all.Any(a => a.State == ApprovalState.Pending && !string.Equals(a.ApprovalId, settled.ApprovalId, StringComparison.Ordinal)))
            {
                return;   // the last decision wakes it
            }
        }

        await _instances.TryTransitionAsync(
            settled.InstanceId, InstanceStatus.AwaitingApproval, InstanceStatus.Dispatchable,
            m => m.ClearLease = true, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>An event that cannot be written is logged: the decision it describes already stands.</summary>
    private async ValueTask PublishSafelyAsync(EventEnvelope envelope, CancellationToken cancellationToken)
    {
        try
        {
            await PublishAsync(envelope, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogError(ex, "Could not write {EventType} for instance {InstanceId}.", envelope.EventType, envelope.InstanceId);
        }
    }

    /// <summary>
    /// Audit is written after the state it describes, retried, and never propagated: a failing audit
    /// store must not undo or block a decision.
    /// </summary>
    private async ValueTask WriteAuditAsync(AuditEntry entry, CancellationToken cancellationToken)
    {
        if (_audit is null)
        {
            return;
        }

        for (int attempt = 1; ; attempt++)
        {
            try
            {
                await _audit.WriteAsync(entry, cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                if (attempt >= AuditAttempts)
                {
                    _logger.LogError(ex,
                        "Audit record {Action} for approval {ApprovalId} could not be written after {Attempts} attempts.",
                        entry.Action, entry.ApprovalId, attempt);
                    return;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(50 * attempt), cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private static bool IsAuthorized(
        ApprovalRequest approval, string deciderId, ClaimsPrincipal? user, string? approverPermission, out string? denial)
    {
        denial = null;

        if (approval.Assignees.Count > 0)
        {
            bool matches = approval.Assignees.Any(a =>
                string.Equals(a, deciderId, StringComparison.OrdinalIgnoreCase) ||
                (a.StartsWith("group:", StringComparison.OrdinalIgnoreCase) &&
                 user?.IsInRole(a["group:".Length..]) == true));

            if (!matches)
            {
                denial = "Principal is not an assignee for this approval.";
                return false;
            }
        }
        else if (user?.Identity?.IsAuthenticated == true && approverPermission is { Length: > 0 } permission
                 && !HoldsPermission(user, permission))
        {
            // An approval that names nobody is decided by those the host trusts to decide for the
            // tenant, not by whoever reaches the route. A trusted in-process caller passes no user.
            denial = $"This approval names no assignee; deciding it needs the '{permission}' permission.";
            return false;
        }

        if (approval.RequireSegregationOfDuties &&
            approval.InitiatorId is { Length: > 0 } initiator &&
            string.Equals(initiator, deciderId, StringComparison.OrdinalIgnoreCase))
        {
            denial = "Segregation of duties: the initiator cannot approve their own instance.";
            return false;
        }

        return true;
    }

    /// <summary>A role, a <c>permission</c> claim, or one word of a <c>scope</c> claim.</summary>
    internal static bool HoldsPermission(ClaimsPrincipal user, string permission)
        => user.IsInRole(permission)
           || user.FindAll("permission").Any(c => string.Equals(c.Value, permission, StringComparison.OrdinalIgnoreCase))
           || user.FindAll("scope").Any(c => c.Value.Split(' ', StringSplitOptions.RemoveEmptyEntries)
               .Contains(permission, StringComparer.OrdinalIgnoreCase));
}

internal static class AuditExtensions
{
    public static ValueTask SafeWriteAsync(this IAuditStore? store, AuditEntry entry, CancellationToken cancellationToken)
        => store is null ? ValueTask.CompletedTask : store.WriteAsync(entry, cancellationToken);
}
