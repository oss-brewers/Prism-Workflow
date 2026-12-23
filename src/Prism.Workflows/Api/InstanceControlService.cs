using System.Security.Claims;
using System.Text.Json;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;

namespace Prism.Workflows.Api;

public enum ControlResultKind
{
    Accepted,
    NotFound,
    AlreadyTerminal,
    NotResumable,
    InvalidState,
    UnknownWorkflow,

    /// <summary>The request was already answered, and the answer given stands.</summary>
    AlreadyAnswered
}

public sealed record ControlResult(ControlResultKind Kind, WorkflowInstance? Instance = null, string? Detail = null)
{
    public bool IsSuccess => Kind == ControlResultKind.Accepted;

    public static ControlResult Accepted(WorkflowInstance instance) => new(ControlResultKind.Accepted, instance);
}

public enum RerunMode
{
    Restart,
    Resume
}

/// <summary>Operator and in-process control of instances.</summary>
/// <remarks>
/// Every action takes the caller's tenant. An instance of another tenant is refused with
/// <see cref="ControlResultKind.NotFound"/>, the answer an instance that does not exist gets, so that a
/// caller cannot learn that it exists. A null tenant is the system scope, which may act on any
/// instance. The overloads without a tenant are kept for one major version: they use the tenant of the
/// ambient <see cref="TenantScope"/>, and check none outside one.
/// </remarks>
public interface IInstanceControl
{
    Task<ControlResult> CancelAsync(string instanceId, string? reason, ClaimsPrincipal? user, string? tenantId, CancellationToken cancellationToken);

    Task<ControlResult> RestartAsync(string instanceId, JsonElement? context, string? reason, ClaimsPrincipal? user, string? tenantId, CancellationToken cancellationToken);

    Task<ControlResult> ResumeAsync(string instanceId, string? fromCheckpointId, string? reason, ClaimsPrincipal? user, string? tenantId, CancellationToken cancellationToken);

    Task<ControlResult> RetryNowAsync(string instanceId, string? reason, ClaimsPrincipal? user, string? tenantId, CancellationToken cancellationToken);

    Task<ControlResult> SuspendAsync(string instanceId, string? reason, ClaimsPrincipal? user, string? tenantId, CancellationToken cancellationToken);

    Task<ControlResult> ResumeSuspendedAsync(string instanceId, string? reason, ClaimsPrincipal? user, string? tenantId, CancellationToken cancellationToken);

    Task<ControlResult> RespondAsync(
        string instanceId, string requestId, JsonElement response, ClaimsPrincipal? user, string? tenantId, CancellationToken cancellationToken);

    [Obsolete(ObsoleteMessages.TenantlessControl)]
    Task<ControlResult> CancelAsync(string instanceId, string? reason, ClaimsPrincipal? user, CancellationToken cancellationToken)
        => CancelAsync(instanceId, reason, user, TenantScope.CurrentTenant, cancellationToken);

    [Obsolete(ObsoleteMessages.TenantlessControl)]
    Task<ControlResult> RestartAsync(string instanceId, JsonElement? context, string? reason, ClaimsPrincipal? user, CancellationToken cancellationToken)
        => RestartAsync(instanceId, context, reason, user, TenantScope.CurrentTenant, cancellationToken);

    [Obsolete(ObsoleteMessages.TenantlessControl)]
    Task<ControlResult> ResumeAsync(string instanceId, string? fromCheckpointId, string? reason, ClaimsPrincipal? user, CancellationToken cancellationToken)
        => ResumeAsync(instanceId, fromCheckpointId, reason, user, TenantScope.CurrentTenant, cancellationToken);

    [Obsolete(ObsoleteMessages.TenantlessControl)]
    Task<ControlResult> RetryNowAsync(string instanceId, string? reason, ClaimsPrincipal? user, CancellationToken cancellationToken)
        => RetryNowAsync(instanceId, reason, user, TenantScope.CurrentTenant, cancellationToken);

    [Obsolete(ObsoleteMessages.TenantlessControl)]
    Task<ControlResult> SuspendAsync(string instanceId, string? reason, ClaimsPrincipal? user, CancellationToken cancellationToken)
        => SuspendAsync(instanceId, reason, user, TenantScope.CurrentTenant, cancellationToken);

    [Obsolete(ObsoleteMessages.TenantlessControl)]
    Task<ControlResult> ResumeSuspendedAsync(string instanceId, string? reason, ClaimsPrincipal? user, CancellationToken cancellationToken)
        => ResumeSuspendedAsync(instanceId, reason, user, TenantScope.CurrentTenant, cancellationToken);

    [Obsolete(ObsoleteMessages.TenantlessControl)]
    Task<ControlResult> RespondAsync(
        string instanceId, string requestId, JsonElement response, ClaimsPrincipal? user, CancellationToken cancellationToken)
        => RespondAsync(instanceId, requestId, response, user, TenantScope.CurrentTenant, cancellationToken);
}

internal static class ObsoleteMessages
{
    public const string TenantlessControl =
        "Pass the caller's tenant. This overload checks a tenant only inside a TenantScope, and is removed in the next major version.";
}

public sealed class InstanceControlService : IInstanceControl
{
    private readonly IInstanceStore _instances;
    private readonly IApprovalStore _approvals;
    private readonly INotificationSink _events;
    private readonly NotificationSequencer _sequencer;
    private readonly IAuditStore _audit;
    private readonly IWorkflowRegistry _registry;
    private readonly ICheckpointDescriber? _checkpoints;
    private readonly IControlChannel? _control;
    private readonly IExternalRequestStore? _requests;
    private readonly IEventStore? _eventStore;
    private readonly TimeProvider _clock;

    public InstanceControlService(
        IInstanceStore instances,
        IApprovalStore approvals,
        INotificationSink events,
        NotificationSequencer sequencer,
        IAuditStore audit,
        IWorkflowRegistry registry,
        ICheckpointDescriber? checkpoints = null,
        TimeProvider? clock = null,
        IControlChannel? control = null,
        IExternalRequestStore? requests = null,
        IEventStore? eventStore = null)
    {
        _instances = instances;
        _approvals = approvals;
        _events = events;
        _sequencer = sequencer;
        _audit = audit;
        _registry = registry;
        _checkpoints = checkpoints;
        _control = control;
        _requests = requests;
        _eventStore = eventStore;
        _clock = clock ?? TimeProvider.System;
    }

    /// <summary>
    /// Tells whichever replica is running the instance to stop. Best-effort by design: the row has
    /// already been written and is the authority, so a signal that fails to send costs the time until
    /// the owning replica notices for itself — never correctness.
    /// </summary>
    // ---- the overloads without a tenant, kept for one major version ------------------------------

    [Obsolete(ObsoleteMessages.TenantlessControl)]
    public Task<ControlResult> CancelAsync(string instanceId, string? reason, ClaimsPrincipal? user, CancellationToken cancellationToken)
        => CancelAsync(instanceId, reason, user, TenantScope.CurrentTenant, cancellationToken);

    [Obsolete(ObsoleteMessages.TenantlessControl)]
    public Task<ControlResult> RestartAsync(string instanceId, JsonElement? context, string? reason, ClaimsPrincipal? user, CancellationToken cancellationToken)
        => RestartAsync(instanceId, context, reason, user, TenantScope.CurrentTenant, cancellationToken);

    [Obsolete(ObsoleteMessages.TenantlessControl)]
    public Task<ControlResult> ResumeAsync(string instanceId, string? fromCheckpointId, string? reason, ClaimsPrincipal? user, CancellationToken cancellationToken)
        => ResumeAsync(instanceId, fromCheckpointId, reason, user, TenantScope.CurrentTenant, cancellationToken);

    [Obsolete(ObsoleteMessages.TenantlessControl)]
    public Task<ControlResult> RetryNowAsync(string instanceId, string? reason, ClaimsPrincipal? user, CancellationToken cancellationToken)
        => RetryNowAsync(instanceId, reason, user, TenantScope.CurrentTenant, cancellationToken);

    [Obsolete(ObsoleteMessages.TenantlessControl)]
    public Task<ControlResult> SuspendAsync(string instanceId, string? reason, ClaimsPrincipal? user, CancellationToken cancellationToken)
        => SuspendAsync(instanceId, reason, user, TenantScope.CurrentTenant, cancellationToken);

    [Obsolete(ObsoleteMessages.TenantlessControl)]
    public Task<ControlResult> ResumeSuspendedAsync(string instanceId, string? reason, ClaimsPrincipal? user, CancellationToken cancellationToken)
        => ResumeSuspendedAsync(instanceId, reason, user, TenantScope.CurrentTenant, cancellationToken);

    [Obsolete(ObsoleteMessages.TenantlessControl)]
    public Task<ControlResult> RespondAsync(
        string instanceId, string requestId, JsonElement response, ClaimsPrincipal? user, CancellationToken cancellationToken)
        => RespondAsync(instanceId, requestId, response, user, TenantScope.CurrentTenant, cancellationToken);

    private async Task SignalAsync(string instanceId, string action, string? reason, CancellationToken cancellationToken)
    {
        if (_control is null)
        {
            return;
        }

        try
        {
            await _control
                .PublishAsync(new ControlSignal(instanceId, action, reason, _clock.GetUtcNow()), cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // Swallowed on purpose: failing the operator's control action because the notification
            // did not send would be reporting a failure for something that already succeeded.
        }
    }

    public async Task<ControlResult> CancelAsync(
        string instanceId, string? reason, ClaimsPrincipal? user, string? tenantId, CancellationToken cancellationToken)
    {
        using IDisposable callerScope = TenantScope.BeginIfTenant(tenantId);
        WorkflowInstance? instance = await GetForCallerAsync(instanceId, tenantId, cancellationToken).ConfigureAwait(false);
        if (instance is null)
        {
            return new ControlResult(ControlResultKind.NotFound);
        }

        using IDisposable instanceScope = TenantScope.BeginIfTenant(instance.TenantId);

        if (instance.Status.IsTerminal())
        {
            return new ControlResult(ControlResultKind.AlreadyTerminal, instance,
                $"Instance is already {instance.Status}.");
        }

        DateTimeOffset now = _clock.GetUtcNow();

        // The row is the authority and is written first, so the outcome is decided even if
        // everything below fails. A replica that never hears the signal still finds this.
        await _instances.UpdateAsync(instanceId, m =>
        {
            m.Status = InstanceStatus.Cancelled;
            m.CancellationRequested = true;
            m.CompletedAt = now;
            m.TerminalReason = reason ?? "Cancelled by operator.";
            m.ClearLease = true;
        }, cancellationToken).ConfigureAwait(false);

        // Then tell the owning replica, which may not be this one. Without this the run continues
        // to completion — committing side effects — while the row reads Cancelled.
        await SignalAsync(instanceId, ControlActions.Cancel, reason, cancellationToken).ConfigureAwait(false);

        // Orphaned approvals would otherwise sit in queues forever, and an answer to a cancelled
        // instance's request would be accepted for nothing.
        await _approvals.CancelForInstanceAsync(instanceId, cancellationToken).ConfigureAwait(false);
        if (_requests is not null)
        {
            await _requests.CancelForInstanceAsync(instanceId, cancellationToken).ConfigureAwait(false);
        }

        await EmitAsync(instance, WorkflowEventTypes.InstanceCancelled, new
        {
            reason,
            actor = ActorOf(user),
            note = "Side effects already committed by executors are not rolled back."
        }, cancellationToken).ConfigureAwait(false);

        await AuditAsync("instance.cancel", instanceId, user, reason, cancellationToken).ConfigureAwait(false);

        WorkflowInstance? updated = await _instances.GetAsync(instanceId, cancellationToken).ConfigureAwait(false);
        return ControlResult.Accepted(updated!);
    }

    public async Task<ControlResult> RestartAsync(
        string instanceId, JsonElement? context, string? reason, ClaimsPrincipal? user, string? tenantId, CancellationToken cancellationToken)
    {
        using IDisposable callerScope = TenantScope.BeginIfTenant(tenantId);
        WorkflowInstance? source = await GetForCallerAsync(instanceId, tenantId, cancellationToken).ConfigureAwait(false);
        if (source is null)
        {
            return new ControlResult(ControlResultKind.NotFound);
        }

        using IDisposable instanceScope = TenantScope.BeginIfTenant(source.TenantId);

        WorkflowDescriptor? descriptor = await _registry
            .ResolveAsync(source.WorkflowName, null, source.TenantId, cancellationToken).ConfigureAwait(false);
        if (descriptor is null)
        {
            return new ControlResult(ControlResultKind.UnknownWorkflow, source,
                $"Workflow '{source.WorkflowName}' is no longer registered.");
        }

        // A new instance at the current version; the source stays terminal and untouched.
        WorkflowInstance created = await _instances.CreateAsync(new CreateInstanceRequest
        {
            InstanceId = IdGenerator.NewId(),
            TenantId = source.TenantId,
            WorkflowName = source.WorkflowName,
            WorkflowVersion = descriptor.Version,
            ContextJson = context?.GetRawText() ?? source.ContextJson,
            CorrelationId = source.CorrelationId,
            RerunOfInstanceId = source.InstanceId,
            MaxAttempts = source.MaxAttempts,
            InitiatorId = ActorOrNull(user) ?? source.InitiatorId,
            MaxLifetime = source.MaxLifetime
        }, cancellationToken).ConfigureAwait(false);

        await EmitAsync(source, WorkflowEventTypes.InstanceRerunRequested, new
        {
            mode = "restart",
            newInstanceId = created.InstanceId,
            reason,
            actor = ActorOf(user)
        }, cancellationToken).ConfigureAwait(false);

        await AuditAsync("instance.rerun.restart", instanceId, user, reason, cancellationToken).ConfigureAwait(false);
        return ControlResult.Accepted(created);
    }

    public async Task<ControlResult> ResumeAsync(
        string instanceId, string? fromCheckpointId, string? reason, ClaimsPrincipal? user, string? tenantId, CancellationToken cancellationToken)
    {
        using IDisposable callerScope = TenantScope.BeginIfTenant(tenantId);
        WorkflowInstance? instance = await GetForCallerAsync(instanceId, tenantId, cancellationToken).ConfigureAwait(false);
        if (instance is null)
        {
            return new ControlResult(ControlResultKind.NotFound);
        }

        using IDisposable instanceScope = TenantScope.BeginIfTenant(instance.TenantId);

        string? checkpointId = fromCheckpointId ?? instance.LatestCheckpointId;
        if (checkpointId is null)
        {
            return new ControlResult(ControlResultKind.NotResumable, instance,
                "No checkpoint is available for this instance; use mode 'restart' instead.");
        }

        // Retention may have pruned the chain out from under a still-queryable instance.
        if (_checkpoints is not null && !_checkpoints.Exists(instanceId, checkpointId))
        {
            return new ControlResult(ControlResultKind.NotResumable, instance,
                "The checkpoint chain has been pruned by retention; use mode 'restart' instead.");
        }

        if (await _registry
                .ResolveAsync(instance.WorkflowName, instance.WorkflowVersion, instance.TenantId, cancellationToken)
                .ConfigureAwait(false) is null)
        {
            return new ControlResult(ControlResultKind.UnknownWorkflow, instance,
                $"Version '{instance.WorkflowVersion}' of '{instance.WorkflowName}' is no longer registered.");
        }

        await _instances.UpdateAsync(instanceId, m =>
        {
            m.Status = InstanceStatus.Dispatchable;
            m.LatestCheckpointId = checkpointId;
            m.AttemptCount = instance.AttemptCount + 1;
            m.ClearCompletedAt = true;
            m.ClearLease = true;
            m.ClearNextRetryAt = true;

            // The only path permitted to revive a DeadStopped or Failed instance (FR-10.7).
            m.AllowTerminalTransition = true;
        }, cancellationToken).ConfigureAwait(false);

        await EmitAsync(instance, WorkflowEventTypes.InstanceRerunRequested, new
        {
            mode = "resume",
            fromCheckpointId = checkpointId,
            reason,
            actor = ActorOf(user)
        }, cancellationToken).ConfigureAwait(false);

        await AuditAsync("instance.rerun.resume", instanceId, user, reason, cancellationToken).ConfigureAwait(false);

        WorkflowInstance? updated = await _instances.GetAsync(instanceId, cancellationToken).ConfigureAwait(false);
        return ControlResult.Accepted(updated!);
    }

    public async Task<ControlResult> RetryNowAsync(
        string instanceId, string? reason, ClaimsPrincipal? user, string? tenantId, CancellationToken cancellationToken)
    {
        using IDisposable callerScope = TenantScope.BeginIfTenant(tenantId);
        WorkflowInstance? instance = await GetForCallerAsync(instanceId, tenantId, cancellationToken).ConfigureAwait(false);
        if (instance is null)
        {
            return new ControlResult(ControlResultKind.NotFound);
        }

        using IDisposable instanceScope = TenantScope.BeginIfTenant(instance.TenantId);

        if (instance.Status != InstanceStatus.RetryScheduled)
        {
            return new ControlResult(ControlResultKind.InvalidState, instance,
                $"Only RetryScheduled instances can be forced; this one is {instance.Status}.");
        }

        await _instances.UpdateAsync(instanceId, m =>
        {
            m.Status = InstanceStatus.Dispatchable;
            m.ClearNextRetryAt = true;
            m.ClearLease = true;
        }, cancellationToken).ConfigureAwait(false);

        await EmitAsync(instance, WorkflowEventTypes.InstanceRetryForced,
            new { reason, actor = ActorOf(user) }, cancellationToken).ConfigureAwait(false);

        await AuditAsync("instance.retry", instanceId, user, reason, cancellationToken).ConfigureAwait(false);

        WorkflowInstance? updated = await _instances.GetAsync(instanceId, cancellationToken).ConfigureAwait(false);
        return ControlResult.Accepted(updated!);
    }

    public async Task<ControlResult> SuspendAsync(
        string instanceId, string? reason, ClaimsPrincipal? user, string? tenantId, CancellationToken cancellationToken)
    {
        using IDisposable callerScope = TenantScope.BeginIfTenant(tenantId);
        WorkflowInstance? instance = await GetForCallerAsync(instanceId, tenantId, cancellationToken).ConfigureAwait(false);
        if (instance is null)
        {
            return new ControlResult(ControlResultKind.NotFound);
        }

        using IDisposable instanceScope = TenantScope.BeginIfTenant(instance.TenantId);

        if (instance.Status.IsTerminal())
        {
            return new ControlResult(ControlResultKind.AlreadyTerminal, instance, $"Instance is {instance.Status}.");
        }

        await _instances.UpdateAsync(instanceId, m =>
        {
            m.Status = InstanceStatus.Suspended;
            m.ClearLease = true;
        }, cancellationToken).ConfigureAwait(false);

        // Same reasoning as cancel: a suspended instance still running on another replica would keep
        // taking steps after an operator asked it to stop.
        await SignalAsync(instanceId, ControlActions.Suspend, reason, cancellationToken).ConfigureAwait(false);

        await EmitAsync(instance, WorkflowEventTypes.InstanceSuspended,
            new { reason, actor = ActorOf(user) }, cancellationToken).ConfigureAwait(false);

        await AuditAsync("instance.suspend", instanceId, user, reason, cancellationToken).ConfigureAwait(false);

        WorkflowInstance? updated = await _instances.GetAsync(instanceId, cancellationToken).ConfigureAwait(false);
        return ControlResult.Accepted(updated!);
    }

    public async Task<ControlResult> ResumeSuspendedAsync(
        string instanceId, string? reason, ClaimsPrincipal? user, string? tenantId, CancellationToken cancellationToken)
    {
        using IDisposable callerScope = TenantScope.BeginIfTenant(tenantId);
        WorkflowInstance? instance = await GetForCallerAsync(instanceId, tenantId, cancellationToken).ConfigureAwait(false);
        if (instance is null)
        {
            return new ControlResult(ControlResultKind.NotFound);
        }

        using IDisposable instanceScope = TenantScope.BeginIfTenant(instance.TenantId);

        if (instance.Status != InstanceStatus.Suspended)
        {
            return new ControlResult(ControlResultKind.InvalidState, instance,
                $"Only Suspended instances can be resumed; this one is {instance.Status}.");
        }

        await _instances.UpdateAsync(instanceId, m =>
        {
            m.Status = InstanceStatus.Dispatchable;
            m.ClearLease = true;
        }, cancellationToken).ConfigureAwait(false);

        await EmitAsync(instance, WorkflowEventTypes.InstanceResumed,
            new { reason, actor = ActorOf(user) }, cancellationToken).ConfigureAwait(false);

        await AuditAsync("instance.resume", instanceId, user, reason, cancellationToken).ConfigureAwait(false);

        WorkflowInstance? updated = await _instances.GetAsync(instanceId, cancellationToken).ConfigureAwait(false);
        return ControlResult.Accepted(updated!);
    }

    public async Task<ControlResult> RespondAsync(
        string instanceId, string requestId, JsonElement response, ClaimsPrincipal? user, string? tenantId, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(requestId);

        using IDisposable callerScope = TenantScope.BeginIfTenant(tenantId);
        WorkflowInstance? instance = await GetForCallerAsync(instanceId, tenantId, cancellationToken).ConfigureAwait(false);
        if (instance is null)
        {
            return new ControlResult(ControlResultKind.NotFound);
        }

        using IDisposable instanceScope = TenantScope.BeginIfTenant(instance.TenantId);

        if (instance.Status.IsTerminal())
        {
            return new ControlResult(ControlResultKind.AlreadyTerminal, instance, $"Instance is already {instance.Status}.");
        }

        if (_requests is null)
        {
            return new ControlResult(ControlResultKind.InvalidState, instance,
                "No request store is registered, so requests cannot be answered.");
        }

        ExternalRequestRecord? request = await _requests.GetAsync(instanceId, requestId, cancellationToken).ConfigureAwait(false);
        if (request is null)
        {
            return new ControlResult(ControlResultKind.NotFound, instance, $"Instance has no request '{requestId}'.");
        }

        string actor = ActorOf(user);
        bool accepted = request.State == ExternalRequestState.Pending && await _requests
            .TryAnswerAsync(instanceId, requestId, response.GetRawText(), actor, _clock.GetUtcNow(), cancellationToken)
            .ConfigureAwait(false);

        if (!accepted)
        {
            ExternalRequestRecord? current = await _requests.GetAsync(instanceId, requestId, cancellationToken).ConfigureAwait(false);
            return current?.State == ExternalRequestState.Cancelled
                ? new ControlResult(ControlResultKind.InvalidState, instance, "The request was dropped with its instance.")
                : new ControlResult(ControlResultKind.AlreadyAnswered, instance, "The request was already answered.");
        }

        await EmitAsync(instance, WorkflowEventTypes.RequestAnswered, new
        {
            requestId,
            portId = request.PortId,
            actor
        }, cancellationToken).ConfigureAwait(false);

        await AuditAsync("instance.request.respond", instanceId, user, requestId, cancellationToken).ConfigureAwait(false);

        // Wake it. If the run that asked has not parked yet, this finds it Running and does nothing;
        // that run looks for answers once it has parked, and wakes itself.
        bool woken = await _instances.TryTransitionAsync(
            instanceId, InstanceStatus.AwaitingInput, InstanceStatus.Dispatchable, m => m.ClearLease = true, cancellationToken)
            .ConfigureAwait(false);

        // An instance that parked on an approval while this request was pending waits for it too: once
        // nothing holds it, the answer wakes it as well.
        if (!woken && (await _approvals.ListForInstanceAsync(instanceId, cancellationToken).ConfigureAwait(false))
                .All(a => a.State != ApprovalState.Pending))
        {
            await _instances.TryTransitionAsync(
                instanceId, InstanceStatus.AwaitingApproval, InstanceStatus.Dispatchable, m => m.ClearLease = true, cancellationToken)
                .ConfigureAwait(false);
        }

        WorkflowInstance? updated = await _instances.GetAsync(instanceId, cancellationToken).ConfigureAwait(false);
        return ControlResult.Accepted(updated!);
    }

    /// <summary>
    /// Writes an event on the instance's own stream. The instance may be running on another replica,
    /// so the sequence is taken after the stored ones, not from this replica's counter alone.
    /// </summary>
    private async ValueTask EmitAsync(WorkflowInstance instance, string eventType, object payload, CancellationToken cancellationToken)
        => await _events.PublishAsync(
            NotificationFactory.Create(
                instance.InstanceId,
                await _sequencer.NextAfterStoredAsync(instance.InstanceId, _eventStore, cancellationToken).ConfigureAwait(false),
                eventType, payload, tenantId: instance.TenantId, at: _clock.GetUtcNow()),
            cancellationToken).ConfigureAwait(false);

    /// <summary>
    /// The instance, when the caller may act on it: of the caller's tenant, or any in the system scope.
    /// Another tenant's instance reads as absent.
    /// </summary>
    private async ValueTask<WorkflowInstance?> GetForCallerAsync(string instanceId, string? tenantId, CancellationToken cancellationToken)
    {
        WorkflowInstance? instance = await _instances.GetAsync(instanceId, cancellationToken).ConfigureAwait(false);
        return instance is not null && tenantId is not null && !string.Equals(instance.TenantId, tenantId, StringComparison.Ordinal)
            ? null
            : instance;
    }

    private ValueTask AuditAsync(string action, string instanceId, ClaimsPrincipal? user, string? reason, CancellationToken cancellationToken)
        => _audit.WriteAsync(new AuditEntry
        {
            Action = action,
            InstanceId = instanceId,
            TenantId = TenantScope.CurrentTenant,
            ActorId = ActorOf(user),
            Reason = reason,
            OccurredAt = _clock.GetUtcNow()
        }, cancellationToken);

    private static string? ActorOrNull(ClaimsPrincipal? user)
        => user?.FindFirst(ClaimTypes.NameIdentifier)?.Value ?? user?.FindFirst("sub")?.Value;

    private static string ActorOf(ClaimsPrincipal? user)
        => user?.FindFirst(ClaimTypes.NameIdentifier)?.Value
           ?? user?.FindFirst("sub")?.Value
           ?? user?.Identity?.Name
           ?? "anonymous";
}

/// <summary>Lets the control service check checkpoint existence without depending on the store type.</summary>
public interface ICheckpointDescriber
{
    bool Exists(string sessionId, string checkpointId);

    IReadOnlyList<(string CheckpointId, int SizeBytes, DateTimeOffset CommittedAt)> Describe(string sessionId);
}
