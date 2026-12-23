using Prism.Workflows.Abstractions;

namespace Prism.Workflows.Core;

/// <summary>Control-plane store for instance records.</summary>
public interface IInstanceStore
{
    ValueTask<WorkflowInstance> CreateAsync(CreateInstanceRequest request, CancellationToken cancellationToken);

    ValueTask<WorkflowInstance?> GetAsync(string instanceId, CancellationToken cancellationToken);

    ValueTask<WorkflowInstance?> FindByIdempotencyKeyAsync(string tenantId, string idempotencyKey, CancellationToken cancellationToken);

    ValueTask<Page<WorkflowInstance>> QueryAsync(InstanceQuery query, CancellationToken cancellationToken);

    /// <summary>
    /// Optimistic transition. Returns false when the instance is not in <paramref name="from"/>,
    /// is already terminal, or lost a concurrent write.
    /// </summary>
    ValueTask<bool> TryTransitionAsync(
        string instanceId,
        InstanceStatus from,
        InstanceStatus to,
        Action<InstanceMutation>? mutate,
        CancellationToken cancellationToken);

    /// <summary>Unconditional update used by the owning replica for bookkeeping (checkpoint pointer, lease).</summary>
    ValueTask<bool> UpdateAsync(string instanceId, Action<InstanceMutation> mutate, CancellationToken cancellationToken);

    /// <summary>Atomically claims up to <paramref name="max"/> claimable instances for this replica.</summary>
    ValueTask<IReadOnlyList<WorkflowInstance>> ClaimAsync(
        string replicaId, int max, TimeSpan leaseDuration, DateTimeOffset now, CancellationToken cancellationToken);

    ValueTask<bool> RenewLeaseAsync(string instanceId, string replicaId, TimeSpan leaseDuration, CancellationToken cancellationToken);

    ValueTask ReleaseLeaseAsync(string instanceId, string replicaId, CancellationToken cancellationToken);

    /// <summary>
    /// Claims as <see cref="ClaimAsync(string, int, TimeSpan, DateTimeOffset, CancellationToken)"/> does,
    /// leaving out the instances of a tenant that already has <see cref="InstanceClaimOptions.MaxConcurrentPerTenant"/>
    /// instances running. The count is read from the store, so the limit holds across replicas.
    /// </summary>
    /// <remarks>A default member: a store written before the limit claims without it when none is set, and refuses one.</remarks>
    ValueTask<IReadOnlyList<WorkflowInstance>> ClaimAsync(
        string replicaId, int max, TimeSpan leaseDuration, DateTimeOffset now, InstanceClaimOptions options,
        CancellationToken cancellationToken)
        => options.MaxConcurrentPerTenant is null
            ? ClaimAsync(replicaId, max, leaseDuration, now, cancellationToken)
            : throw new NotSupportedException(
                $"{GetType().FullName} cannot apply MaxConcurrentInstancesPerTenant. Implement the ClaimAsync overload that takes InstanceClaimOptions.");

    /// <summary>Deletes one instance's row. Returns the number of rows removed: one, or none when it was already gone.</summary>
    ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
        => throw Erasure.NotSupported(this);

    /// <summary>Deletes every instance of one tenant. Returns the number of rows removed.</summary>
    ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => throw Erasure.NotSupported(this);
}

/// <summary>Options of a claim.</summary>
public sealed record InstanceClaimOptions
{
    /// <summary>
    /// At most this many instances of one tenant in <see cref="InstanceStatus.Running"/> with a live
    /// lease, counted across replicas. Null for no limit.
    /// </summary>
    public int? MaxConcurrentPerTenant { get; init; }
}

/// <summary>Mutable projection handed to store callers; the store applies it under concurrency control.</summary>
public sealed class InstanceMutation
{
    public InstanceStatus? Status { get; set; }
    public string? ResultJson { get; set; }
    public string? TerminalReason { get; set; }
    public int? AttemptCount { get; set; }
    public DateTimeOffset? NextRetryAt { get; set; }
    public bool ClearNextRetryAt { get; set; }
    public string? LatestCheckpointId { get; set; }
    public string? LeaseOwner { get; set; }
    public bool ClearLease { get; set; }
    public DateTimeOffset? LeaseExpiresAt { get; set; }
    public DateTimeOffset? StartedAt { get; set; }
    public DateTimeOffset? CompletedAt { get; set; }
    public bool ClearCompletedAt { get; set; }
    public bool? CancellationRequested { get; set; }

    /// <summary>
    /// Permits a transition out of a terminal state. Terminal states are otherwise final so a late
    /// writer (a stale runner finishing after termination) cannot resurrect or reclassify an
    /// instance. Set only by the deliberate, audited operator revive path.
    /// </summary>
    public bool AllowTerminalTransition { get; set; }
}

/// <summary>The durable event log.</summary>
/// <remarks>
/// <para>
/// <b>The store assigns sequences.</b> Each event of a batch takes the next number of its instance, in
/// the order given, in one atomic step, so two writers — a runner and a control action on another
/// replica — can never take the same number, and the log of an instance stays gapless. The
/// <see cref="EventEnvelope.Sequence"/> a caller supplies is ignored by the shipped stores.
/// </para>
/// <para>
/// <see cref="AppendAndAssignAsync"/> returns the events as stored, with their numbers, which is what a
/// writer publishes to live subscribers. A store written before this rule kept the caller's numbers;
/// the default member keeps that behaviour and returns the events as given.
/// </para>
/// </remarks>
public interface IEventStore
{
    /// <summary>Appends a batch; see the remarks on the type for who assigns sequences.</summary>
    ValueTask AppendBatchAsync(IReadOnlyList<EventEnvelope> events, CancellationToken cancellationToken);

    ValueTask<Page<EventEnvelope>> QueryAsync(EventQuery query, CancellationToken cancellationToken);

    IAsyncEnumerable<EventEnvelope> ReadAsync(string instanceId, long fromExclusive, CancellationToken cancellationToken);

    ValueTask<long> MaxSequenceAsync(string instanceId, CancellationToken cancellationToken);

    /// <summary>
    /// Appends a batch, assigning each event the next sequence of its instance in one atomic step, and
    /// returns the events as stored.
    /// </summary>
    async ValueTask<IReadOnlyList<EventEnvelope>> AppendAndAssignAsync(
        IReadOnlyList<EventEnvelope> events, CancellationToken cancellationToken)
    {
        await AppendBatchAsync(events, cancellationToken).ConfigureAwait(false);
        return events;
    }

    /// <summary>Deletes one instance's events. Returns the number of rows removed.</summary>
    ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
        => throw Erasure.NotSupported(this);

    /// <summary>Deletes every event of one tenant. Returns the number of rows removed.</summary>
    ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => throw Erasure.NotSupported(this);
}

public sealed record EventQuery(
    string InstanceId,
    long FromExclusive = 0,
    long? ToInclusive = null,
    int Limit = 100,
    IReadOnlyList<string>? Types = null);

public interface ILogStore
{
    ValueTask AppendAsync(InstanceLogEntry entry, CancellationToken cancellationToken);

    ValueTask<IReadOnlyList<InstanceLogEntry>> QueryAsync(
        string instanceId, string? level, string? executorId, int limit, CancellationToken cancellationToken);

    /// <summary>Deletes one instance's log. Returns the number of rows removed.</summary>
    ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
        => throw Erasure.NotSupported(this);

    /// <summary>Deletes every log entry of one tenant. Returns the number of rows removed.</summary>
    ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => throw Erasure.NotSupported(this);
}

/// <summary>Approvals and their votes.</summary>
/// <remarks>
/// <para>
/// <b>A raise is idempotent by key.</b> <see cref="CreateAsync"/> with an
/// <see cref="ApprovalRequest.IdempotencyKey"/> that the instance already used returns the approval
/// stored under it, unchanged, and creates nothing; of two concurrent creates with one key, one wins
/// and both return it.
/// </para>
/// <para>
/// <b>Expired approvals are claimed.</b> <see cref="ClaimExpiredAsync"/> marks what it returns for a
/// short claim window, so that two sweepers on two replicas never both process one approval. A sweeper
/// that dies leaves its claims to lapse, and the approvals are claimed again.
/// </para>
/// </remarks>
public interface IApprovalStore
{
    ValueTask<ApprovalRequest> CreateAsync(ApprovalRequest request, CancellationToken cancellationToken);

    ValueTask<ApprovalRequest?> GetAsync(string approvalId, CancellationToken cancellationToken);

    ValueTask<IReadOnlyList<ApprovalRequest>> ListForInstanceAsync(string instanceId, CancellationToken cancellationToken);

    ValueTask<IReadOnlyList<ApprovalRequest>> QueryPendingAsync(
        string? tenantId, IReadOnlyList<string>? assignees, int limit, CancellationToken cancellationToken);

    ValueTask<IReadOnlyList<ApprovalRequest>> ClaimExpiredAsync(DateTimeOffset now, int max, CancellationToken cancellationToken);

    /// <summary>Records a vote. Returns false if the approval already left the Pending state.</summary>
    ValueTask<bool> TryRecordDecisionAsync(
        string approvalId, ApprovalDecision decision, ApprovalState? newState, CancellationToken cancellationToken);

    ValueTask<IReadOnlyList<ApprovalDecision>> GetDecisionsAsync(string approvalId, CancellationToken cancellationToken);

    ValueTask<bool> TrySetStateAsync(string approvalId, ApprovalState state, CancellationToken cancellationToken);

    ValueTask CancelForInstanceAsync(string instanceId, CancellationToken cancellationToken);

    /// <summary>
    /// Escalates a pending approval that has not escalated before: its assignees become
    /// <paramref name="assignees"/>, it expires at <paramref name="expiresAt"/>, and it is marked as
    /// escalated so that it never escalates again. Returns false, changing nothing, otherwise.
    /// </summary>
    /// <remarks>
    /// A default member for a store written before escalation reassigned: it only marks the approval,
    /// which is the behaviour that store had.
    /// </remarks>
    ValueTask<bool> TryEscalateAsync(
        string approvalId, IReadOnlyList<string> assignees, DateTimeOffset expiresAt, CancellationToken cancellationToken)
        => TrySetStateAsync(approvalId, ApprovalState.Pending, cancellationToken);

    /// <summary>The approval an instance raised under <paramref name="idempotencyKey"/>, or null.</summary>
    async ValueTask<ApprovalRequest?> FindByIdempotencyKeyAsync(
        string instanceId, string idempotencyKey, CancellationToken cancellationToken)
        => (await ListForInstanceAsync(instanceId, cancellationToken).ConfigureAwait(false))
            .FirstOrDefault(a => string.Equals(a.IdempotencyKey, idempotencyKey, StringComparison.Ordinal));

    /// <summary>Deletes one instance's approvals and their votes. Returns the number of rows removed.</summary>
    ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
        => throw Erasure.NotSupported(this);

    /// <summary>Deletes every approval of one tenant and their votes. Returns the number of rows removed.</summary>
    ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => throw Erasure.NotSupported(this);
}

/// <summary>
/// The questions runs asked through Agent Framework request ports, and their answers. Shared by every
/// replica, as the instance store is: an answer accepted on one replica is delivered by another.
/// </summary>
/// <remarks>
/// Keyed by instance and request id, which the engine assigns and keeps across checkpoints. Two rules
/// matter. Recording a request is idempotent: the engine raises a request again on every resume from a
/// checkpoint that still holds it, and the record of the first raise, answered or not, is kept. And
/// answering is single-winner: of two answers to one request, exactly one is accepted, and nothing
/// answers a request that is no longer pending.
/// </remarks>
public interface IExternalRequestStore
{
    /// <summary>
    /// Records a request the first time it is raised and returns the record now stored: the one given,
    /// or the one already there for the same instance and request id, which is left unchanged.
    /// </summary>
    ValueTask<ExternalRequestRecord> AddAsync(ExternalRequestRecord request, CancellationToken cancellationToken);

    ValueTask<ExternalRequestRecord?> GetAsync(string instanceId, string requestId, CancellationToken cancellationToken);

    /// <summary>An instance's requests, oldest first, in every state.</summary>
    ValueTask<IReadOnlyList<ExternalRequestRecord>> ListForInstanceAsync(string instanceId, CancellationToken cancellationToken);

    /// <summary>
    /// Records the answer and moves the request to <see cref="ExternalRequestState.Answered"/>. Returns
    /// false, changing nothing, when the request is unknown or no longer pending.
    /// </summary>
    ValueTask<bool> TryAnswerAsync(
        string instanceId, string requestId, string responseJson, string answeredBy, DateTimeOffset answeredAt,
        CancellationToken cancellationToken);

    /// <summary>Moves every pending request of the instance to <see cref="ExternalRequestState.Cancelled"/>.</summary>
    ValueTask CancelForInstanceAsync(string instanceId, CancellationToken cancellationToken);

    /// <summary>Deletes one instance's requests. Returns the number of rows removed.</summary>
    ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
        => throw Erasure.NotSupported(this);

    /// <summary>Deletes every request of one tenant. Returns the number of rows removed.</summary>
    ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => throw Erasure.NotSupported(this);
}

/// <summary>
/// Runtime-editable gate policy (PRD FR-9.2), keyed by tenant/workflow/version/executor.
/// </summary>
/// <remarks>
/// A null <c>tenantId</c> addresses the host-wide policy, which applies to every tenant that has no
/// policy of its own. Resolution order in <see cref="FindAsync"/> is: per-instance override, the
/// tenant's own policy, the host-wide policy, then nothing — leaving the definition's gate to stand.
/// </remarks>
public interface IGatePolicyStore
{
    ValueTask<ApprovalGate?> FindAsync(
        string? tenantId, string workflowName, string workflowVersion, string executorId, string? instanceId,
        CancellationToken cancellationToken);

    /// <summary>Policies written at exactly this scope, by executor id. Never merged with another scope.</summary>
    ValueTask<IReadOnlyDictionary<string, ApprovalGate>> ListAsync(
        string? tenantId, string workflowName, string workflowVersion, CancellationToken cancellationToken);

    ValueTask SetAsync(
        string? tenantId, string workflowName, string workflowVersion, string executorId, ApprovalGate gate,
        CancellationToken cancellationToken);

    /// <summary>Drops the policy at this scope. Returns false when there was nothing to drop.</summary>
    ValueTask<bool> RemoveAsync(
        string? tenantId, string workflowName, string workflowVersion, string executorId,
        CancellationToken cancellationToken);

    ValueTask SetInstanceOverrideAsync(string instanceId, string executorId, ApprovalGate gate, CancellationToken cancellationToken);

    /// <summary>Deletes one instance's overrides. Returns the number removed.</summary>
    ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
        => throw Erasure.NotSupported(this);

    /// <summary>Deletes every policy written for one tenant, and its instances' overrides. Returns the number removed.</summary>
    ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => throw Erasure.NotSupported(this);
}

/// <summary>Overflow storage for large checkpoint payloads.</summary>
/// <remarks>
/// A blob's key begins with the instance it belongs to, <c>{instanceId}/...</c>, which is what erasure
/// deletes by. Its tenant is the one of the <see cref="TenantScope"/> it was uploaded in.
/// </remarks>
public interface IBlobStore
{
    ValueTask<string> UploadAsync(string key, byte[] content, CancellationToken cancellationToken);

    ValueTask<byte[]> DownloadAsync(string uri, CancellationToken cancellationToken);

    ValueTask DeleteAsync(string uri, CancellationToken cancellationToken);

    /// <summary>Deletes every blob whose key begins with the instance. Returns the number removed.</summary>
    ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
        => throw Erasure.NotSupported(this);

    /// <summary>Deletes every blob of one tenant. Returns the number removed.</summary>
    ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => throw Erasure.NotSupported(this);
}

/// <summary>The audit trail: who did what to which instance.</summary>
/// <remarks>
/// The trail outlives the instances it describes: erasing an instance writes one entry and deletes
/// none, and entries leave by their own retention period through <see cref="PurgeAsync"/>. Erasing a
/// whole tenant, which offboards it, removes its entries too.
/// </remarks>
public interface IAuditStore
{
    ValueTask WriteAsync(AuditEntry entry, CancellationToken cancellationToken);

    ValueTask<IReadOnlyList<AuditEntry>> QueryAsync(string? instanceId, int limit, CancellationToken cancellationToken);

    /// <summary>Deletes up to <paramref name="max"/> entries older than <paramref name="olderThan"/>, oldest first. Returns the number removed.</summary>
    ValueTask<int> PurgeAsync(DateTimeOffset olderThan, int max, CancellationToken cancellationToken)
        => throw Erasure.NotSupported(this);

    /// <summary>Deletes every entry of one tenant. Returns the number removed.</summary>
    ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => throw Erasure.NotSupported(this);
}

/// <summary>
/// The maintenance side of a checkpoint store, which Agent Framework's <c>ICheckpointStore</c> does not
/// have: what erasure and retention need. Registered beside the checkpoint store, by the same package.
/// </summary>
public interface ICheckpointMaintenance
{
    /// <summary>Deletes every checkpoint of the instance, overflow blobs included. Returns the number removed.</summary>
    ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken);

    /// <summary>Deletes every checkpoint of one tenant. Returns the number removed.</summary>
    ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken);
}

public sealed record AuditEntry
{
    public required string Action { get; init; }
    public string? InstanceId { get; init; }

    /// <summary>The tenant the action concerned. Null for an action on the host itself.</summary>
    public string? TenantId { get; init; }
    public string? ApprovalId { get; init; }
    public required string ActorId { get; init; }
    public string? Reason { get; init; }
    public string? Detail { get; init; }
    public required DateTimeOffset OccurredAt { get; init; }
}
