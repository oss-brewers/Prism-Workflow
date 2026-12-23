using System.Text.Json;
using Microsoft.Agents.AI.Workflows.Checkpointing;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;

namespace Prism.Workflows.Testing;

/// <summary>
/// Every store a provider ships, for the contracts that are about all of them at once: erasure and
/// tenancy.
/// </summary>
/// <remarks>
/// Leave a store out that the provider does not ship, and its cases pass with nothing checked. Supply
/// every one it does ship: a case that is skipped proves nothing.
/// </remarks>
public sealed record ContractStores
{
    public IInstanceStore? Instances { get; init; }
    public IEventStore? Events { get; init; }
    public ILogStore? Logs { get; init; }
    public IApprovalStore? Approvals { get; init; }
    public IExternalRequestStore? Requests { get; init; }
    public IGatePolicyStore? GatePolicies { get; init; }
    public IAuditStore? Audit { get; init; }
    public IAuditRecordStore? AuditRecords { get; init; }
    public IBlobStore? Blobs { get; init; }
    public IDomainEventSubscriptionStore? Subscriptions { get; init; }
    public ICheckpointStore<JsonElement>? Checkpoints { get; init; }

    /// <summary>The maintenance side of <see cref="Checkpoints"/>; usually the same object.</summary>
    public ICheckpointMaintenance? CheckpointMaintenance { get; init; }

    public ICacheStore? Cache { get; init; }
}

/// <summary>Records the erasure and tenancy contracts write, built the same way for both.</summary>
internal static class ContractRecords
{
    public static CreateInstanceRequest Instance(StoreContractContext ctx, string tenant) => new()
    {
        InstanceId = ctx.NewId("inst"),
        TenantId = tenant,
        WorkflowName = "contract-workflow",
        WorkflowVersion = "1.0.0"
    };

    public static EventEnvelope Event(StoreContractContext ctx, string tenant, string instanceId) => new()
    {
        InstanceId = instanceId,
        Sequence = 0,
        EventType = "contract.event",
        TenantId = tenant,
        PayloadJson = """{"n":1}""",
        OccurredAt = ctx.Clock.GetUtcNow()
    };

    public static InstanceLogEntry Log(StoreContractContext ctx, string tenant, string instanceId) => new()
    {
        InstanceId = instanceId,
        TenantId = tenant,
        Sequence = 1,
        Level = "Information",
        Message = "contract",
        LoggedAt = ctx.Clock.GetUtcNow()
    };

    public static ApprovalRequest Approval(StoreContractContext ctx, string tenant, string instanceId, DateTimeOffset? expiresAt = null) => new()
    {
        ApprovalId = ctx.NewId("apr"),
        InstanceId = instanceId,
        TenantId = tenant,
        ExecutorId = "pay",
        CreatedAt = ctx.Clock.GetUtcNow(),
        ExpiresAt = expiresAt ?? ctx.Clock.GetUtcNow().AddHours(1)
    };

    public static ApprovalDecision Vote(StoreContractContext ctx, ApprovalRequest approval, string decider) => new()
    {
        ApprovalId = approval.ApprovalId,
        DeciderId = decider,
        Outcome = ApprovalOutcomeKind.Approve,
        DecidedAt = ctx.Clock.GetUtcNow()
    };

    public static ExternalRequestRecord Request(StoreContractContext ctx, string tenant, string instanceId) => new()
    {
        InstanceId = instanceId,
        RequestId = ctx.NewId("req"),
        TenantId = tenant,
        PortId = "ask",
        State = ExternalRequestState.Pending,
        CreatedAt = ctx.Clock.GetUtcNow()
    };

    public static AuditEntry AuditEntry(StoreContractContext ctx, string tenant, string instanceId, DateTimeOffset? at = null) => new()
    {
        Action = "contract.action",
        InstanceId = instanceId,
        TenantId = tenant,
        ActorId = "user:contract",
        OccurredAt = at ?? ctx.Clock.GetUtcNow()
    };

    public static AuditRecordRoot AuditRoot(StoreContractContext ctx, string tenant, string instanceId, string workflow) => new()
    {
        InstanceId = instanceId,
        TenantId = tenant,
        WorkflowName = workflow,
        WorkflowVersion = "1.0.0",
        RootKind = "case",
        RootKey = instanceId,
        Status = AuditRecordStatus.Open,
        OpenedUtc = ctx.Clock.GetUtcNow()
    };

    public static AuditRecordEntry AuditRecordEntry(StoreContractContext ctx, string tenant, string instanceId) => new()
    {
        Id = Guid.NewGuid(),
        InstanceId = instanceId,
        TenantId = tenant,
        SectionKind = "input",
        Key = "k",
        PayloadJson = """{"v":1}""",
        Sequence = 1,
        RecordedUtc = ctx.Clock.GetUtcNow()
    };

    public static DomainEventSubscription Wait(StoreContractContext ctx, string tenant, string instanceId) => new()
    {
        SubscriptionId = ctx.NewId("sub"),
        Kind = DomainSubscriptionKind.Wait,
        TopicFilter = $"contract.{ctx.NewId("topic")}",
        TenantId = tenant,
        InstanceId = instanceId,
        ExecutorId = "wait",
        CreatedAt = ctx.Clock.GetUtcNow()
    };

    public static JsonElement Checkpoint(string marker) => JsonSerializer.SerializeToElement(new { marker });
}
