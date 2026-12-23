using Prism.Workflows.Notifications;
using Prism.Workflows.Persistence;
using Prism.Workflows.Testing;
using Xunit;

namespace Prism.Workflows.StoreTests;

// The contracts about every store at once — erasure and tenancy — on the in-memory stores, which are
// the reference behaviour the durable stores are held to. The single-store contracts run on them in
// Prism.Workflows.UnitTests.

internal static class InMemoryStores
{
    public static ValueTask<ContractStores> CreateAsync(StoreContractContext context)
    {
        var blobs = new InMemoryBlobStore();
        var checkpoints = new OverflowCheckpointStore(blobs, clock: context.Clock);
        return ValueTask.FromResult(new ContractStores
        {
            Instances = new InMemoryInstanceStore(context.Clock),
            Events = new InMemoryEventStore(),
            Logs = new InMemoryLogStore(),
            Approvals = new InMemoryApprovalStore(),
            Requests = new InMemoryExternalRequestStore(),
            GatePolicies = new InMemoryGatePolicyStore(),
            Audit = new InMemoryAuditStore(),
            AuditRecords = new InMemoryAuditRecordStore(),
            Blobs = blobs,
            Subscriptions = new InMemoryDomainEventSubscriptionStore(),
            Checkpoints = checkpoints,
            CheckpointMaintenance = checkpoints,
            Cache = new InMemoryCacheStore(context.Clock)
        });
    }
}

public class InMemoryErasureContractTests
{
    private static readonly ErasureStoreContract Contract = new(InMemoryStores.CreateAsync);

    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<ErasureStoreContract>();

    [Theory]
    [MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => Contract.Cases.Named(@case.Value).Run();
}

public class InMemoryTenancyContractTests
{
    private static readonly TenancyStoreContract Contract = new(InMemoryStores.CreateAsync);

    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<TenancyStoreContract>();

    [Theory]
    [MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => Contract.Cases.Named(@case.Value).Run();
}
