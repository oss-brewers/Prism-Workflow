using System.Text.Json;
using Microsoft.Agents.AI.Workflows.Checkpointing;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;
using Prism.Workflows.Stores.PostgreSql;
using Prism.Workflows.Testing;
using Xunit;

namespace Prism.Workflows.PostgreSqlTests;

// Every store contract of Prism.Workflows.Testing, on the PostgreSQL stores over one migrated database,
// acting as the application role. The stores refuse a call outside a TenantScope, so each case runs in
// the system scope, as the dispatcher and the sweepers do; the tenancy contract narrows it case by case.

internal static class Scoped
{
    public static async Task RunAsync(IReadOnlyList<ContractCase> cases, ContractCaseName @case)
    {
        using IDisposable scope = TenantScope.BeginSystem("store contract tests");
        await cases.Named(@case.Value).Run();
    }

    public static ContractStores All(PostgreSqlWorkflowDatabase db, StoreContractContext context)
    {
        var checkpoints = new PostgreSqlCheckpointStore(db, context.Clock);
        return new ContractStores
        {
            Instances = new PostgreSqlInstanceStore(db, context.Clock),
            Events = new PostgreSqlEventStore(db),
            Logs = new PostgreSqlLogStore(db),
            Approvals = new PostgreSqlApprovalStore(db),
            Requests = new PostgreSqlExternalRequestStore(db),
            GatePolicies = new PostgreSqlGatePolicyStore(db),
            Audit = new PostgreSqlAuditStore(db),
            AuditRecords = new PostgreSqlAuditRecordStore(db),
            Blobs = new PostgreSqlBlobStore(db, context.Clock),
            Subscriptions = new PostgreSqlSubscriptionStore(db),
            Checkpoints = checkpoints,
            CheckpointMaintenance = checkpoints,
            Cache = new PostgreSqlCacheStore(db, context.Clock)
        };
    }
}

[Collection(PostgreSqlCollection.Name)]
public class PostgreSqlInstanceStoreContractTests(PostgreSqlFixture fx)
{
    private readonly InstanceStoreContract _contract = new(c => ValueTask.FromResult<IInstanceStore>(new PostgreSqlInstanceStore(fx.Database, c.Clock)));
    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<InstanceStoreContract>();
    [RequiresDockerTheory, MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => Scoped.RunAsync(_contract.Cases, @case);
}

[Collection(PostgreSqlCollection.Name)]
public class PostgreSqlEventStoreContractTests(PostgreSqlFixture fx)
{
    private readonly EventStoreContract _contract = new(_ => ValueTask.FromResult<IEventStore>(new PostgreSqlEventStore(fx.Database)));
    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<EventStoreContract>();
    [RequiresDockerTheory, MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => Scoped.RunAsync(_contract.Cases, @case);
}

[Collection(PostgreSqlCollection.Name)]
public class PostgreSqlApprovalStoreContractTests(PostgreSqlFixture fx)
{
    private readonly ApprovalStoreContract _contract = new(_ => ValueTask.FromResult<IApprovalStore>(new PostgreSqlApprovalStore(fx.Database)));
    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<ApprovalStoreContract>();
    [RequiresDockerTheory, MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => Scoped.RunAsync(_contract.Cases, @case);
}

[Collection(PostgreSqlCollection.Name)]
public class PostgreSqlExternalRequestStoreContractTests(PostgreSqlFixture fx)
{
    private readonly ExternalRequestStoreContract _contract = new(_ => ValueTask.FromResult<IExternalRequestStore>(new PostgreSqlExternalRequestStore(fx.Database)));
    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<ExternalRequestStoreContract>();
    [RequiresDockerTheory, MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => Scoped.RunAsync(_contract.Cases, @case);
}

[Collection(PostgreSqlCollection.Name)]
public class PostgreSqlGatePolicyStoreContractTests(PostgreSqlFixture fx)
{
    private readonly GatePolicyStoreContract _contract = new(_ => ValueTask.FromResult<IGatePolicyStore>(new PostgreSqlGatePolicyStore(fx.Database)));
    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<GatePolicyStoreContract>();
    [RequiresDockerTheory, MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => Scoped.RunAsync(_contract.Cases, @case);
}

[Collection(PostgreSqlCollection.Name)]
public class PostgreSqlLogStoreContractTests(PostgreSqlFixture fx)
{
    private readonly LogStoreContract _contract = new(_ => ValueTask.FromResult<ILogStore>(new PostgreSqlLogStore(fx.Database)));
    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<LogStoreContract>();
    [RequiresDockerTheory, MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => Scoped.RunAsync(_contract.Cases, @case);
}

[Collection(PostgreSqlCollection.Name)]
public class PostgreSqlAuditStoreContractTests(PostgreSqlFixture fx)
{
    private readonly AuditStoreContract _contract = new(_ => ValueTask.FromResult<IAuditStore>(new PostgreSqlAuditStore(fx.Database)));
    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<AuditStoreContract>();
    [RequiresDockerTheory, MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => Scoped.RunAsync(_contract.Cases, @case);
}

[Collection(PostgreSqlCollection.Name)]
public class PostgreSqlAuditRecordStoreContractTests(PostgreSqlFixture fx)
{
    private readonly AuditRecordStoreContract _contract = new(_ => ValueTask.FromResult<IAuditRecordStore>(new PostgreSqlAuditRecordStore(fx.Database)));
    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<AuditRecordStoreContract>();
    [RequiresDockerTheory, MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => Scoped.RunAsync(_contract.Cases, @case);
}

[Collection(PostgreSqlCollection.Name)]
public class PostgreSqlBlobStoreContractTests(PostgreSqlFixture fx)
{
    private readonly BlobStoreContract _contract = new(c => ValueTask.FromResult<IBlobStore>(new PostgreSqlBlobStore(fx.Database, c.Clock)));
    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<BlobStoreContract>();
    [RequiresDockerTheory, MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => Scoped.RunAsync(_contract.Cases, @case);
}

[Collection(PostgreSqlCollection.Name)]
public class PostgreSqlSubscriptionStoreContractTests(PostgreSqlFixture fx)
{
    private readonly DomainEventSubscriptionStoreContract _contract = new(_ => ValueTask.FromResult<IDomainEventSubscriptionStore>(new PostgreSqlSubscriptionStore(fx.Database)));
    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<DomainEventSubscriptionStoreContract>();
    [RequiresDockerTheory, MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => Scoped.RunAsync(_contract.Cases, @case);
}

[Collection(PostgreSqlCollection.Name)]
public class PostgreSqlCheckpointStoreContractTests(PostgreSqlFixture fx)
{
    private readonly CheckpointStoreContract _contract = new(c => ValueTask.FromResult<ICheckpointStore<JsonElement>>(new PostgreSqlCheckpointStore(fx.Database, c.Clock)));
    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<CheckpointStoreContract>();
    [RequiresDockerTheory, MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => Scoped.RunAsync(_contract.Cases, @case);
}

[Collection(PostgreSqlCollection.Name)]
public class PostgreSqlCacheStoreContractTests(PostgreSqlFixture fx)
{
    private readonly CacheStoreContract _contract = new(_ => ValueTask.FromResult<ICacheStore>(new PostgreSqlCacheStore(fx.Database, TimeProvider.System)));
    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<CacheStoreContract>();
    [RequiresDockerTheory, MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => Scoped.RunAsync(_contract.Cases, @case);
}

[Collection(PostgreSqlCollection.Name)]
public class PostgreSqlErasureContractTests(PostgreSqlFixture fx)
{
    private readonly ErasureStoreContract _contract = new(c => ValueTask.FromResult(Scoped.All(fx.Database, c)));
    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<ErasureStoreContract>();
    [RequiresDockerTheory, MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => Scoped.RunAsync(_contract.Cases, @case);
}

[Collection(PostgreSqlCollection.Name)]
public class PostgreSqlTenancyContractTests(PostgreSqlFixture fx)
{
    private readonly TenancyStoreContract _contract = new(c => ValueTask.FromResult(Scoped.All(fx.Database, c)));
    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<TenancyStoreContract>();
    [RequiresDockerTheory, MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => Scoped.RunAsync(_contract.Cases, @case);
}
