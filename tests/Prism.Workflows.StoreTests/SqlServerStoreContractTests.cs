using Prism.Workflows.Abstractions;
using System.Text.Json;
using Prism.Workflows.Core;
using Prism.Workflows.Stores.SqlServer;
using Prism.Workflows.Testing;
using Microsoft.Agents.AI.Workflows.Checkpointing;
using Xunit;

namespace Prism.Workflows.StoreTests;

// Every store contract in Prism.Workflows.Testing that has a SQL Server implementation, run on a
// Testcontainers SQL Server. Written by following the package README's "Writing your provider's test
// class" and nothing else, which is the check that a third party could do the same.
//
// Not here: the domain-event subscription store and the cache, which the SQL Server package does not
// ship. Their contracts run against the in-memory stores in Prism.Workflows.UnitTests, and against the
// PostgreSQL stores in Prism.Workflows.PostgreSqlTests.

[Collection(SqlServerCollection.Name)]
public class SqlServerInstanceStoreContractTests(SqlServerFixture database)
{
    private readonly InstanceStoreContract _contract = new(context =>
        ValueTask.FromResult<IInstanceStore>(new SqlServerInstanceStore(database.Contexts, context.Clock)));

    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<InstanceStoreContract>();

    [RequiresDockerTheory]
    [MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => _contract.Cases.Named(@case.Value).Run();
}

[Collection(SqlServerCollection.Name)]
public class SqlServerEventStoreContractTests(SqlServerFixture database)
{
    private readonly EventStoreContract _contract = new(_ =>
        ValueTask.FromResult<IEventStore>(new SqlServerEventStore(database.Contexts)));

    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<EventStoreContract>();

    [RequiresDockerTheory]
    [MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => _contract.Cases.Named(@case.Value).Run();
}

[Collection(SqlServerCollection.Name)]
public class SqlServerApprovalStoreContractTests(SqlServerFixture database)
{
    private readonly ApprovalStoreContract _contract = new(_ =>
        ValueTask.FromResult<IApprovalStore>(new SqlServerApprovalStore(database.Contexts)));

    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<ApprovalStoreContract>();

    [RequiresDockerTheory]
    [MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => _contract.Cases.Named(@case.Value).Run();
}

[Collection(SqlServerCollection.Name)]
public class SqlServerExternalRequestStoreContractTests(SqlServerFixture database)
{
    private readonly ExternalRequestStoreContract _contract = new(_ =>
        ValueTask.FromResult<IExternalRequestStore>(new SqlServerExternalRequestStore(database.Contexts)));

    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<ExternalRequestStoreContract>();

    [RequiresDockerTheory]
    [MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => _contract.Cases.Named(@case.Value).Run();
}

[Collection(SqlServerCollection.Name)]
public class SqlServerGatePolicyStoreContractTests(SqlServerFixture database)
{
    private readonly GatePolicyStoreContract _contract = new(_ =>
        ValueTask.FromResult<IGatePolicyStore>(new SqlServerGatePolicyStore(database.Contexts)));

    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<GatePolicyStoreContract>();

    [RequiresDockerTheory]
    [MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => _contract.Cases.Named(@case.Value).Run();
}

[Collection(SqlServerCollection.Name)]
public class SqlServerLogStoreContractTests(SqlServerFixture database)
{
    private readonly LogStoreContract _contract = new(_ =>
        ValueTask.FromResult<ILogStore>(new SqlServerLogStore(database.Contexts)));

    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<LogStoreContract>();

    [RequiresDockerTheory]
    [MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => _contract.Cases.Named(@case.Value).Run();
}

[Collection(SqlServerCollection.Name)]
public class SqlServerAuditStoreContractTests(SqlServerFixture database)
{
    private readonly AuditStoreContract _contract = new(_ =>
        ValueTask.FromResult<IAuditStore>(new SqlServerAuditStore(database.Contexts)));

    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<AuditStoreContract>();

    [RequiresDockerTheory]
    [MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => _contract.Cases.Named(@case.Value).Run();
}

[Collection(SqlServerCollection.Name)]
public class SqlServerBlobStoreContractTests(SqlServerFixture database)
{
    private readonly BlobStoreContract _contract = new(_ =>
        ValueTask.FromResult<IBlobStore>(new SqlServerBlobStore(database.Contexts)));

    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<BlobStoreContract>();

    [RequiresDockerTheory]
    [MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => _contract.Cases.Named(@case.Value).Run();
}

[Collection(SqlServerCollection.Name)]
public class SqlServerCheckpointStoreContractTests(SqlServerFixture database)
{
    private readonly CheckpointStoreContract _contract = new(_ =>
        ValueTask.FromResult<ICheckpointStore<JsonElement>>(new SqlServerCheckpointStore(database.Contexts)));

    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<CheckpointStoreContract>();

    [RequiresDockerTheory]
    [MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => _contract.Cases.Named(@case.Value).Run();
}

[Collection(SqlServerCollection.Name)]
public class SqlServerErasureContractTests(SqlServerFixture database)
{
    // The SQL Server package ships no subscription or cache store; their cases pass with nothing to check.
    private readonly ErasureStoreContract _contract = new(context =>
    {
        var checkpoints = new SqlServerCheckpointStore(database.Contexts);
        return ValueTask.FromResult(new ContractStores
        {
            Instances = new SqlServerInstanceStore(database.Contexts, context.Clock),
            Events = new SqlServerEventStore(database.Contexts),
            Logs = new SqlServerLogStore(database.Contexts),
            Approvals = new SqlServerApprovalStore(database.Contexts),
            Requests = new SqlServerExternalRequestStore(database.Contexts),
            GatePolicies = new SqlServerGatePolicyStore(database.Contexts),
            Audit = new SqlServerAuditStore(database.Contexts),
            AuditRecords = new SqlServerAuditRecordStore(database.Contexts),
            Blobs = new SqlServerBlobStore(database.Contexts),
            Checkpoints = checkpoints,
            CheckpointMaintenance = checkpoints
        });
    });

    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<ErasureStoreContract>();

    [RequiresDockerTheory]
    [MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => _contract.Cases.Named(@case.Value).Run();
}

[Collection(SqlServerCollection.Name)]
public class SqlServerAuditRecordStoreContractTests(SqlServerFixture database)
{
    private readonly AuditRecordStoreContract _contract = new(_ =>
        ValueTask.FromResult<IAuditRecordStore>(new SqlServerAuditRecordStore(database.Contexts)));

    public static TheoryData<ContractCaseName> Cases => ContractCaseName.Of<AuditRecordStoreContract>();

    [RequiresDockerTheory]
    [MemberData(nameof(Cases))]
    public Task Keeps_the_contract(ContractCaseName @case) => _contract.Cases.Named(@case.Value).Run();
}
