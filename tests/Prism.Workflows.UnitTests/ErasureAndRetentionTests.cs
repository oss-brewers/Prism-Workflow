using System.Text.Json;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Api;
using Prism.Workflows.Core;
using Prism.Workflows.Dispatch;
using Prism.Workflows.Persistence;
using FluentAssertions;
using Microsoft.Agents.AI.Workflows.Checkpointing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace Prism.Workflows.UnitTests;

/// <summary>Erasure on request and retention that deletes (plan FL-5, W5.1 to W5.3).</summary>
public sealed class ErasureAndRetentionTests : IAsyncDisposable
{
    private readonly FakeTimeProvider _clock = new(DateTimeOffset.Parse("2026-12-23T09:00:00Z"));
    private readonly ServiceProvider _services;

    public ErasureAndRetentionTests()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(_clock);
        services.AddWorkflowHost(configure: o => o.Retention.InstanceDays = 30);
        _services = services.BuildServiceProvider();
    }

    public ValueTask DisposeAsync() => _services.DisposeAsync();

    private T Get<T>() where T : notnull => _services.GetRequiredService<T>();

    /// <summary>One record of the instance in every store that keeps one.</summary>
    private async Task SeedEverywhereAsync(string instanceId, string tenantId, InstanceStatus status = InstanceStatus.Completed)
    {
        using IDisposable scope = TenantScope.Begin(tenantId);
        await Get<IInstanceStore>().CreateAsync(TestFactory.CreateRequest(instanceId, tenantId), default);
        await Get<IInstanceStore>().UpdateAsync(instanceId, m => { m.Status = status; m.CompletedAt = _clock.GetUtcNow(); }, default);
        await Get<IEventStore>().AppendAndAssignAsync([NotificationFactory.Create(instanceId, 0, "custom.seed", new { }, tenantId: tenantId)], default);
        await Get<ILogStore>().AppendAsync(new InstanceLogEntry
        {
            InstanceId = instanceId, TenantId = tenantId, Sequence = 1, Level = "Error", Message = "m", LoggedAt = _clock.GetUtcNow()
        }, default);
        await Get<IApprovalStore>().CreateAsync(new ApprovalRequest
        {
            ApprovalId = $"apr-{instanceId}", InstanceId = instanceId, TenantId = tenantId, ExecutorId = "pay",
            CreatedAt = _clock.GetUtcNow(), ExpiresAt = _clock.GetUtcNow().AddHours(1)
        }, default);
        await Get<IExternalRequestStore>().AddAsync(new ExternalRequestRecord
        {
            InstanceId = instanceId, RequestId = "q1", TenantId = tenantId, PortId = "port",
            State = ExternalRequestState.Pending, CreatedAt = _clock.GetUtcNow()
        }, default);
        await Get<IAuditRecordStore>().UpsertRootAsync(new AuditRecordRoot
        {
            InstanceId = instanceId, TenantId = tenantId, WorkflowName = "wf", WorkflowVersion = "1.0.0",
            RootKind = "order", RootKey = "o1", Status = AuditRecordStatus.Open
        }, default);
        await Get<IDomainEventSubscriptionStore>().RegisterAsync(new DomainEventSubscription
        {
            SubscriptionId = $"wait-{instanceId}", Kind = DomainSubscriptionKind.Wait, TopicFilter = "orders.paid",
            InstanceId = instanceId, ExecutorId = "await", TenantId = tenantId
        }, default);
        await Get<ICheckpointStore<JsonElement>>().CreateCheckpointAsync(instanceId, JsonSerializer.SerializeToElement(new { step = 1 }));
        await Get<IBlobStore>().UploadAsync($"{instanceId}/extra.json", [1, 2, 3], default);
    }

    private async Task<int> RowsOfAsync(string instanceId, string tenantId)
    {
        using IDisposable scope = TenantScope.Begin(tenantId);
        int rows = 0;
        rows += await Get<IInstanceStore>().GetAsync(instanceId, default) is null ? 0 : 1;
        rows += (await Get<IEventStore>().QueryAsync(new EventQuery(instanceId), default)).Total;
        rows += (await Get<ILogStore>().QueryAsync(instanceId, null, null, 100, default)).Count;
        rows += (await Get<IApprovalStore>().ListForInstanceAsync(instanceId, default)).Count;
        rows += (await Get<IExternalRequestStore>().ListForInstanceAsync(instanceId, default)).Count;
        rows += await Get<IAuditRecordStore>().GetAsync(instanceId, default) is null ? 0 : 1;
        rows += (await Get<IDomainEventSubscriptionStore>().QueryAsync(new DomainSubscriptionQuery { InstanceId = instanceId }, default)).Count;
        rows += Get<OverflowCheckpointStore>().Describe(instanceId).Count;
        rows += Get<IBlobStore>() is InMemoryBlobStore blobs && await TryDownloadAsync(blobs, $"mem://{instanceId}/extra.json") ? 1 : 0;
        return rows;
    }

    private static async Task<bool> TryDownloadAsync(IBlobStore blobs, string uri)
    {
        try
        {
            await blobs.DownloadAsync(uri, default);
            return true;
        }
        catch (KeyNotFoundException)
        {
            return false;
        }
    }

    [Fact]
    public async Task After_erasure_no_store_holds_a_row_a_checkpoint_or_a_blob_of_the_instance()
    {
        await SeedEverywhereAsync("e1", "t1");
        await SeedEverywhereAsync("keep", "t1");
        (await RowsOfAsync("e1", "t1")).Should().Be(9);

        ErasureResult result = await Get<IInstanceEraser>().EraseInstanceAsync("e1", "t1", "alice", default);

        result.Kind.Should().Be(ErasureResultKind.Erased);
        result.Total.Should().Be(9);
        (await RowsOfAsync("e1", "t1")).Should().Be(0);
        (await RowsOfAsync("keep", "t1")).Should().Be(9, "another instance's records are untouched");
    }

    [Fact]
    public async Task Erasure_writes_one_audit_record_and_deletes_none()
    {
        await SeedEverywhereAsync("e2", "t1");
        await Get<IAuditStore>().WriteAsync(new AuditEntry
        {
            Action = "instance.cancel", InstanceId = "e2", TenantId = "t1", ActorId = "bob", OccurredAt = _clock.GetUtcNow()
        }, default);

        await Get<IInstanceEraser>().EraseInstanceAsync("e2", "t1", "alice", default);

        IReadOnlyList<AuditEntry> trail = await Get<IAuditStore>().QueryAsync("e2", 10, default);
        trail.Should().Contain(e => e.Action == "instance.cancel", "the audit trail is not erased with an instance");
        trail.Should().ContainSingle(e => e.Action == "instance.erased" && e.ActorId == "alice");
    }

    [Fact]
    public async Task A_running_instance_is_refused_and_a_parked_one_is_cancelled_first()
    {
        await SeedEverywhereAsync("run", "t1", InstanceStatus.Running);
        await Get<IInstanceStore>().UpdateAsync("run", m => { m.LeaseOwner = "r1"; m.LeaseExpiresAt = _clock.GetUtcNow().AddMinutes(1); }, default);
        await SeedEverywhereAsync("park", "t1", InstanceStatus.AwaitingApproval);

        (await Get<IInstanceEraser>().EraseInstanceAsync("run", "t1", "alice", default)).Kind.Should().Be(ErasureResultKind.Running);
        (await Get<IInstanceEraser>().EraseInstanceAsync("park", "t1", "alice", default)).Kind.Should().Be(ErasureResultKind.Erased);
        (await RowsOfAsync("park", "t1")).Should().Be(0);
    }

    [Fact]
    public async Task Another_tenants_instance_reads_as_unknown()
    {
        await SeedEverywhereAsync("e3", "t1");

        (await Get<IInstanceEraser>().EraseInstanceAsync("e3", "t2", "mallory", default)).Kind.Should().Be(ErasureResultKind.NotFound);
        (await RowsOfAsync("e3", "t1")).Should().Be(9);
    }

    [Fact]
    public async Task A_second_run_completes_an_erasure_that_failed_half_way()
    {
        await SeedEverywhereAsync("e4", "t1");

        // Half-way: everything but the instance row, which the eraser deletes last, is already gone.
        using (TenantScope.Begin("t1"))
        {
            await Get<IEventStore>().DeleteForInstanceAsync("t1", "e4", default);
            await Get<IApprovalStore>().DeleteForInstanceAsync("t1", "e4", default);
        }

        ErasureResult second = await Get<IInstanceEraser>().EraseInstanceAsync("e4", "t1", "alice", default);

        second.Kind.Should().Be(ErasureResultKind.Erased);
        (await RowsOfAsync("e4", "t1")).Should().Be(0);
    }

    [Fact]
    public async Task Erasing_a_tenant_leaves_nothing_of_it_and_touches_no_other_tenant()
    {
        await SeedEverywhereAsync("a1", "ta");
        await SeedEverywhereAsync("a2", "ta", InstanceStatus.AwaitingInput);
        await SeedEverywhereAsync("b1", "tb");
        using (TenantScope.Begin("ta"))
        {
            await Get<IGatePolicyStore>().SetAsync("ta", "wf", "1.0.0", "pay", new ApprovalGate { Mode = ExecutionMode.RequireApproval }, default);
            await Get<ICacheStore>().SetAsync("ta-key", "v", null, default);
            await Get<IAuditStore>().WriteAsync(new AuditEntry { Action = "x", TenantId = "ta", ActorId = "a", OccurredAt = _clock.GetUtcNow() }, default);
        }

        ErasureResult result = await Get<IInstanceEraser>().EraseTenantAsync("ta", "operator", default);

        result.Kind.Should().Be(ErasureResultKind.Erased);
        (await RowsOfAsync("a1", "ta")).Should().Be(0);
        (await RowsOfAsync("a2", "ta")).Should().Be(0);
        (await Get<IGatePolicyStore>().ListAsync("ta", "wf", "1.0.0", default)).Should().BeEmpty();
        (await Get<ICacheStore>().GetAsync<string>("ta-key", default)).Should().BeNull();
        (await Get<IAuditStore>().QueryAsync(null, 100, default)).Should().NotContain(e => e.TenantId == "ta");
        (await Get<IAuditStore>().QueryAsync(null, 100, default)).Should().ContainSingle(e => e.Action == "tenant.erased");
        (await RowsOfAsync("b1", "tb")).Should().Be(9, "another tenant's records are untouched");
    }

    [Fact]
    public async Task Retention_erases_every_qualifying_instance_and_its_loop_ends()
    {
        for (int i = 0; i < 250; i++)
        {
            await Get<IInstanceStore>().CreateAsync(TestFactory.CreateRequest($"old-{i:D3}"), default);
            await Get<IInstanceStore>().UpdateAsync($"old-{i:D3}", m => { m.Status = InstanceStatus.Completed; m.CompletedAt = _clock.GetUtcNow(); }, default);
        }

        _clock.Advance(TimeSpan.FromDays(40));
        await Get<IInstanceStore>().CreateAsync(TestFactory.CreateRequest("recent"), default);
        await Get<IInstanceStore>().UpdateAsync("recent", m => { m.Status = InstanceStatus.Completed; m.CompletedAt = _clock.GetUtcNow(); }, default);
        await Get<IInstanceStore>().CreateAsync(TestFactory.CreateRequest("old-but-pending"), default);

        RetentionCycleResult? cycle = await Retention().RunRetentionCycleAsync(default).WaitAsync(TimeSpan.FromSeconds(30));

        cycle!.InstancesErased.Should().Be(250);
        (await Get<IInstanceStore>().QueryAsync(new InstanceQuery { Limit = 500 }, default)).Items
            .Select(i => i.InstanceId).Should().BeEquivalentTo(["recent", "old-but-pending"],
                "instances within their period, and instances still in progress, are kept");
    }

    [Fact]
    public async Task Two_replicas_do_not_run_a_cycle_at_once()
    {
        IHostMutex mutex = Get<IHostMutex>();
        await using (IAsyncDisposable? held = await mutex.TryAcquireAsync(RetentionService.MutexName, default))
        {
            held.Should().NotBeNull();
            (await Retention().RunRetentionCycleAsync(default)).Should().BeNull("another replica holds the cycle");
        }

        (await Retention().RunRetentionCycleAsync(default)).Should().NotBeNull();
    }

    [Fact]
    public async Task Audit_entries_follow_their_own_period()
    {
        var audit = Get<IAuditStore>();
        await audit.WriteAsync(new AuditEntry { Action = "old", ActorId = "a", OccurredAt = _clock.GetUtcNow() }, default);
        _clock.Advance(TimeSpan.FromDays(400));
        await audit.WriteAsync(new AuditEntry { Action = "new", ActorId = "a", OccurredAt = _clock.GetUtcNow() }, default);

        var options = Options.Create(new WorkflowHostOptions { Retention = new RetentionOptions { AuditDays = 365 } });
        RetentionCycleResult? cycle = await new RetentionService(
            Get<IInstanceStore>(), audit, Get<IInstanceEraser>(), new InProcessHostMutex(), options,
            NullLogger<RetentionService>.Instance, _clock).RunRetentionCycleAsync(default);

        cycle!.AuditEntriesPurged.Should().Be(1);
        (await audit.QueryAsync(null, 10, default)).Select(e => e.Action).Should().Equal("new");
    }

    private RetentionService Retention()
        => new(Get<IInstanceStore>(), Get<IAuditStore>(), Get<IInstanceEraser>(), Get<IHostMutex>(),
            Get<IOptions<WorkflowHostOptions>>(), NullLogger<RetentionService>.Instance, _clock);
}
