using System.Text.Json;
using Microsoft.Agents.AI.Workflows.Checkpointing;
using Microsoft.Extensions.DependencyInjection;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Api;
using Prism.Workflows.Core;
using Prism.Workflows.Stores.PostgreSql;
using Xunit;

namespace Prism.Workflows.PostgreSqlTests;

/// <summary>Two replicas, each with its own connection pool, on one database: what the contracts cannot show with one store.</summary>
[Collection(PostgreSqlCollection.Name)]
public class ReplicaConcurrencyTests(PostgreSqlFixture fx)
{
    [RequiresDockerFact]
    public async Task Eight_claimers_on_two_pools_never_claim_one_instance_twice()
    {
        await using PostgreSqlWorkflowDatabase db = await fx.NewMigratedDatabaseAsync();
        await using PostgreSqlWorkflowDatabase other = new(db.Options);
        using IDisposable scope = TenantScope.BeginSystem("claim test");
        var stores = new[] { new PostgreSqlInstanceStore(db, TimeProvider.System), new PostgreSqlInstanceStore(other, TimeProvider.System) };
        for (int i = 0; i < 120; i++)
        {
            await stores[0].CreateAsync(new CreateInstanceRequest
            {
                InstanceId = $"inst-{i:D3}", TenantId = $"tenant-{i % 3}", WorkflowName = "claims", WorkflowVersion = "1"
            }, default);
        }

        List<string>[] taken = await Task.WhenAll(Enumerable.Range(0, 8).Select(r => Task.Run(async () =>
        {
            var mine = new List<string>();
            while (true)
            {
                IReadOnlyList<WorkflowInstance> batch = await stores[r % 2].ClaimAsync($"replica-{r}", 5, TimeSpan.FromMinutes(5), DateTimeOffset.UtcNow, default);
                if (batch.Count == 0)
                {
                    return mine;
                }

                mine.AddRange(batch.Select(i => i.InstanceId));
            }
        })));

        string[] all = [.. taken.SelectMany(t => t)];
        Assert.Equal(120, all.Length);
        Assert.Equal(120, all.Distinct().Count());
    }

    [RequiresDockerFact]
    public async Task The_limit_for_each_tenant_holds_across_two_replicas()
    {
        await using PostgreSqlWorkflowDatabase db = await fx.NewMigratedDatabaseAsync();
        await using PostgreSqlWorkflowDatabase other = new(db.Options);
        using IDisposable scope = TenantScope.BeginSystem("limit test");
        var stores = new[] { new PostgreSqlInstanceStore(db, TimeProvider.System), new PostgreSqlInstanceStore(other, TimeProvider.System) };
        for (int i = 0; i < 30; i++)
        {
            await stores[0].CreateAsync(new CreateInstanceRequest { InstanceId = $"busy-{i:D2}", TenantId = "busy", WorkflowName = "w", WorkflowVersion = "1" }, default);
        }

        var options = new InstanceClaimOptions { MaxConcurrentPerTenant = 3 };
        IReadOnlyList<WorkflowInstance>[] claims = await Task.WhenAll(Enumerable.Range(0, 6).Select(r =>
            stores[r % 2].ClaimAsync($"replica-{r}", 10, TimeSpan.FromMinutes(5), DateTimeOffset.UtcNow, options, default).AsTask()));

        Assert.Equal(3, claims.Sum(c => c.Count));
    }

    [RequiresDockerFact]
    public async Task A_writer_outside_a_run_beside_a_runner_never_takes_its_sequence()
    {
        await using PostgreSqlWorkflowDatabase db = await fx.NewMigratedDatabaseAsync();
        await using PostgreSqlWorkflowDatabase other = new(db.Options);
        using IDisposable scope = TenantScope.Begin("tenant-seq");
        var runner = new PostgreSqlEventStore(db);
        var control = new PostgreSqlEventStore(other);
        EventEnvelope Event(string type, long sequence) => new()
        {
            InstanceId = "inst-seq", Sequence = sequence, EventType = type, PayloadJson = "{}", OccurredAt = DateTimeOffset.UtcNow
        };

        await Task.WhenAll(
            Task.Run(async () => { for (int i = 1; i <= 100; i++) await runner.AppendAndAssignAsync([Event("run", i)], default); }),
            Task.Run(async () => { for (int i = 1; i <= 40; i++) await control.AppendAndAssignAsync([Event("control", 1)], default); }));

        var read = new List<EventEnvelope>();
        await foreach (EventEnvelope e in runner.ReadAsync("inst-seq", 0, default))
        {
            read.Add(e);
        }

        Assert.Equal(Enumerable.Range(1, 140).Select(i => (long)i), read.Select(e => e.Sequence));
        Assert.Equal(40, read.Count(e => e.EventType == "control"));
        Assert.All(read, e => Assert.Equal("tenant-seq", e.TenantId));
    }
}

public class RegistrationTests
{
    [Fact]
    public void With_the_PostgreSQL_stores_no_store_is_served_from_memory()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddWorkflowHost().AddPostgreSqlStores("Host=localhost;Database=none;Username=none;Password=none");
        using ServiceProvider provider = services.BuildServiceProvider();

        foreach (Type service in PostgreSqlServiceCollectionExtensions.ReplacedServices)
        {
            object[] implementations = [.. provider.GetServices(service).Cast<object>()];
            Assert.Single(implementations);
            Assert.Equal("Prism.Workflows.Stores.PostgreSql", implementations[0].GetType().Namespace);
        }

        // Every store interface the host resolves is in the list, so the list cannot fall behind the host.
        Type[] storeInterfaces =
        [
            typeof(IInstanceStore), typeof(IEventStore), typeof(ILogStore), typeof(IApprovalStore), typeof(IExternalRequestStore),
            typeof(IGatePolicyStore), typeof(IAuditStore), typeof(IAuditRecordStore), typeof(IBlobStore), typeof(IDomainEventSubscriptionStore),
            typeof(ICacheStore), typeof(ICheckpointStore<JsonElement>), typeof(ICheckpointMaintenance), typeof(ICheckpointDescriber)
        ];
        Assert.Equal(storeInterfaces.Length, PostgreSqlServiceCollectionExtensions.ReplacedServices.Intersect(storeInterfaces).Count());
    }

    [Fact]
    public void Registration_in_either_order_replaces_the_in_memory_stores()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddPostgreSqlStores("Host=localhost;Database=none;Username=none;Password=none");
        services.AddWorkflowHost();
        using ServiceProvider provider = services.BuildServiceProvider();

        Assert.IsType<PostgreSqlInstanceStore>(provider.GetRequiredService<IInstanceStore>());
        Assert.IsType<PostgreSqlCheckpointStore>(provider.GetRequiredService<ICheckpointStore<JsonElement>>());
    }
}

public class MessagingRegistrationTests
{
    [Fact]
    public void Messaging_replaces_the_messaging_and_cache_adapters()
    {
        var services = new ServiceCollection();
        services.AddWorkflowHost().AddPostgreSqlStores("Host=localhost;Database=none;Username=none;Password=none");
        Prism.Workflows.Messaging.PostgreSql.PostgreSqlMessagingServiceCollectionExtensions.AddPostgreSqlMessaging(services);

        Assert.Single(services, d => d.ServiceType == typeof(IMessagingAdapter));
        Assert.Single(services, d => d.ServiceType == typeof(ICacheAdapter));
        Assert.Contains(services, d => d.ServiceType == typeof(Prism.Workflows.Messaging.PostgreSql.PostgreSqlListener));
    }

    [Fact]
    public void Messaging_without_the_stores_says_what_to_call()
        => Assert.Throws<InvalidOperationException>(() =>
            Prism.Workflows.Messaging.PostgreSql.PostgreSqlMessagingServiceCollectionExtensions.AddPostgreSqlMessaging(new ServiceCollection()));
}
