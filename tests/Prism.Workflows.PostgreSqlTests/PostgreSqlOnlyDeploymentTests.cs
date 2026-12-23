using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Npgsql;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Api;
using Prism.Workflows.Core;
using Prism.Workflows.Messaging.PostgreSql;
using Prism.Workflows.Service;
using Prism.Workflows.Stores.PostgreSql;
using Microsoft.Agents.AI.Workflows;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Prism.Workflows.PostgreSqlTests;

/// <summary>
/// Two replicas with the PostgreSQL stores and the PostgreSQL messaging, and nothing else: no Redis, no
/// RabbitMQ (plan W2.3). Every store call needs a tenant scope here, so these runs also prove that the
/// runtime sets one on every path it takes.
/// </summary>
[Collection(PostgreSqlCollection.Name)]
public sealed class PostgreSqlOnlyDeploymentTests(PostgreSqlFixture fx)
{
    [RequiresDockerFact]
    public async Task Start_on_one_replica_decide_and_observe_on_the_other()
    {
        string database = await MigratedDatabaseAsync();
        await using PgReplica a = await PgReplica.StartAsync(database, "replica-a", dispatcher: true);
        await using PgReplica b = await PgReplica.StartAsync(database, "replica-b", dispatcher: true);

        string instanceId = await a.StartAsync("pg-gated");
        await b.WaitForStatusAsync(instanceId, "AwaitingApproval");

        JsonElement approvals = await b.Client.GetFromJsonAsync<JsonElement>($"/instances/{instanceId}/approvals");
        string approvalId = approvals.GetProperty("items")[0].GetProperty("approvalId").GetString()!;
        HttpResponseMessage decision = await b.Client.PostAsJsonAsync($"/approvals/{approvalId}/decision", new { decision = "approve" });
        Assert.Equal(HttpStatusCode.Accepted, decision.StatusCode);

        await a.WaitForStatusAsync(instanceId, "Completed");
        JsonElement history = await b.Client.GetFromJsonAsync<JsonElement>($"/instances/{instanceId}/events/history?limit=1000");
        long[] sequences = [.. history.GetProperty("items").EnumerateArray().Select(e => e.GetProperty("sequence").GetInt64())];
        Assert.Equal(Enumerable.Range(1, sequences.Length).Select(i => (long)i), sequences);
        Assert.Contains(history.GetProperty("items").EnumerateArray(), e => e.GetProperty("eventType").GetString() == WorkflowEventTypes.WorkflowTerminated);
    }

    [RequiresDockerFact]
    public async Task A_cancel_on_one_replica_stops_the_run_on_the_other()
    {
        string database = await MigratedDatabaseAsync();
        await using PgReplica runner = await PgReplica.StartAsync(database, "runner", dispatcher: true);
        await using PgReplica operatorConsole = await PgReplica.StartAsync(database, "console", dispatcher: false);

        string instanceId = await operatorConsole.StartAsync("pg-blocking");
        await Blocking.WaitUntilRunningAsync(instanceId);

        HttpResponseMessage cancel = await operatorConsole.Client.PostAsJsonAsync($"/instances/{instanceId}/cancel", new { reason = "stop" });
        Assert.Equal(HttpStatusCode.Accepted, cancel.StatusCode);

        await runner.WaitForStatusAsync(instanceId, "Cancelled");
        await Blocking.WaitUntilStoppedAsync(instanceId);
    }

    [RequiresDockerFact]
    public async Task When_one_replica_stops_the_other_takes_its_instances()
    {
        string database = await MigratedDatabaseAsync();
        PgReplica first = await PgReplica.StartAsync(database, "first", dispatcher: true);
        string instanceId = await first.StartAsync("pg-blocking");
        await Blocking.WaitUntilRunningAsync(instanceId);

        await using PgReplica second = await PgReplica.StartAsync(database, "second", dispatcher: true);
        Blocking.Release(instanceId);   // the run on the next replica does not block
        await first.DisposeAsync();

        await second.WaitForStatusAsync(instanceId, "Completed");
    }

    [RequiresDockerFact]
    public async Task The_reference_host_keeps_audit_records_in_prism_workflow_and_no_file()
    {
        string database = await fx.NewDatabaseAsync();
        IConfiguration configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Prism:PostgreSql:ConnectionString"] = database,
            ["Prism:PostgreSql:MigrateOnStart"] = "true"
        }).Build();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddPrism(configuration);
        await using ServiceProvider provider = services.BuildServiceProvider();
        foreach (IHostedServiceStarter starter in Starters(provider))
        {
            await starter.StartAsync();
        }

        Assert.IsType<PostgreSqlAuditRecordStore>(provider.GetRequiredService<IAuditRecordStore>());
        Assert.IsType<PostgreSqlAuditStore>(provider.GetRequiredService<IAuditStore>());
        Assert.IsType<PostgreSqlMessagingAdapter>(provider.GetRequiredService<IMessagingAdapter>());

        using (TenantScope.Begin("t1"))
        {
            await provider.GetRequiredService<IAuditRecordStore>().UpsertRootAsync(new AuditRecordRoot
            {
                InstanceId = "i1", TenantId = "t1", WorkflowName = "wf", WorkflowVersion = "1.0.0",
                RootKind = "order", RootKey = "o1", Status = AuditRecordStatus.Open
            }, default);
        }

        await using var connection = new NpgsqlConnection(database);
        await connection.OpenAsync();
        await using var count = new NpgsqlCommand("SELECT count(*) FROM prism_workflow.audit_records", connection);
        Assert.Equal(1L, (long)(await count.ExecuteScalarAsync())!);
        Assert.False(File.Exists(Path.Combine(AppContext.BaseDirectory, "data", "prism-audit.db")));
    }

    private async Task<string> MigratedDatabaseAsync()
    {
        string database = await fx.NewDatabaseAsync();
        await new WorkflowMigrator(database).MigrateAsync();
        return database;
    }

    private interface IHostedServiceStarter
    {
        Task StartAsync();
    }

    private static IEnumerable<IHostedServiceStarter> Starters(IServiceProvider provider)
        => provider.GetServices<Microsoft.Extensions.Hosting.IHostedService>()
            .Where(s => s.GetType().Name is "PostgreSqlMigrateOnStart" or "PostgreSqlSchemaGuard")
            .Select(s => (IHostedServiceStarter)new Starter(s));

    private sealed class Starter(Microsoft.Extensions.Hosting.IHostedService service) : IHostedServiceStarter
    {
        public Task StartAsync() => service.StartAsync(default);
    }
}

/// <summary>One replica: the library on a test server, PostgreSQL for everything.</summary>
internal sealed class PgReplica : IAsyncDisposable
{
    private readonly WebApplication _app;
    private int _disposed;

    private PgReplica(WebApplication app)
    {
        _app = app;
        Client = app.GetTestClient();
        Client.DefaultRequestHeaders.Add("X-Tenant-Id", "t1");
    }

    public HttpClient Client { get; }

    public static async Task<PgReplica> StartAsync(string connectionString, string replicaId, bool dispatcher)
    {
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.WebHost.UseTestServer();
        builder.Logging.ClearProviders();

        builder.Services
            .AddWorkflowHost(builder.Configuration, o =>
            {
                o.ReplicaId = replicaId;
                o.Approvals.SweepIntervalSeconds = 1;
                o.Drain.GraceSeconds = 1;
                o.Lease.DurationSeconds = 4;
                o.Lease.RenewalSeconds = 1;
            })
            .AddWorkflow(new GatedWorkflow())
            .AddWorkflow(new BlockingWorkflow())
            .AddPostgreSqlStores(connectionString)
            .AddPostgreSqlMessaging()
            .AddBackgroundServices(s => s.Dispatcher = dispatcher);

        WebApplication app = builder.Build();
        app.MapWorkflowApi(WorkflowApiGroups.All, authorizationPolicy: null, api =>
        {
            api.AllowAnonymous = true;
            api.AllowTenantHeader = true;
        });
        await app.StartAsync();
        return new PgReplica(app);
    }

    public async Task<string> StartAsync(string workflow)
    {
        HttpResponseMessage response = await Client.PostAsJsonAsync($"/workflows/{workflow}/instances", new { context = new { value = "x" } });
        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        return (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("instanceId").GetString()!;
    }

    public async Task WaitForStatusAsync(string instanceId, string status)
    {
        string? last = null;
        for (int i = 0; i < 300; i++)
        {
            last = (await Client.GetFromJsonAsync<JsonElement>($"/instances/{instanceId}")).GetProperty("status").GetString();
            if (last == status)
            {
                return;
            }

            await Task.Delay(100);
        }

        Assert.Fail($"Instance {instanceId} was {last}, expected {status}.");
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await _app.StopAsync();
        await _app.DisposeAsync();
    }
}

public sealed record PgContext(string Value = "x");

public sealed record PgResult(string Value);

internal sealed class GatedWorkflow : IWorkflowDefinition<PgContext, PgResult>
{
    public string Name => "pg-gated";
    public string Version => "1.0.0";

    public ValueTask<Workflow> BuildAsync(WorkflowBuildContext context, CancellationToken cancellationToken)
    {
        ExecutorBinding step = context.Node(new Finish("finish"), gate => gate.Mode(ExecutionMode.RequireApproval));
        return new ValueTask<Workflow>(new WorkflowBuilder(step).WithOutputFrom(step).Build());
    }

    private sealed class Finish(string id) : HostExecutor<PgContext, PgResult>(id)
    {
        protected override ValueTask<PgResult> ExecuteCoreAsync(PgContext input, IWorkflowContext context, CancellationToken cancellationToken)
            => ValueTask.FromResult(new PgResult(input.Value));
    }
}

/// <summary>A node that blocks until it is cancelled or released, recording both.</summary>
internal sealed class BlockingWorkflow : IWorkflowDefinition<PgContext, PgResult>
{
    public string Name => "pg-blocking";
    public string Version => "1.0.0";

    public ValueTask<Workflow> BuildAsync(WorkflowBuildContext context, CancellationToken cancellationToken)
    {
        ExecutorBinding step = context.Node(new Blocking("block"));
        return new ValueTask<Workflow>(new WorkflowBuilder(step).WithOutputFrom(step).Build());
    }
}

internal sealed class Blocking(string id) : HostExecutor<PgContext, PgResult>(id)
{
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, TaskCompletionSource> Running = new();
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, TaskCompletionSource> Stopped = new();
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, bool> Released = new();

    public static void Release(string instanceId) => Released[instanceId] = true;

    public static Task WaitUntilRunningAsync(string instanceId) => Signal(Running, instanceId).Task.WaitAsync(TimeSpan.FromSeconds(30));

    public static Task WaitUntilStoppedAsync(string instanceId) => Signal(Stopped, instanceId).Task.WaitAsync(TimeSpan.FromSeconds(30));

    private static TaskCompletionSource Signal(System.Collections.Concurrent.ConcurrentDictionary<string, TaskCompletionSource> map, string key)
        => map.GetOrAdd(key, _ => new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));

    protected override async ValueTask<PgResult> ExecuteCoreAsync(PgContext input, IWorkflowContext context, CancellationToken cancellationToken)
    {
        string instanceId = Runtime.InstanceId;
        if (Released.ContainsKey(instanceId))
        {
            return new PgResult("released");
        }

        Signal(Running, instanceId).TrySetResult();
        try
        {
            await Task.Delay(Timeout.Infinite, cancellationToken);
        }
        finally
        {
            Signal(Stopped, instanceId).TrySetResult();
        }

        return new PgResult("unreachable");
    }
}
