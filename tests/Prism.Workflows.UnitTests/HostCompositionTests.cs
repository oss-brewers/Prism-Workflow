using System.Text.Json;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Api;
using Prism.Workflows.Core;
using Prism.Workflows.Dispatch;
using FluentAssertions;
using Microsoft.Agents.AI.Workflows;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Prism.Workflows.UnitTests;

/// <summary>
/// What a host composes: which background services run in a process, and a start that claims its
/// instance at once on the replica that accepted it.
/// </summary>
public class HostCompositionTests
{
    private static async Task<List<string>> HostedServices(Action<WorkflowHostBuilder> compose)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        compose(services.AddWorkflowHost());
        await using ServiceProvider provider = services.BuildServiceProvider();
        // The background services only: the start-up check of the model node runs once and holds nothing.
        return
        [
            .. provider.GetServices<IHostedService>()
                .Where(service => service is not ModelNodeStartupCheck)
                .Select(service => service.GetType().Name)
        ];
    }

    [Fact]
    public async Task Every_background_service_runs_unless_switched_off()
        => (await HostedServices(host => host.AddBackgroundServices())).Should().BeEquivalentTo(
            nameof(DispatcherService), nameof(DrainService), nameof(ExpirySweeperService),
            nameof(DomainEventDispatcher), nameof(DomainEventWaitSweeper), nameof(RetentionService));

    [Fact]
    public async Task A_process_that_runs_instances_but_does_not_sweep__runs_the_dispatcher_and_its_drain_only()
        => (await HostedServices(host => host.AddBackgroundServices(selection =>
        {
            selection.None();
            selection.Dispatcher = true;
        }))).Should().BeEquivalentTo(nameof(DispatcherService), nameof(DrainService));

    [Fact]
    public async Task A_process_that_sweeps_but_does_not_run_instances__has_no_dispatcher()
        => (await HostedServices(host => host.AddBackgroundServices(selection => selection.Dispatcher = false)))
            .Should().NotContain([nameof(DispatcherService), nameof(DrainService)])
            .And.Contain([nameof(ExpirySweeperService), nameof(RetentionService)]);

    [Fact]
    public async Task With_everything_switched_off__nothing_runs_in_the_background()
        => (await HostedServices(host => host.AddBackgroundServices(selection => selection.None()))).Should().BeEmpty();

    [Fact]
    public async Task A_start_that_claims_immediately__runs_on_the_accepting_replica_without_a_dispatcher()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddWorkflowHost(configure: options => options.ReplicaId = "web-1").AddWorkflow(new OneStepWorkflow());
        await using ServiceProvider provider = services.BuildServiceProvider();
        IInstanceLauncher launcher = provider.GetRequiredService<IInstanceLauncher>();
        var context = JsonSerializer.SerializeToElement(new { value = "now" });

        StartResult claimed = await launcher.StartAsync("one-step", null,
            new StartInstanceRequest { Context = context, ClaimImmediately = true }, "t1", null, default);
        StartResult waiting = await launcher.StartAsync("one-step", null,
            new StartInstanceRequest { Context = context }, "t1", null, default);
        WorkflowInstance? done = await launcher.WaitForTerminalAsync(claimed.Instance!.InstanceId, TimeSpan.FromSeconds(10), default);

        claimed.Instance.Status.Should().NotBe(InstanceStatus.Pending, "the accepting replica claimed it before answering");
        done!.Status.Should().Be(InstanceStatus.Completed);
        (await provider.GetRequiredService<IInstanceStore>().GetAsync(waiting.Instance!.InstanceId, default))!
            .Status.Should().Be(InstanceStatus.Pending, "an ordinary start waits for a dispatcher, and this process runs none");
    }

    private sealed class OneStepWorkflow : IWorkflowDefinition<SampleContext, SampleResult>
    {
        public string Name => "one-step";
        public string Version => "1.0.0";

        public ValueTask<Workflow> BuildAsync(WorkflowBuildContext context, CancellationToken cancellationToken)
        {
            ExecutorBinding only = context.Node(new Only("only"));
            return new ValueTask<Workflow>(new WorkflowBuilder(only).WithOutputFrom(only).Build());
        }

        private sealed class Only(string id) : HostExecutor<SampleContext, SampleResult>(id)
        {
            protected override ValueTask<SampleResult> ExecuteCoreAsync(SampleContext input, IWorkflowContext context, CancellationToken cancellationToken)
                => ValueTask.FromResult(new SampleResult(input.Value));
        }
    }
}
