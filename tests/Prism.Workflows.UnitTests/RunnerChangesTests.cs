using System.Security.Claims;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Api;
using Prism.Workflows.Core;
using Prism.Workflows.Persistence;
using FluentAssertions;
using Microsoft.Agents.AI.Workflows;
using Xunit;

namespace Prism.Workflows.UnitTests;

/// <summary>
/// The runner changes of the plan: the yield at a superstep boundary (N8), the lifetime counted in
/// active time (N15), a rejection handed to the node (FLW-5), approvals a node raises itself (N12),
/// the look after the park (N13), and nodes that take no gate (N16).
/// </summary>
public sealed class RunnerChangesTests
{
    private static ClaimsPrincipal Approver(string id = "dave")
        => new(new ClaimsIdentity([new Claim(ClaimTypes.NameIdentifier, id), new Claim(ClaimTypes.Role, "prism.workflow.approve")], "test"));

    // ---- W6.1: yielding at a superstep boundary ---------------------------------------------------

    [Fact]
    public async Task A_node_that_asks_to_yield_parks_the_run_at_the_next_boundary_and_it_resumes_from_there()
    {
        var harness = new RunHarness();
        var counts = new Invocations();
        var definition = new ThreeSteps(counts, yieldAfterFirst: true);
        await harness.SeedAsync(definition, "y1");
        RunHarness.Replica replica = harness.NewReplica(definition);

        RunOutcome first = await replica.RunAsync("y1");

        first.Status.Should().Be(InstanceStatus.Dispatchable);
        counts.Of("first").Should().Be(1);
        counts.Of("second").Should().Be(0, "no further superstep starts once the run has yielded");
        WorkflowInstance parked = (await harness.Instances.GetAsync("y1", default))!;
        parked.Status.Should().Be(InstanceStatus.Dispatchable);
        parked.LeaseOwner.Should().BeNull();
        parked.LatestCheckpointId.Should().NotBeNull();
        (await harness.EventsAsync("y1")).Should().ContainSingle(e => e.EventType == WorkflowEventTypes.WorkflowYielded);

        definition.YieldAfterFirst = false;
        RunOutcome second = await harness.NewReplica(definition).RunAsync("y1");

        second.Status.Should().Be(InstanceStatus.Completed, second.TerminalReason);
        counts.Of("first").Should().Be(1, "the resume starts after the superstep it yielded at");
        counts.Of("second").Should().Be(1);
        counts.Of("third").Should().Be(1);
    }

    [Fact]
    public async Task A_yield_asked_from_outside_the_run_stops_it_at_the_boundary_as_the_drain_does()
    {
        var harness = new RunHarness();
        var counts = new Invocations();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var definition = new ThreeSteps(counts, holdFirst: release.Task);
        await harness.SeedAsync(definition, "y2");
        (WorkflowRunner runner, WorkflowInstance claimed) = await harness.NewReplica(definition).PrepareAsync("y2");

        Task<RunOutcome> running = runner.RunAsync(claimed, default);
        await WaitUntilAsync(() => counts.Of("first") == 1);
        runner.RequestYield();
        release.SetResult();

        RunOutcome outcome = await running.WaitAsync(TimeSpan.FromSeconds(10));

        outcome.Status.Should().Be(InstanceStatus.Dispatchable);
        counts.Of("second").Should().Be(0);
        (await harness.Instances.GetAsync("y2", default))!.Status.Should().Be(InstanceStatus.Dispatchable);
    }

    // ---- W6.2: the retry lifetime ------------------------------------------------------------------

    [Fact]
    public async Task An_instance_that_waited_days_for_an_approver_is_still_retried()
    {
        var harness = new RunHarness();
        var definition = new AlwaysFails();
        await harness.SeedAsync(definition, "l1");

        // Two days parked, a moment running.
        await harness.Instances.UpdateAsync("l1", m => m.Status = InstanceStatus.Running, default);
        harness.Clock.Advance(TimeSpan.FromMinutes(1));
        await harness.Instances.UpdateAsync("l1", m => m.Status = InstanceStatus.AwaitingApproval, default);
        harness.Clock.Advance(TimeSpan.FromDays(2));

        RunOutcome outcome = await harness.NewReplica(definition).RunAsync("l1");

        outcome.Status.Should().Be(InstanceStatus.RetryScheduled, "time parked does not count against the lifetime");
    }

    [Fact]
    public async Task An_instance_that_ran_past_its_own_lifetime_is_failed()
    {
        var harness = new RunHarness();
        var definition = new AlwaysFails();
        await harness.Instances.CreateAsync(new CreateInstanceRequest
        {
            InstanceId = "l2",
            TenantId = "t1",
            WorkflowName = definition.Name,
            WorkflowVersion = definition.Version,
            ContextJson = """{"value":"x"}""",
            MaxLifetime = TimeSpan.FromMinutes(5)
        }, default);

        await harness.Instances.UpdateAsync("l2", m => m.Status = InstanceStatus.Running, default);
        harness.Clock.Advance(TimeSpan.FromMinutes(10));
        await harness.Instances.UpdateAsync("l2", m => m.Status = InstanceStatus.Dispatchable, default);

        RunOutcome outcome = await harness.NewReplica(definition).RunAsync("l2");

        outcome.Status.Should().Be(InstanceStatus.Failed, "a start request's own lifetime applies");
    }

    // ---- W4.6: a rejection as an answer ------------------------------------------------------------

    [Fact]
    public async Task With_ReturnToNode_the_node_runs_with_the_rejection_and_the_instance_continues()
    {
        var harness = new RunHarness();
        var seen = new List<object>();
        var definition = new GatedNode(seen, RejectionAction.ReturnToNode);
        await harness.SeedAsync(definition, "r1");
        RunHarness.Replica replica = harness.NewReplica(definition);

        (await replica.RunAsync("r1")).Status.Should().Be(InstanceStatus.AwaitingApproval);
        ApprovalRequest approval = (await harness.Approvals.ListForInstanceAsync("r1", default)).Single();
        await replica.Approvals.ApplyDecisionAsync(approval.ApprovalId,
            new ApprovalDecisionInput { Decision = ApprovalOutcomeKind.Reject, Comment = "not this one" }, Approver(), "t1", default);

        RunOutcome outcome = await replica.RunAsync("r1");

        outcome.Status.Should().Be(InstanceStatus.Completed, outcome.TerminalReason);
        ApprovalOutcome received = seen.Should().ContainSingle().Which.Should().BeOfType<ApprovalOutcome>().Subject;
        received.Approved.Should().BeFalse();
        received.Reason.Should().Be("not this one");
        received.DeciderId.Should().Be("dave");
    }

    [Fact]
    public async Task By_default_a_rejection_still_dead_stops_the_instance()
    {
        var harness = new RunHarness();
        var definition = new GatedNode([], RejectionAction.DeadStop);
        await harness.SeedAsync(definition, "r2");
        RunHarness.Replica replica = harness.NewReplica(definition);

        await replica.RunAsync("r2");
        ApprovalRequest approval = (await harness.Approvals.ListForInstanceAsync("r2", default)).Single();
        await replica.Approvals.ApplyDecisionAsync(approval.ApprovalId,
            new ApprovalDecisionInput { Decision = ApprovalOutcomeKind.Reject }, Approver(), "t1", default);

        (await replica.RunAsync("r2")).Status.Should().Be(InstanceStatus.DeadStopped);
    }

    // ---- N12: an approval raised from inside a node ---------------------------------------------

    [Fact]
    public async Task A_node_that_asks_for_approval_parks_and_resumes_with_the_outcome_with_no_request_port()
    {
        var harness = new RunHarness();
        var outcomes = new List<ApprovalOutcome>();
        var definition = new AsksForApproval(outcomes);
        await harness.SeedAsync(definition, "n1");
        RunHarness.Replica replica = harness.NewReplica(definition);

        (await replica.RunAsync("n1")).Status.Should().Be(InstanceStatus.AwaitingApproval);
        (await harness.Instances.GetAsync("n1", default))!.Status.Should().Be(InstanceStatus.AwaitingApproval);
        ApprovalRequest approval = (await harness.Approvals.ListForInstanceAsync("n1", default)).Single();
        approval.ExecutorId.Should().Be("tool:refund");
        approval.RaisedByNode.Should().BeTrue();

        // A replay before the decision raises nothing new.
        await harness.Instances.UpdateAsync("n1", m => m.Status = InstanceStatus.Dispatchable, default);
        (await replica.RunAsync("n1")).Status.Should().Be(InstanceStatus.AwaitingApproval);
        (await harness.Approvals.ListForInstanceAsync("n1", default)).Should().ContainSingle();

        await replica.Approvals.ApplyDecisionAsync(approval.ApprovalId,
            new ApprovalDecisionInput { Decision = ApprovalOutcomeKind.Reject, Comment = "too much" }, Approver(), "t1", default);
        (await harness.Instances.GetAsync("n1", default))!.Status.Should().Be(InstanceStatus.Dispatchable,
            "the decision wakes the instance directly, without a second park on a request");

        RunOutcome outcome = await replica.RunAsync("n1");

        outcome.Status.Should().Be(InstanceStatus.Completed, "a rejection a node asked for is data, not a dead stop");
        outcomes.Should().ContainSingle().Which.Reason.Should().Be("too much");
        (await harness.EventsAsync("n1")).Should().NotContain(e => e.EventType == WorkflowEventTypes.RequestPending);
    }

    // ---- N13: a decision between the look for pending approvals and the park ---------------------

    [Fact]
    public async Task A_decision_that_lands_before_the_park_still_resumes_the_instance()
    {
        var harness = new RunHarness();
        var definition = new DecidesWhileRunning();
        await harness.SeedAsync(definition, "d1");
        RunHarness.Replica replica = harness.NewReplica(definition);
        definition.Coordinator = replica.Approvals;

        RunOutcome outcome = await replica.RunAsync("d1");

        outcome.Status.Should().Be(InstanceStatus.AwaitingApproval, "a run that halted on an approval never completes on that pass");
        (await harness.Instances.GetAsync("d1", default))!.Status.Should().Be(InstanceStatus.Dispatchable,
            "the runner looked again after parking and found nothing pending");

        RunOutcome resumed = await replica.RunAsync("d1");
        resumed.Status.Should().Be(InstanceStatus.Completed, "the node runs again, with the decision");
    }

    // ---- W6.3: a node that takes no gate ---------------------------------------------------------

    [Fact]
    public async Task A_tenant_policy_for_an_ungated_node_is_ignored_at_run_time()
    {
        var harness = new RunHarness();
        var counts = new Invocations();
        var definition = new UngatedTurn(counts);
        await harness.SeedAsync(definition, "u1");
        await harness.GatePolicies.SetAsync("t1", definition.Name, definition.Version, "turn",
            new ApprovalGate { Mode = ExecutionMode.RequireApproval }, default);

        RunOutcome outcome = await harness.NewReplica(definition).RunAsync("u1");

        outcome.Status.Should().Be(InstanceStatus.Completed);
        counts.Of("turn").Should().Be(1);
        (await harness.Approvals.ListForInstanceAsync("u1", default)).Should().BeEmpty();
    }

    [Fact]
    public async Task A_policy_for_an_ungated_node_is_refused_when_written_with_the_node_named()
    {
        var definition = new UngatedTurn(new Invocations());
        var service = new GateConfigurationService(new WorkflowRegistry([definition]), new WorkflowInspector(), new InMemoryGatePolicyStore());

        GateConfigResult result = await service.SetNodesAsync(definition.Name, definition.Version, "t1",
            new Dictionary<string, ExecutionPolicyDto> { ["turn"] = new("requireApproval") }, null, default);

        result.Kind.Should().Be(GateConfigResultKind.NotConfigurable);
        result.Detail.Should().Contain("'turn'").And.Contain("no gate");
    }

    // ---- W4.3: the floor of a locked gate ----------------------------------------------------------

    [Fact]
    public void A_locked_gate_lets_a_tenant_add_approvers_and_shorten_the_window_but_not_loosen_it()
    {
        var declared = new ApprovalGate
        {
            Mode = ExecutionMode.RequireApproval,
            Assignees = ["alice"],
            RequiredApprovers = 2,
            Expiry = TimeSpan.FromHours(8),
            OnExpiry = ExpiryAction.DeadStop,
            Locked = true
        };

        GatePolicyRules.Violations(declared, declared with { Assignees = ["alice", "bob"], Expiry = TimeSpan.FromHours(2) })
            .Should().BeEmpty();

        IReadOnlyList<string> loosened = GatePolicyRules.Violations(declared, declared with
        {
            Assignees = ["bob"],
            RequiredApprovers = 1,
            Expiry = TimeSpan.FromDays(2),
            OnExpiry = ExpiryAction.Escalate
        });

        loosened.Should().Contain(v => v.StartsWith("Assignees", StringComparison.Ordinal));
        loosened.Should().Contain(v => v.StartsWith("RequiredApprovers", StringComparison.Ordinal));
        loosened.Should().Contain(v => v.StartsWith("Expiry", StringComparison.Ordinal));
        loosened.Should().Contain(v => v.StartsWith("OnExpiry", StringComparison.Ordinal));

        ApprovalGate effective = GatePolicyRules.Reconcile(declared, declared with
        {
            Assignees = ["bob"], RequiredApprovers = 1, Expiry = TimeSpan.FromDays(2), OnExpiry = ExpiryAction.Escalate
        });

        effective.Assignees.Should().BeEquivalentTo(["alice", "bob"]);
        effective.RequiredApprovers.Should().Be(2);
        effective.Expiry.Should().Be(TimeSpan.FromHours(8));
        effective.OnExpiry.Should().Be(ExpiryAction.DeadStop);
    }

    // ---- workflows ------------------------------------------------------------------------------

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        for (int i = 0; i < 500 && !condition(); i++)
        {
            await Task.Delay(10);
        }

        condition().Should().BeTrue();
    }

    private sealed class ThreeSteps(Invocations counts, bool yieldAfterFirst = false, Task? holdFirst = null)
        : IWorkflowDefinition<SampleContext, SampleResult>
    {
        public string Name => "three-steps-yield";
        public string Version => "1.0.0";
        public bool YieldAfterFirst { get; set; } = yieldAfterFirst;

        public ValueTask<Workflow> BuildAsync(WorkflowBuildContext context, CancellationToken cancellationToken)
        {
            ExecutorBinding first = context.Node(new First(this, counts, holdFirst));
            ExecutorBinding second = context.Node(new CountedStep("second", counts));
            ExecutorBinding third = context.Node(new Last("third", counts));
            return new ValueTask<Workflow>(new WorkflowBuilder(first).AddEdge(first, second).AddEdge(second, third).WithOutputFrom(third).Build());
        }

        private sealed class First(ThreeSteps owner, Invocations counts, Task? hold) : HostExecutor<SampleContext, SampleContext>("first")
        {
            protected override async ValueTask<SampleContext> ExecuteCoreAsync(SampleContext input, IWorkflowContext context, CancellationToken cancellationToken)
            {
                counts.Add(Id);
                if (owner.YieldAfterFirst)
                {
                    Runtime.RequestYield?.Invoke();
                }

                if (hold is not null)
                {
                    await hold.WaitAsync(cancellationToken);
                }

                return input;
            }
        }
    }

    private sealed class Last(string id, Invocations counts) : HostExecutor<SampleContext, SampleResult>(id)
    {
        protected override ValueTask<SampleResult> ExecuteCoreAsync(SampleContext input, IWorkflowContext context, CancellationToken cancellationToken)
        {
            counts.Add(Id);
            return ValueTask.FromResult(new SampleResult(input.Value));
        }
    }

    private sealed class AlwaysFails : IWorkflowDefinition<SampleContext, SampleResult>
    {
        public string Name => "always-fails";
        public string Version => "1.0.0";

        public FailureDisposition Classify(WorkflowFailure failure) => FailureDisposition.Retry;

        public ValueTask<Workflow> BuildAsync(WorkflowBuildContext context, CancellationToken cancellationToken)
        {
            ExecutorBinding fails = context.Node(new Fails());
            return new ValueTask<Workflow>(new WorkflowBuilder(fails).WithOutputFrom(fails).Build());
        }

        private sealed class Fails() : HostExecutor<SampleContext, SampleResult>("fails")
        {
            protected override ValueTask<SampleResult> ExecuteCoreAsync(SampleContext input, IWorkflowContext context, CancellationToken cancellationToken)
                => throw new TimeoutException("the store is briefly unreachable");
        }
    }

    private sealed class GatedNode(List<object> seen, RejectionAction onRejection) : IWorkflowDefinition<SampleContext, SampleResult>
    {
        public string Name => "gated-node";
        public string Version => "1.0.0";

        public ValueTask<Workflow> BuildAsync(WorkflowBuildContext context, CancellationToken cancellationToken)
        {
            ExecutorBinding node = context.Node(new Sees(seen), gate => gate.Mode(ExecutionMode.RequireApproval).OnRejection(onRejection));
            return new ValueTask<Workflow>(new WorkflowBuilder(node).WithOutputFrom(node).Build());
        }

        private sealed class Sees(List<object> seen) : HostExecutor<object, SampleResult>("sees")
        {
            protected override ValueTask<SampleResult> ExecuteCoreAsync(object input, IWorkflowContext context, CancellationToken cancellationToken)
            {
                seen.Add(input);
                return ValueTask.FromResult(new SampleResult(input is ApprovalOutcome ? "rejected" : "ran"));
            }
        }
    }

    private sealed class AsksForApproval(List<ApprovalOutcome> outcomes) : IWorkflowDefinition<SampleContext, SampleResult>
    {
        public string Name => "asks-for-approval";
        public string Version => "1.0.0";

        public ValueTask<Workflow> BuildAsync(WorkflowBuildContext context, CancellationToken cancellationToken)
        {
            ExecutorBinding node = context.UngatedNode(new Turn(outcomes));
            return new ValueTask<Workflow>(new WorkflowBuilder(node).WithOutputFrom(node).Build());
        }

        private sealed class Turn(List<ApprovalOutcome> outcomes) : HostExecutor<SampleContext, SampleResult>("turn")
        {
            protected override async ValueTask<SampleResult> ExecuteCoreAsync(SampleContext input, IWorkflowContext context, CancellationToken cancellationToken)
            {
                ApprovalOutcome? outcome = await RequestApprovalAsync(
                    context, "tool:refund", new ApprovalGate { Reason = "Refund over the limit" }, new { amount = 900 }, "call-1", cancellationToken);
                if (outcome is null)
                {
                    return null!;   // parked; delivered again once the approval is settled
                }

                outcomes.Add(outcome);
                return new SampleResult(outcome.Approved ? "refunded" : "declined");
            }
        }
    }

    private sealed class DecidesWhileRunning : IWorkflowDefinition<SampleContext, SampleResult>
    {
        public string Name => "decides-while-running";
        public string Version => "1.0.0";
        public ApprovalCoordinator? Coordinator { get; set; }

        public ValueTask<Workflow> BuildAsync(WorkflowBuildContext context, CancellationToken cancellationToken)
        {
            ExecutorBinding node = context.UngatedNode(new Decider(this));
            return new ValueTask<Workflow>(new WorkflowBuilder(node).WithOutputFrom(node).Build());
        }

        private sealed class Decider(DecidesWhileRunning owner) : HostExecutor<SampleContext, SampleResult>("decider")
        {
            protected override async ValueTask<SampleResult> ExecuteCoreAsync(SampleContext input, IWorkflowContext context, CancellationToken cancellationToken)
            {
                ApprovalRequest raised = await Runtime.Approvals!.RaiseAsync(Runtime.InstanceId, "tool:x", new ApprovalGate(), null, 0,
                    new ApprovalRaiseOptions { IdempotencyKey = "k", RaisedByNode = true }, cancellationToken);
                if (raised.State != ApprovalState.Pending)
                {
                    return new SampleResult("done");
                }

                // An approver decides before the run has looked for pending approvals, as fast as a
                // decision can land: the decision finds the instance running and cannot wake it.
                await owner.Coordinator!.ApplyDecisionAsync(raised.ApprovalId,
                    new ApprovalDecisionInput { Decision = ApprovalOutcomeKind.Approve, DeciderIdOverride = "dave" }, null, "t1", cancellationToken);
                await context.RequestHaltAsync();
                return null!;
            }
        }
    }

    private sealed class UngatedTurn(Invocations counts) : IWorkflowDefinition<SampleContext, SampleResult>
    {
        public string Name => "ungated-turn";
        public string Version => "1.0.0";

        public ValueTask<Workflow> BuildAsync(WorkflowBuildContext context, CancellationToken cancellationToken)
        {
            ExecutorBinding turn = context.UngatedNode(new Last("turn", counts));
            return new ValueTask<Workflow>(new WorkflowBuilder(turn).WithOutputFrom(turn).Build());
        }
    }
}
