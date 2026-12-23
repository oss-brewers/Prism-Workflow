using System.Security.Claims;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;
using Prism.Workflows.Persistence;
using FluentAssertions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace Prism.Workflows.UnitTests;

/// <summary>
/// Approvals raised from inside a node behave as gates do (plan FL-4): the initiator is recorded,
/// escalation reassigns, a raise is idempotent, a decision never leaves an instance parked, and a
/// decision for another tenant is refused and audited (FL-9).
/// </summary>
public sealed class ApprovalLifecycleTests
{
    private const string Approver = "prism.workflow.approve";

    private readonly FakeTimeProvider _clock = new(DateTimeOffset.Parse("2026-12-23T10:00:00Z"));
    private readonly InMemoryApprovalStore _approvals = new();
    private readonly InMemoryEventStore _events = new();
    private readonly InMemoryAuditStore _audit = new();
    private readonly InMemoryInstanceStore _instances;

    public ApprovalLifecycleTests() => _instances = new InMemoryInstanceStore(_clock);

    private ApprovalCoordinator Coordinator(IAuditStore? audit = null)
        => new(_approvals, _instances, new DirectNotificationSink(_events), new NotificationSequencer(), audit ?? _audit, _clock);

    private async Task SeedAsync(string id = "i1", string tenant = "t1", string? initiator = null, InstanceStatus status = InstanceStatus.AwaitingApproval)
    {
        await _instances.CreateAsync(TestFactory.CreateRequest(instanceId: id, tenant: tenant) with { InitiatorId = initiator }, default);
        await _instances.UpdateAsync(id, m => m.Status = status, default);
    }

    private static ClaimsPrincipal User(string id, bool approver = true)
    {
        var identity = new ClaimsIdentity([new Claim(ClaimTypes.NameIdentifier, id)], "test");
        if (approver)
        {
            identity.AddClaim(new Claim(ClaimTypes.Role, Approver));
        }

        return new ClaimsPrincipal(identity);
    }

    private static ApprovalDecisionInput Approve => new() { Decision = ApprovalOutcomeKind.Approve };

    // ---- W4.1: the initiator and segregation of duties ------------------------------------------

    [Fact]
    public async Task The_initiator_of_the_instance_is_recorded_on_its_approvals_and_refused_as_approver()
    {
        await SeedAsync(initiator: "carol");
        ApprovalCoordinator coordinator = Coordinator();
        ApprovalRequest approval = await coordinator.RaiseAsync("i1", "pay",
            new ApprovalGate { Mode = ExecutionMode.RequireApproval, RequireSegregationOfDuties = true }, null, 1, default);

        approval.InitiatorId.Should().Be("carol");

        DecisionResult byInitiator = await coordinator.ApplyDecisionAsync(approval.ApprovalId, Approve, User("carol"), "t1", default);
        byInitiator.Kind.Should().Be(DecisionResultKind.Forbidden);

        DecisionResult byAnother = await coordinator.ApplyDecisionAsync(approval.ApprovalId, Approve, User("dave"), "t1", default);
        byAnother.Kind.Should().Be(DecisionResultKind.Accepted);
    }

    [Fact]
    public async Task A_raise_may_name_its_own_initiator()
    {
        await SeedAsync(initiator: "carol");
        ApprovalRequest approval = await Coordinator().RaiseAsync("i1", "tool:refund", new ApprovalGate { RequireSegregationOfDuties = true },
            null, 1, new ApprovalRaiseOptions { InitiatorId = "erin" }, default);

        approval.InitiatorId.Should().Be("erin");
    }

    [Fact]
    public async Task An_instance_with_no_initiator_behaves_as_before()
    {
        await SeedAsync();
        ApprovalCoordinator coordinator = Coordinator();
        ApprovalRequest approval = await coordinator.RaiseAsync("i1", "pay",
            new ApprovalGate { Mode = ExecutionMode.RequireApproval, RequireSegregationOfDuties = true }, null, 1, default);

        (await coordinator.ApplyDecisionAsync(approval.ApprovalId, Approve, User("carol"), "t1", default))
            .Kind.Should().Be(DecisionResultKind.Accepted);
    }

    // ---- W4.2: escalation --------------------------------------------------------------------------

    [Fact]
    public async Task Escalation_hands_the_approval_to_the_escalation_assignees_and_extends_it_once()
    {
        await SeedAsync();
        ApprovalCoordinator coordinator = Coordinator();
        ApprovalRequest approval = await coordinator.RaiseAsync("i1", "pay", new ApprovalGate
        {
            Mode = ExecutionMode.RequireApproval,
            Assignees = ["alice"],
            Expiry = TimeSpan.FromHours(1),
            OnExpiry = ExpiryAction.Escalate,
            EscalationAssignees = ["bob"],
            EscalationWindow = TimeSpan.FromHours(4)
        }, null, 1, default);

        _clock.Advance(TimeSpan.FromHours(2));
        await coordinator.SweepExpiredAsync(default);

        ApprovalRequest escalated = (await _approvals.GetAsync(approval.ApprovalId, default))!;
        escalated.State.Should().Be(ApprovalState.Pending);
        escalated.Assignees.Should().BeEquivalentTo(["alice", "bob"], "the escalation assignees join, and the original ones still can decide");
        escalated.ExpiresAt.Should().Be(_clock.GetUtcNow().AddHours(4));

        (await _events.QueryAsync(new EventQuery("i1"), default)).Items
            .Should().ContainSingle(e => e.EventType == WorkflowEventTypes.ApprovalEscalated);
        (await _audit.QueryAsync("i1", 10, default)).Should().ContainSingle(e => e.Action == "approval.escalated");

        (await coordinator.ApplyDecisionAsync(approval.ApprovalId, Approve, User("bob"), "t1", default))
            .Kind.Should().Be(DecisionResultKind.Accepted, "an escalated approval reaches the people it names");
    }

    [Fact]
    public async Task A_second_expiry_applies_the_final_action()
    {
        await SeedAsync();
        ApprovalCoordinator coordinator = Coordinator();
        ApprovalRequest approval = await coordinator.RaiseAsync("i1", "pay", new ApprovalGate
        {
            Mode = ExecutionMode.RequireApproval,
            Expiry = TimeSpan.FromHours(1),
            OnExpiry = ExpiryAction.Escalate,
            EscalationAssignees = ["bob"]
        }, null, 1, default);

        _clock.Advance(TimeSpan.FromHours(2));
        await coordinator.SweepExpiredAsync(default);
        _clock.Advance(TimeSpan.FromHours(2));
        await coordinator.SweepExpiredAsync(default);

        (await _approvals.GetAsync(approval.ApprovalId, default))!.State.Should().Be(ApprovalState.Expired);
        (await _instances.GetAsync("i1", default))!.Status.Should().Be(InstanceStatus.DeadStopped);
    }

    // ---- W4.4: an idempotent raise ------------------------------------------------------------------

    [Fact]
    public async Task A_second_raise_with_the_same_key_returns_the_first_approval_and_announces_nothing()
    {
        await SeedAsync();
        ApprovalCoordinator coordinator = Coordinator();
        var options = new ApprovalRaiseOptions { IdempotencyKey = "call-7", RaisedByNode = true };

        ApprovalRequest first = await coordinator.RaiseAsync("i1", "tool:refund", new ApprovalGate(), null, 1, options, default);
        ApprovalRequest second = await coordinator.RaiseAsync("i1", "tool:refund", new ApprovalGate(), null, 2, options, default);

        second.ApprovalId.Should().Be(first.ApprovalId);
        (await _approvals.ListForInstanceAsync("i1", default)).Should().ContainSingle();
        (await _events.QueryAsync(new EventQuery("i1"), default)).Items
            .Count(e => e.EventType == WorkflowEventTypes.ApprovalRequested).Should().Be(1);
    }

    [Fact]
    public async Task Concurrent_raises_with_one_key_create_one_approval()
    {
        await SeedAsync();
        ApprovalCoordinator coordinator = Coordinator();
        var options = new ApprovalRaiseOptions { IdempotencyKey = "call-8" };

        ApprovalRequest[] raised = await Task.WhenAll(Enumerable.Range(0, 8).Select(_ =>
            coordinator.RaiseAsync("i1", "tool:refund", new ApprovalGate(), null, 1, options, default).AsTask()));

        raised.Select(a => a.ApprovalId).Distinct().Should().ContainSingle();
        (await _approvals.ListForInstanceAsync("i1", default)).Should().ContainSingle();
    }

    // ---- W4.5: park and wake ------------------------------------------------------------------------

    [Fact]
    public async Task A_decision_while_a_runner_holds_the_instance_leaves_its_lease_alone()
    {
        await SeedAsync(status: InstanceStatus.Running);
        await _instances.UpdateAsync("i1", m => { m.LeaseOwner = "replica-a"; m.LeaseExpiresAt = _clock.GetUtcNow().AddMinutes(1); }, default);
        ApprovalCoordinator coordinator = Coordinator();
        ApprovalRequest approval = await coordinator.RaiseAsync("i1", "pay", new ApprovalGate { Mode = ExecutionMode.RequireApproval }, null, 1, default);

        await coordinator.ApplyDecisionAsync(approval.ApprovalId, Approve, User("dave"), "t1", default);

        WorkflowInstance instance = (await _instances.GetAsync("i1", default))!;
        instance.Status.Should().Be(InstanceStatus.Running, "the runner that holds it parks it and looks again");
        instance.LeaseOwner.Should().Be("replica-a");
    }

    [Fact]
    public async Task An_audit_store_that_throws_leaves_no_instance_parked()
    {
        await SeedAsync();
        ApprovalCoordinator coordinator = Coordinator(new ThrowingAuditStore());
        ApprovalRequest approval = await coordinator.RaiseAsync("i1", "pay", new ApprovalGate { Mode = ExecutionMode.RequireApproval }, null, 1, default);

        DecisionResult result = await coordinator.ApplyDecisionAsync(approval.ApprovalId, Approve, User("dave"), "t1", default);

        result.Kind.Should().Be(DecisionResultKind.Accepted);
        (await _instances.GetAsync("i1", default))!.Status.Should().Be(InstanceStatus.Dispatchable);
    }

    [Fact]
    public async Task Several_approvals_of_one_step_wake_the_instance_once_after_the_last()
    {
        await SeedAsync();
        ApprovalCoordinator coordinator = Coordinator();
        ApprovalRequest a = await coordinator.RaiseAsync("i1", "tool:a", new ApprovalGate(), null, 1, new ApprovalRaiseOptions { IdempotencyKey = "a", RaisedByNode = true }, default);
        ApprovalRequest b = await coordinator.RaiseAsync("i1", "tool:b", new ApprovalGate(), null, 1, new ApprovalRaiseOptions { IdempotencyKey = "b", RaisedByNode = true }, default);

        await coordinator.ApplyDecisionAsync(a.ApprovalId, Approve, User("dave"), "t1", default);
        (await _instances.GetAsync("i1", default))!.Status.Should().Be(InstanceStatus.AwaitingApproval);

        await coordinator.ApplyDecisionAsync(b.ApprovalId, new ApprovalDecisionInput { Decision = ApprovalOutcomeKind.Reject, Comment = "no" }, User("dave"), "t1", default);
        (await _instances.GetAsync("i1", default))!.Status.Should().Be(InstanceStatus.Dispatchable);
    }

    [Fact]
    public async Task A_node_receives_a_rejection_as_its_outcome()
    {
        await SeedAsync();
        ApprovalCoordinator coordinator = Coordinator();
        ApprovalRequest approval = await coordinator.RaiseAsync("i1", "tool:refund", new ApprovalGate(), new { amount = 5 }, 1,
            new ApprovalRaiseOptions { IdempotencyKey = "r", RaisedByNode = true }, default);

        (await coordinator.GetOutcomeAsync(approval.ApprovalId, default)).Should().BeNull("it is still pending");

        await coordinator.ApplyDecisionAsync(approval.ApprovalId,
            new ApprovalDecisionInput { Decision = ApprovalOutcomeKind.Reject, Comment = "over budget" }, User("dave"), "t1", default);

        ApprovalOutcome outcome = (await coordinator.GetOutcomeAsync(approval.ApprovalId, default))!;
        outcome.Approved.Should().BeFalse();
        outcome.DeciderId.Should().Be("dave");
        outcome.Reason.Should().Be("over budget");
    }

    [Fact]
    public async Task The_expiry_of_an_approval_a_node_raised_never_dead_stops_the_instance()
    {
        await SeedAsync();
        ApprovalCoordinator coordinator = Coordinator();
        await coordinator.RaiseAsync("i1", "tool:refund", new ApprovalGate { Expiry = TimeSpan.FromMinutes(5) }, null, 1,
            new ApprovalRaiseOptions { IdempotencyKey = "e", RaisedByNode = true }, default);

        _clock.Advance(TimeSpan.FromMinutes(10));
        await coordinator.SweepExpiredAsync(default);

        (await _instances.GetAsync("i1", default))!.Status.Should().Be(InstanceStatus.Dispatchable,
            "the node receives the expiry as its outcome");
    }

    // ---- N3 / FL-9: who may decide --------------------------------------------------------------

    [Fact]
    public async Task An_approval_with_no_assignee_needs_the_approver_permission()
    {
        await SeedAsync();
        ApprovalCoordinator coordinator = Coordinator();
        ApprovalRequest approval = await coordinator.RaiseAsync("i1", "pay", new ApprovalGate { Mode = ExecutionMode.RequireApproval }, null, 1, default);

        DecisionResult refused = await coordinator.ApplyDecisionAsync(approval.ApprovalId, Approve, User("mallory", approver: false), "t1", default);

        refused.Kind.Should().Be(DecisionResultKind.Forbidden);
        (await _audit.QueryAsync("i1", 10, default)).Should().ContainSingle(e => e.Action == "approval.refused" && e.ActorId == "mallory");
    }

    [Fact]
    public async Task A_decision_for_another_tenant_reads_as_unknown_and_is_audited()
    {
        await SeedAsync(tenant: "t1");
        ApprovalCoordinator coordinator = Coordinator();
        ApprovalRequest approval = await coordinator.RaiseAsync("i1", "pay", new ApprovalGate { Mode = ExecutionMode.RequireApproval }, null, 1, default);

        DecisionResult other = await coordinator.ApplyDecisionAsync(approval.ApprovalId, Approve, User("dave"), "t2", default);
        DecisionResult unknown = await coordinator.ApplyDecisionAsync("apr_nope", Approve, User("dave"), "t2", default);

        other.Kind.Should().Be(DecisionResultKind.NotFound);
        other.Should().BeEquivalentTo(unknown, "another tenant's approval must not be told apart from one that does not exist");
        (await _approvals.GetAsync(approval.ApprovalId, default))!.State.Should().Be(ApprovalState.Pending);
        (await _audit.QueryAsync("i1", 10, default)).Should().ContainSingle(e => e.Action == "approval.refused");
    }

    private sealed class ThrowingAuditStore : IAuditStore
    {
        public ValueTask WriteAsync(AuditEntry entry, CancellationToken cancellationToken) => throw new InvalidOperationException("audit down");

        public ValueTask<IReadOnlyList<AuditEntry>> QueryAsync(string? instanceId, int limit, CancellationToken cancellationToken)
            => ValueTask.FromResult<IReadOnlyList<AuditEntry>>([]);
    }
}
