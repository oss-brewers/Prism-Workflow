using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;

namespace Prism.Workflows.Testing;

/// <summary>What every store must do inside a <see cref="TenantScope"/>: show and change one tenant's records alone.</summary>
/// <remarks>
/// <para>
/// Store members are keyed by identifier and take no tenant; the scope is how a store learns which
/// tenant an operation acts for (FL-9). Each case seeds a record of tenant A and one of tenant B in the
/// system scope, then acts in A's scope: it must not read B's record, and an attempt to change it must
/// change nothing. Back in the system scope, B's record is as it was.
/// </para>
/// <para>
/// A write that would create a record of another tenant may throw or may store nothing; either keeps
/// the rule. What it may not do is store the record.
/// </para>
/// </remarks>
public sealed class TenancyStoreContract
{
    private readonly Func<StoreContractContext, ValueTask<ContractStores>> _create;

    public TenancyStoreContract(Func<StoreContractContext, ValueTask<ContractStores>> create)
    {
        ArgumentNullException.ThrowIfNull(create);
        _create = create;
        Cases = ContractCases.Discover(this);
    }

    public IReadOnlyList<ContractCase> Cases { get; }

    public Task Instances_of_another_tenant_are_invisible_and_unchangeable() =>
        Run(nameof(Instances_of_another_tenant_are_invisible_and_unchangeable), async (ctx, stores, a, b) =>
        {
            if (stores.Instances is not { } store)
            {
                return;
            }

            WorkflowInstance mine;
            WorkflowInstance theirs;
            using (System())
            {
                mine = await store.CreateAsync(ContractRecords.Instance(ctx, a) with { IdempotencyKey = ctx.NewId("key") }, default);
                theirs = await store.CreateAsync(ContractRecords.Instance(ctx, b) with { IdempotencyKey = ctx.NewId("key") }, default);
                ctx.OnDispose(async () =>
                {
                    using (System())
                    {
                        await store.UpdateAsync(mine.InstanceId, m => { m.Status = InstanceStatus.Cancelled; m.ClearLease = true; }, default);
                        await store.UpdateAsync(theirs.InstanceId, m => { m.Status = InstanceStatus.Cancelled; m.ClearLease = true; }, default);
                    }
                });
            }

            using (TenantScope.Begin(a))
            {
                Expect.NotNull(await store.GetAsync(mine.InstanceId, default), "a tenant reads its own instance");
                Expect.Null(await store.GetAsync(theirs.InstanceId, default), "a tenant does not read another tenant's instance");
                Expect.Null(await store.FindByIdempotencyKeyAsync(b, theirs.IdempotencyKey!, default),
                    "a tenant does not find another tenant's instance by its key");
                Expect.DoesNotContain((await store.QueryAsync(new InstanceQuery { Limit = 500 }, default)).Items.Select(i => i.InstanceId),
                    theirs.InstanceId, "a query with no tenant filter still returns no other tenant's instance");
                Expect.That(!await store.UpdateAsync(theirs.InstanceId, m => m.Status = InstanceStatus.Cancelled, default),
                    "a tenant cannot update another tenant's instance");
                Expect.That(!await store.TryTransitionAsync(theirs.InstanceId, InstanceStatus.Pending, InstanceStatus.Cancelled, null, default),
                    "a tenant cannot transition another tenant's instance");
                Expect.DoesNotContain((await store.ClaimAsync(ctx.NewId("replica"), 500, TimeSpan.FromMinutes(1), ctx.Clock.GetUtcNow(), default))
                    .Select(i => i.InstanceId), theirs.InstanceId, "a claim in a tenant's scope takes none of another tenant's instances");
                Expect.Equal(0, await store.DeleteForInstanceAsync(b, theirs.InstanceId, default), "a tenant cannot erase another tenant's instance");
                await RefusedAsync(() => store.CreateAsync(ContractRecords.Instance(ctx, b), default).AsTask());
            }

            using (System())
            {
                WorkflowInstance after = Expect.NotNull(await store.GetAsync(theirs.InstanceId, default), "the other tenant's instance is still there");
                Expect.Equal(InstanceStatus.Pending, after.Status, "and unchanged");
                Expect.Equal(0, (await store.QueryAsync(new InstanceQuery { TenantId = b, Limit = 500 }, default)).Items
                    .Count(i => i.InstanceId != theirs.InstanceId), "nothing was created for the other tenant from another tenant's scope");
            }
        });

    public Task Events_of_another_tenant_are_invisible() => Run(nameof(Events_of_another_tenant_are_invisible), async (ctx, stores, a, b) =>
    {
        if (stores.Events is not { } store)
        {
            return;
        }

        string theirs = ctx.NewId("inst");
        using (System())
        {
            await store.AppendAndAssignAsync([ContractRecords.Event(ctx, b, theirs)], default);
        }

        using (TenantScope.Begin(a))
        {
            Expect.Equal(0, (await store.QueryAsync(new EventQuery(theirs), default)).Total, "a tenant does not query another tenant's events");
            Expect.Equal(0L, await store.MaxSequenceAsync(theirs, default), "nor see their sequence");
            await foreach (EventEnvelope _ in store.ReadAsync(theirs, 0, default))
            {
                throw new StoreContractException("a tenant does not stream another tenant's events", "an event was read");
            }

            await RefusedAsync(() => store.AppendAndAssignAsync([ContractRecords.Event(ctx, b, theirs)], default).AsTask());
        }

        using (System())
        {
            Expect.Equal(1L, await store.MaxSequenceAsync(theirs, default), "no event was added to another tenant's instance");
        }
    });

    public Task Logs_of_another_tenant_are_invisible() => Run(nameof(Logs_of_another_tenant_are_invisible), async (ctx, stores, a, b) =>
    {
        if (stores.Logs is not { } store)
        {
            return;
        }

        string theirs = ctx.NewId("inst");
        using (System())
        {
            await store.AppendAsync(ContractRecords.Log(ctx, b, theirs), default);
        }

        using (TenantScope.Begin(a))
        {
            Expect.Equal(0, (await store.QueryAsync(theirs, null, null, 100, default)).Count, "a tenant does not read another tenant's log");
        }
    });

    public Task Approvals_of_another_tenant_are_invisible_and_undecidable() =>
        Run(nameof(Approvals_of_another_tenant_are_invisible_and_undecidable), async (ctx, stores, a, b) =>
        {
            if (stores.Approvals is not { } store)
            {
                return;
            }

            DateTimeOffset now = ctx.Clock.GetUtcNow();
            ApprovalRequest theirs = ContractRecords.Approval(ctx, b, ctx.NewId("inst"), now.AddMinutes(-1));
            using (System())
            {
                await store.CreateAsync(theirs, default);
                ctx.OnDispose(async () =>
                {
                    using (System())
                    {
                        await store.TrySetStateAsync(theirs.ApprovalId, ApprovalState.Cancelled, default);
                    }
                });
            }

            using (TenantScope.Begin(a))
            {
                Expect.Null(await store.GetAsync(theirs.ApprovalId, default), "a tenant does not read another tenant's approval");
                Expect.Equal(0, (await store.ListForInstanceAsync(theirs.InstanceId, default)).Count, "nor list it by instance");
                Expect.DoesNotContain((await store.QueryPendingAsync(null, null, 500, default)).Select(x => x.ApprovalId), theirs.ApprovalId,
                    "nor find it in the pending queue");
                Expect.DoesNotContain((await store.ClaimExpiredAsync(now, 500, default)).Select(x => x.ApprovalId), theirs.ApprovalId,
                    "nor claim it when it expires");
                Expect.That(!await store.TryRecordDecisionAsync(theirs.ApprovalId, ContractRecords.Vote(ctx, theirs, "mallory"), ApprovalState.Approved, default),
                    "a tenant cannot decide another tenant's approval");
                Expect.That(!await store.TrySetStateAsync(theirs.ApprovalId, ApprovalState.Rejected, default),
                    "nor change its state");
                await RefusedAsync(() => store.CreateAsync(ContractRecords.Approval(ctx, b, ctx.NewId("inst")), default).AsTask());
            }

            using (System())
            {
                ApprovalRequest after = Expect.NotNull(await store.GetAsync(theirs.ApprovalId, default), "the other tenant's approval is still there");
                Expect.Equal(ApprovalState.Pending, after.State, "and undecided");
                Expect.Equal(0, (await store.GetDecisionsAsync(theirs.ApprovalId, default)).Count, "with no vote recorded");
            }
        });

    public Task Requests_of_another_tenant_are_invisible_and_unanswerable() =>
        Run(nameof(Requests_of_another_tenant_are_invisible_and_unanswerable), async (ctx, stores, a, b) =>
        {
            if (stores.Requests is not { } store)
            {
                return;
            }

            ExternalRequestRecord theirs = ContractRecords.Request(ctx, b, ctx.NewId("inst"));
            using (System())
            {
                await store.AddAsync(theirs, default);
            }

            using (TenantScope.Begin(a))
            {
                Expect.Null(await store.GetAsync(theirs.InstanceId, theirs.RequestId, default), "a tenant does not read another tenant's request");
                Expect.Equal(0, (await store.ListForInstanceAsync(theirs.InstanceId, default)).Count, "nor list it");
                Expect.That(!await store.TryAnswerAsync(theirs.InstanceId, theirs.RequestId, "{}", "mallory", ctx.Clock.GetUtcNow(), default),
                    "a tenant cannot answer another tenant's request");
            }

            using (System())
            {
                Expect.Equal(ExternalRequestState.Pending, (await store.GetAsync(theirs.InstanceId, theirs.RequestId, default))?.State,
                    "the other tenant's request is still pending");
            }
        });

    public Task Gate_policies_of_another_tenant_are_invisible_and_host_policies_are_shared() =>
        Run(nameof(Gate_policies_of_another_tenant_are_invisible_and_host_policies_are_shared), async (ctx, stores, a, b) =>
        {
            if (stores.GatePolicies is not { } store)
            {
                return;
            }

            string workflow = ctx.NewId("wf");
            using (System())
            {
                await store.SetAsync(null, workflow, "1", "host-only", new ApprovalGate { Reason = "host" }, default);
                await store.SetAsync(b, workflow, "1", "pay", new ApprovalGate { Reason = "theirs" }, default);
            }

            using (TenantScope.Begin(a))
            {
                Expect.Equal("host", (await store.FindAsync(a, workflow, "1", "host-only", null, default))?.Reason,
                    "a host-wide policy applies in every tenant's scope");
                Expect.Equal(0, (await store.ListAsync(b, workflow, "1", default)).Count, "a tenant does not list another tenant's policies");
                Expect.That((await store.FindAsync(b, workflow, "1", "pay", null, default))?.Reason != "theirs",
                    "a tenant does not resolve another tenant's policy");
                Expect.That(!await store.RemoveAsync(b, workflow, "1", "pay", default), "nor remove it");
                await RefusedAsync(() => store.SetAsync(b, workflow, "1", "pay", new ApprovalGate { Reason = "forged" }, default).AsTask());
                await RefusedAsync(() => store.SetAsync(null, workflow, "1", "host-only", new ApprovalGate { Reason = "forged" }, default).AsTask());
            }

            using (System())
            {
                Expect.Equal("theirs", (await store.FindAsync(b, workflow, "1", "pay", null, default))?.Reason, "the other tenant's policy is unchanged");
                Expect.Equal("host", (await store.FindAsync(null, workflow, "1", "host-only", null, default))?.Reason,
                    "a tenant cannot overwrite a host-wide policy");
            }
        });

    public Task Audit_entries_of_another_tenant_are_invisible() =>
        Run(nameof(Audit_entries_of_another_tenant_are_invisible), async (ctx, stores, a, b) =>
        {
            if (stores.Audit is not { } store)
            {
                return;
            }

            string theirs = ctx.NewId("inst");
            using (System())
            {
                await store.WriteAsync(ContractRecords.AuditEntry(ctx, b, theirs), default);
            }

            using (TenantScope.Begin(a))
            {
                Expect.Equal(0, (await store.QueryAsync(theirs, 100, default)).Count, "a tenant does not read another tenant's audit entries");
                Expect.DoesNotContain((await store.QueryAsync(null, 1000, default)).Select(e => e.InstanceId), theirs,
                    "not even in an unfiltered query");
            }
        });

    public Task Audit_records_of_another_tenant_are_invisible() =>
        Run(nameof(Audit_records_of_another_tenant_are_invisible), async (ctx, stores, a, b) =>
        {
            if (stores.AuditRecords is not { } store)
            {
                return;
            }

            string workflow = ctx.NewId("wf");
            string theirs = ctx.NewId("inst");
            using (System())
            {
                await store.UpsertRootAsync(ContractRecords.AuditRoot(ctx, b, theirs, workflow), default);
                await store.AppendAsync(ContractRecords.AuditRecordEntry(ctx, b, theirs), default);
            }

            using (TenantScope.Begin(a))
            {
                Expect.Null(await store.GetAsync(theirs, default), "a tenant does not read another tenant's audit record");
                Expect.Equal(0, (await store.ListAsync(workflow, null, null, 100, default)).Count, "nor list it");
            }
        });

    public Task Blobs_of_another_tenant_are_invisible() => Run(nameof(Blobs_of_another_tenant_are_invisible), async (ctx, stores, a, b) =>
    {
        if (stores.Blobs is not { } store)
        {
            return;
        }

        string uri;
        using (TenantScope.Begin(b))
        {
            uri = await store.UploadAsync($"{ctx.NewId("inst")}/checkpoint.json", [7, 7, 7], default);
        }

        using (TenantScope.Begin(a))
        {
            await Expect.ThrowsAsync<KeyNotFoundException>(() => store.DownloadAsync(uri, default).AsTask(),
                "a tenant does not download another tenant's blob");
        }

        using (System())
        {
            Expect.Equal(3, (await store.DownloadAsync(uri, default)).Length, "the blob is there for the system scope");
        }
    });

    public Task Subscriptions_of_another_tenant_are_invisible() =>
        Run(nameof(Subscriptions_of_another_tenant_are_invisible), async (ctx, stores, a, b) =>
        {
            if (stores.Subscriptions is not { } store)
            {
                return;
            }

            DomainEventSubscription theirs = ContractRecords.Wait(ctx, b, ctx.NewId("inst"));
            using (System())
            {
                await store.RegisterAsync(theirs, default);
            }

            using (TenantScope.Begin(a))
            {
                Expect.Equal(0, (await store.QueryAsync(new DomainSubscriptionQuery { InstanceId = theirs.InstanceId }, default)).Count,
                    "a tenant does not query another tenant's subscriptions");
                Expect.Null(await store.FindWaitAsync(theirs.InstanceId!, theirs.ExecutorId!, default), "nor find its wait");
                Expect.That(!await store.TryDeliverAsync(theirs.SubscriptionId, new DomainEventMessage
                {
                    MessageId = ctx.NewId("msg"),
                    Topic = theirs.TopicFilter,
                    PayloadJson = "{}",
                    TenantId = b
                }, default), "nor deliver to it");
            }

            using (System())
            {
                Expect.That((await store.FindWaitAsync(theirs.InstanceId!, theirs.ExecutorId!, default))?.IsSatisfied == false,
                    "the other tenant's wait is still waiting");
            }
        });

    public Task Checkpoints_of_another_tenant_are_invisible() =>
        Run(nameof(Checkpoints_of_another_tenant_are_invisible), async (ctx, stores, a, b) =>
        {
            if (stores.Checkpoints is not { } store)
            {
                return;
            }

            string theirs = ctx.NewId("inst");
            using (TenantScope.Begin(b))
            {
                await store.CreateCheckpointAsync(theirs, ContractRecords.Checkpoint("theirs"));
            }

            using (TenantScope.Begin(a))
            {
                Expect.That(!(await store.RetrieveIndexAsync(theirs)).Any(), "a tenant does not list another tenant's checkpoints");
            }

            using (System())
            {
                Expect.That((await store.RetrieveIndexAsync(theirs)).Any(), "the checkpoints are there for the system scope");
            }
        });

    public Task Cache_entries_of_another_tenant_are_invisible() =>
        Run(nameof(Cache_entries_of_another_tenant_are_invisible), async (ctx, stores, a, b) =>
        {
            if (stores.Cache is not { } store)
            {
                return;
            }

            string key = ctx.NewId("key");
            using (TenantScope.Begin(b))
            {
                await store.SetAsync(key, "theirs", null, default);
            }

            using (TenantScope.Begin(a))
            {
                Expect.Null(await store.GetAsync<string>(key, default), "a tenant does not read another tenant's cache entry");
                Expect.That(!await store.RemoveAsync(key, default), "nor remove it");
            }

            using (TenantScope.Begin(b))
            {
                Expect.Equal("theirs", await store.GetAsync<string>(key, default), "the entry is still there for its tenant");
                await store.RemoveAsync(key, default);
            }
        });

    private Task Run(string name, Func<StoreContractContext, ContractStores, string, string, Task> body)
        => ContractRunner.RunAsync<ContractStores>(name, _create, (ctx, stores) => body(ctx, stores, ctx.Tenant, ctx.NewTenant()));

    private static IDisposable System() => TenantScope.BeginSystem("tenancy contract: seeding and checking");

    /// <summary>A write of another tenant's record: it may throw, or store nothing. The case checks the second afterwards.</summary>
    private static async Task RefusedAsync(Func<Task> write)
    {
        try
        {
            await write().ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not StoreContractException)
        {
            // Refused loudly, which keeps the rule.
        }
    }
}
