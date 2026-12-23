using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;

namespace Prism.Workflows.Testing;

/// <summary>What every store must do when the records of an instance, or of a whole tenant, are erased.</summary>
/// <remarks>
/// <para>
/// Erasure is how the suite offboards: <c>IInstanceEraser</c> calls <c>DeleteForInstanceAsync</c> on
/// every store, and <c>DeleteForTenantAsync</c> for a tenant. Each case seeds two instances of one
/// tenant and one of another, erases one instance, then the tenant, and checks that exactly those
/// records went and nothing of the other tenant did.
/// </para>
/// <para>
/// Erasing what is already gone removes nothing and does not fail: the eraser is run again after a
/// failure half-way, and a store that throws for a missing record would stop it there.
/// </para>
/// </remarks>
public sealed class ErasureStoreContract
{
    private readonly Func<StoreContractContext, ValueTask<ContractStores>> _create;

    public ErasureStoreContract(Func<StoreContractContext, ValueTask<ContractStores>> create)
    {
        ArgumentNullException.ThrowIfNull(create);
        _create = create;
        Cases = ContractCases.Discover(this);
    }

    public IReadOnlyList<ContractCase> Cases { get; }

    public Task Instances_are_erased_by_instance_and_by_tenant() => Run(nameof(Instances_are_erased_by_instance_and_by_tenant), (ctx, stores) =>
        stores.Instances is not { } store ? Task.CompletedTask : ThreeInstancesAsync(ctx, "instance row",
            async (tenant, instance) =>
            {
                ctx.OnDispose(async () => await store.UpdateAsync(instance, m => { m.Status = InstanceStatus.Cancelled; m.ClearLease = true; }, default));
                await store.CreateAsync(ContractRecords.Instance(ctx, tenant) with { InstanceId = instance, IdempotencyKey = $"key-{instance}" }, default);
            },
            async instance => await store.GetAsync(instance, default) is not null,
            (tenant, instance) => store.DeleteForInstanceAsync(tenant, instance, default),
            tenant => store.DeleteForTenantAsync(tenant, default)));

    public Task An_erased_instance_frees_its_idempotency_key() => Run(nameof(An_erased_instance_frees_its_idempotency_key), async (ctx, stores) =>
    {
        if (stores.Instances is not { } store)
        {
            return;
        }

        CreateInstanceRequest request = ContractRecords.Instance(ctx, ctx.Tenant) with { IdempotencyKey = ctx.NewId("key") };
        ctx.OnDispose(async () => await store.UpdateAsync(request.InstanceId, m => m.Status = InstanceStatus.Cancelled, default));
        await store.CreateAsync(request, default);
        await store.DeleteForInstanceAsync(ctx.Tenant, request.InstanceId, default);

        Expect.Null(await store.FindByIdempotencyKeyAsync(ctx.Tenant, request.IdempotencyKey!, default),
            "an erased instance is not found by its idempotency key");
    });

    public Task Events_are_erased_by_instance_and_by_tenant() => Run(nameof(Events_are_erased_by_instance_and_by_tenant), (ctx, stores) =>
        stores.Events is not { } store ? Task.CompletedTask : ThreeInstancesAsync(ctx, "events",
            async (tenant, instance) => await store.AppendAndAssignAsync(
                [ContractRecords.Event(ctx, tenant, instance), ContractRecords.Event(ctx, tenant, instance)], default),
            async instance => await store.MaxSequenceAsync(instance, default) > 0,
            (tenant, instance) => store.DeleteForInstanceAsync(tenant, instance, default),
            tenant => store.DeleteForTenantAsync(tenant, default)));

    public Task Logs_are_erased_by_instance_and_by_tenant() => Run(nameof(Logs_are_erased_by_instance_and_by_tenant), (ctx, stores) =>
        stores.Logs is not { } store ? Task.CompletedTask : ThreeInstancesAsync(ctx, "log entries",
            async (tenant, instance) => await store.AppendAsync(ContractRecords.Log(ctx, tenant, instance), default),
            async instance => (await store.QueryAsync(instance, null, null, 100, default)).Count > 0,
            (tenant, instance) => store.DeleteForInstanceAsync(tenant, instance, default),
            tenant => store.DeleteForTenantAsync(tenant, default)));

    public Task Approvals_and_their_votes_are_erased_by_instance_and_by_tenant() =>
        Run(nameof(Approvals_and_their_votes_are_erased_by_instance_and_by_tenant), async (ctx, stores) =>
        {
            if (stores.Approvals is not { } store)
            {
                return;
            }

            var approvals = new Dictionary<string, ApprovalRequest>(StringComparer.Ordinal);
            await ThreeInstancesAsync(ctx, "approvals",
                async (tenant, instance) =>
                {
                    ApprovalRequest approval = ContractRecords.Approval(ctx, tenant, instance) with { RequiredApprovers = 2 };
                    ctx.OnDispose(async () => await store.TrySetStateAsync(approval.ApprovalId, ApprovalState.Cancelled, default));
                    await store.CreateAsync(approval, default);
                    await store.TryRecordDecisionAsync(approval.ApprovalId, ContractRecords.Vote(ctx, approval, "alice"), null, default);
                    approvals[instance] = approval;
                },
                async instance => (await store.ListForInstanceAsync(instance, default)).Count > 0,
                (tenant, instance) => store.DeleteForInstanceAsync(tenant, instance, default),
                tenant => store.DeleteForTenantAsync(tenant, default));

            foreach (ApprovalRequest approval in approvals.Values.Where(a => a.TenantId == ctx.Tenant))
            {
                Expect.Equal(0, (await store.GetDecisionsAsync(approval.ApprovalId, default)).Count, "an erased approval's votes go with it");
            }
        });

    public Task Requests_are_erased_by_instance_and_by_tenant() => Run(nameof(Requests_are_erased_by_instance_and_by_tenant), (ctx, stores) =>
        stores.Requests is not { } store ? Task.CompletedTask : ThreeInstancesAsync(ctx, "requests",
            async (tenant, instance) => await store.AddAsync(ContractRecords.Request(ctx, tenant, instance), default),
            async instance => (await store.ListForInstanceAsync(instance, default)).Count > 0,
            (tenant, instance) => store.DeleteForInstanceAsync(tenant, instance, default),
            tenant => store.DeleteForTenantAsync(tenant, default)));

    public Task Audit_records_are_erased_by_instance_and_by_tenant() => Run(nameof(Audit_records_are_erased_by_instance_and_by_tenant), (ctx, stores) =>
    {
        if (stores.AuditRecords is not { } store)
        {
            return Task.CompletedTask;
        }

        string workflow = ctx.NewId("wf");
        return ThreeInstancesAsync(ctx, "audit records",
            async (tenant, instance) =>
            {
                await store.UpsertRootAsync(ContractRecords.AuditRoot(ctx, tenant, instance, workflow), default);
                await store.AppendAsync(ContractRecords.AuditRecordEntry(ctx, tenant, instance), default);
            },
            async instance => await store.GetAsync(instance, default) is not null,
            (tenant, instance) => store.DeleteForInstanceAsync(tenant, instance, default),
            tenant => store.DeleteForTenantAsync(tenant, default));
    });

    public Task Blobs_are_erased_by_instance_and_by_tenant() => Run(nameof(Blobs_are_erased_by_instance_and_by_tenant), (ctx, stores) =>
    {
        if (stores.Blobs is not { } store)
        {
            return Task.CompletedTask;
        }

        var uris = new Dictionary<string, string>(StringComparer.Ordinal);
        return ThreeInstancesAsync(ctx, "blobs",
            async (tenant, instance) =>
            {
                using (TenantScope.Begin(tenant))
                {
                    uris[instance] = await store.UploadAsync($"{instance}/checkpoint.json", [1, 2, 3], default);
                }
            },
            async instance =>
            {
                try
                {
                    return (await store.DownloadAsync(uris[instance], default)).Length > 0;
                }
                catch (KeyNotFoundException)
                {
                    return false;
                }
            },
            (tenant, instance) => store.DeleteForInstanceAsync(tenant, instance, default),
            tenant => store.DeleteForTenantAsync(tenant, default));
    });

    public Task Subscriptions_are_erased_by_instance_and_by_tenant() => Run(nameof(Subscriptions_are_erased_by_instance_and_by_tenant), (ctx, stores) =>
        stores.Subscriptions is not { } store ? Task.CompletedTask : ThreeInstancesAsync(ctx, "subscriptions",
            async (tenant, instance) => await store.RegisterAsync(ContractRecords.Wait(ctx, tenant, instance), default),
            async instance => (await store.QueryAsync(new DomainSubscriptionQuery { InstanceId = instance }, default)).Count > 0,
            (tenant, instance) => store.DeleteForInstanceAsync(tenant, instance, default),
            tenant => store.DeleteForTenantAsync(tenant, default)));

    public Task Checkpoints_are_erased_by_instance_and_by_tenant() => Run(nameof(Checkpoints_are_erased_by_instance_and_by_tenant), (ctx, stores) =>
    {
        if (stores.Checkpoints is not { } store || stores.CheckpointMaintenance is not { } maintenance)
        {
            return Task.CompletedTask;
        }

        return ThreeInstancesAsync(ctx, "checkpoints",
            async (tenant, instance) =>
            {
                using (TenantScope.Begin(tenant))
                {
                    var first = await store.CreateCheckpointAsync(instance, ContractRecords.Checkpoint("one"));
                    await store.CreateCheckpointAsync(instance, ContractRecords.Checkpoint("two"), first);
                }
            },
            async instance => (await store.RetrieveIndexAsync(instance)).Any(),
            (tenant, instance) => maintenance.DeleteForInstanceAsync(tenant, instance, default),
            tenant => maintenance.DeleteForTenantAsync(tenant, default));
    });

    public Task Gate_policies_of_a_tenant_and_overrides_of_an_instance_are_erased() =>
        Run(nameof(Gate_policies_of_a_tenant_and_overrides_of_an_instance_are_erased), async (ctx, stores) =>
        {
            if (stores.GatePolicies is not { } store)
            {
                return;
            }

            string workflow = ctx.NewId("wf");
            string other = ctx.NewTenant();
            string erased = ctx.NewId("inst");
            string kept = ctx.NewId("inst");
            ApprovalGate Gate(string reason) => new() { Mode = ExecutionMode.RequireApproval, Reason = reason };

            using (TenantScope.BeginSystem("contract: host-wide policy"))
            {
                await store.SetAsync(null, workflow, "1", "pay", Gate("host"), default);
            }

            using (TenantScope.Begin(ctx.Tenant))
            {
                await store.SetAsync(ctx.Tenant, workflow, "1", "pay", Gate("tenant"), default);
                await store.SetInstanceOverrideAsync(erased, "pay", Gate("override-erased"), default);
                await store.SetInstanceOverrideAsync(kept, "pay", Gate("override-kept"), default);
            }

            using (TenantScope.Begin(other))
            {
                await store.SetAsync(other, workflow, "1", "pay", Gate("other"), default);
            }

            Expect.That(await store.DeleteForInstanceAsync(ctx.Tenant, erased, default) > 0, "erasing an instance removes its overrides");
            Expect.Equal("tenant", (await store.FindAsync(ctx.Tenant, workflow, "1", "pay", erased, default))?.Reason,
                "with its override gone, the instance resolves to its tenant's policy");
            Expect.Equal("override-kept", (await store.FindAsync(ctx.Tenant, workflow, "1", "pay", kept, default))?.Reason,
                "another instance's override is kept");
            Expect.Equal(0, await store.DeleteForInstanceAsync(ctx.Tenant, erased, default), "erasing again removes nothing");

            Expect.That(await store.DeleteForTenantAsync(ctx.Tenant, default) > 0, "erasing a tenant removes its policies");
            Expect.Equal("host", (await store.FindAsync(ctx.Tenant, workflow, "1", "pay", kept, default))?.Reason,
                "an erased tenant's instances, overrides and policy gone, resolve to the host-wide policy");
            Expect.Equal("other", (await store.FindAsync(other, workflow, "1", "pay", null, default))?.Reason,
                "another tenant's policy is kept");
            Expect.That((await store.ListAsync(null, workflow, "1", default)).ContainsKey("pay"), "the host-wide policy is kept");
        });

    public Task Audit_entries_leave_by_tenant_and_by_age() => Run(nameof(Audit_entries_leave_by_tenant_and_by_age), async (ctx, stores) =>
    {
        if (stores.Audit is not { } store)
        {
            return;
        }

        string other = ctx.NewTenant();
        string mine = ctx.NewId("inst");
        string theirs = ctx.NewId("inst");
        DateTimeOffset now = ctx.Clock.GetUtcNow();

        await store.WriteAsync(ContractRecords.AuditEntry(ctx, ctx.Tenant, mine), default);
        await store.WriteAsync(ContractRecords.AuditEntry(ctx, other, theirs), default);
        await store.WriteAsync(ContractRecords.AuditEntry(ctx, other, theirs, now.AddYears(-30)), default);

        Expect.That(await store.DeleteForTenantAsync(ctx.Tenant, default) > 0, "erasing a tenant removes its audit entries");
        Expect.Equal(0, (await store.QueryAsync(mine, 100, default)).Count, "the erased tenant's entries are gone");
        Expect.Equal(2, (await store.QueryAsync(theirs, 100, default)).Count, "another tenant's entries are kept");

        Expect.That(await store.PurgeAsync(now.AddYears(-29), 1000, default) >= 1, "entries past their period are purged");
        IReadOnlyList<AuditEntry> left = await store.QueryAsync(theirs, 100, default);
        Expect.Equal(1, left.Count, "only the entry past the period is purged");
        Expect.Equal(now, left[0].OccurredAt, "the recent entry is the one kept");
    });

    public Task Cache_entries_leave_by_tenant() => Run(nameof(Cache_entries_leave_by_tenant), async (ctx, stores) =>
    {
        if (stores.Cache is not { } store)
        {
            return;
        }

        string other = ctx.NewTenant();
        string mineKey = ctx.NewId("key");
        string theirKey = ctx.NewId("key");

        using (TenantScope.Begin(ctx.Tenant))
        {
            await store.SetAsync(mineKey, "mine", null, default);
        }

        using (TenantScope.Begin(other))
        {
            await store.SetAsync(theirKey, "theirs", null, default);
        }

        Expect.That(await store.RemoveForTenantAsync(ctx.Tenant, default) >= 1, "removing a tenant's entries removes them");

        using (TenantScope.Begin(ctx.Tenant))
        {
            Expect.Null(await store.GetAsync<string>(mineKey, default), "the tenant's entry is gone");
        }

        using (TenantScope.Begin(other))
        {
            Expect.Equal("theirs", await store.GetAsync<string>(theirKey, default), "another tenant's entry is kept");
            await store.RemoveAsync(theirKey, default);
        }
    });

    private Task Run(string name, Func<StoreContractContext, ContractStores, Task> body)
        => ContractRunner.RunAsync(name, _create, body);

    /// <summary>Seeds X and Y of one tenant and Z of another; erases X, then the tenant; checks each step.</summary>
    private static async Task ThreeInstancesAsync(
        StoreContractContext ctx,
        string what,
        Func<string, string, Task> seed,
        Func<string, Task<bool>> exists,
        Func<string, string, ValueTask<int>> eraseInstance,
        Func<string, ValueTask<int>> eraseTenant)
    {
        string tenant = ctx.Tenant;
        string other = ctx.NewTenant();
        string x = ctx.NewId("inst");
        string y = ctx.NewId("inst");
        string z = ctx.NewId("inst");

        await seed(tenant, x);
        await seed(tenant, y);
        await seed(other, z);
        Expect.That(await exists(x) && await exists(y) && await exists(z), $"the seeded {what} can be read back");

        Expect.That(await eraseInstance(tenant, x) > 0, $"erasing an instance removes its {what}");
        Expect.That(!await exists(x), $"an erased instance's {what} are gone");
        Expect.That(await exists(y), $"another instance's {what} are kept");
        Expect.That(await exists(z), $"another tenant's {what} are kept");
        Expect.Equal(0, await eraseInstance(tenant, x), $"erasing an instance's {what} again removes nothing and does not fail");
        Expect.Equal(0, await eraseInstance(other, y), $"an instance is not erased under another tenant's name");
        Expect.That(await exists(y), $"{what} erased under the wrong tenant are kept");

        Expect.That(await eraseTenant(tenant) > 0, $"erasing a tenant removes its {what}");
        Expect.That(!await exists(y), $"an erased tenant's {what} are gone");
        Expect.That(await exists(z), $"another tenant's {what} survive a tenant's erasure");
        Expect.Equal(0, await eraseTenant(tenant), $"erasing a tenant's {what} again removes nothing and does not fail");

        await eraseTenant(other);
    }
}
