using System.Collections.Concurrent;
using Prism.Workflows.Abstractions;

namespace Prism.Workflows.Core;

/// <summary>
/// Caches gate policy lookups for a short time (<c>Approvals:PolicyCacheSeconds</c>), so that a run does
/// not read the policy store for every gated delivery. A write through this instance clears the cache;
/// a write on another replica is seen when the entry expires.
/// </summary>
public sealed class CachingGatePolicyStore : IGatePolicyStore
{
    private readonly IGatePolicyStore _inner;
    private readonly TimeSpan _lifetime;
    private readonly TimeProvider _clock;
    private readonly ConcurrentDictionary<string, (ApprovalGate? Gate, DateTimeOffset Until)> _found = new(StringComparer.OrdinalIgnoreCase);

    public CachingGatePolicyStore(IGatePolicyStore inner, TimeSpan lifetime, TimeProvider? clock = null)
    {
        _inner = inner ?? throw new ArgumentNullException(nameof(inner));
        _lifetime = lifetime;
        _clock = clock ?? TimeProvider.System;
    }

    public async ValueTask<ApprovalGate?> FindAsync(
        string? tenantId, string workflowName, string workflowVersion, string executorId, string? instanceId,
        CancellationToken cancellationToken)
    {
        string key = $"{tenantId}|{workflowName}|{workflowVersion}|{executorId}|{instanceId}";
        DateTimeOffset now = _clock.GetUtcNow();
        if (_found.TryGetValue(key, out (ApprovalGate? Gate, DateTimeOffset Until) hit) && hit.Until > now)
        {
            return hit.Gate;
        }

        ApprovalGate? gate = await _inner.FindAsync(tenantId, workflowName, workflowVersion, executorId, instanceId, cancellationToken)
            .ConfigureAwait(false);
        _found[key] = (gate, now + _lifetime);
        return gate;
    }

    public ValueTask<IReadOnlyDictionary<string, ApprovalGate>> ListAsync(
        string? tenantId, string workflowName, string workflowVersion, CancellationToken cancellationToken)
        => _inner.ListAsync(tenantId, workflowName, workflowVersion, cancellationToken);

    public async ValueTask SetAsync(
        string? tenantId, string workflowName, string workflowVersion, string executorId, ApprovalGate gate,
        CancellationToken cancellationToken)
    {
        await _inner.SetAsync(tenantId, workflowName, workflowVersion, executorId, gate, cancellationToken).ConfigureAwait(false);
        _found.Clear();
    }

    public async ValueTask<bool> RemoveAsync(
        string? tenantId, string workflowName, string workflowVersion, string executorId, CancellationToken cancellationToken)
    {
        bool removed = await _inner.RemoveAsync(tenantId, workflowName, workflowVersion, executorId, cancellationToken).ConfigureAwait(false);
        _found.Clear();
        return removed;
    }

    public async ValueTask SetInstanceOverrideAsync(string instanceId, string executorId, ApprovalGate gate, CancellationToken cancellationToken)
    {
        await _inner.SetInstanceOverrideAsync(instanceId, executorId, gate, cancellationToken).ConfigureAwait(false);
        _found.Clear();
    }

    public async ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
    {
        int removed = await _inner.DeleteForInstanceAsync(tenantId, instanceId, cancellationToken).ConfigureAwait(false);
        _found.Clear();
        return removed;
    }

    public async ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
    {
        int removed = await _inner.DeleteForTenantAsync(tenantId, cancellationToken).ConfigureAwait(false);
        _found.Clear();
        return removed;
    }
}
