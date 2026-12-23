using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;

namespace Prism.Workflows.Persistence;

/// <summary>
/// Request-port questions and answers held in process. Correct for one replica; a deployment with
/// several shares a durable implementation, as it shares its instance store.
/// </summary>
public sealed class InMemoryExternalRequestStore : IExternalRequestStore
{
    private readonly Dictionary<(string InstanceId, string RequestId), ExternalRequestRecord> _requests = [];
    private readonly Lock _sync = new();

    public ValueTask<ExternalRequestRecord> AddAsync(ExternalRequestRecord request, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        ScopeRules.RefuseForeign(request.TenantId, "request");

        lock (_sync)
        {
            // First raise wins: the engine raises the same request on every resume from a
            // checkpoint that holds it, and an answer already given must survive that.
            if (_requests.TryGetValue((request.InstanceId, request.RequestId), out ExternalRequestRecord? existing))
            {
                return ValueTask.FromResult(existing);
            }

            _requests[(request.InstanceId, request.RequestId)] = request;
            return ValueTask.FromResult(request);
        }
    }

    public ValueTask<ExternalRequestRecord?> GetAsync(string instanceId, string requestId, CancellationToken cancellationToken)
    {
        lock (_sync)
        {
            return ValueTask.FromResult(_requests.TryGetValue((instanceId, requestId), out ExternalRequestRecord? request)
                                        && TenantScope.Permits(request.TenantId) ? request : null);
        }
    }

    public ValueTask<IReadOnlyList<ExternalRequestRecord>> ListForInstanceAsync(string instanceId, CancellationToken cancellationToken)
    {
        lock (_sync)
        {
            return ValueTask.FromResult<IReadOnlyList<ExternalRequestRecord>>(
                [.. _requests.Values.Where(r => r.InstanceId == instanceId && TenantScope.Permits(r.TenantId)).OrderBy(r => r.CreatedAt)]);
        }
    }

    public ValueTask<bool> TryAnswerAsync(
        string instanceId, string requestId, string responseJson, string answeredBy, DateTimeOffset answeredAt,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(responseJson);

        lock (_sync)
        {
            if (!_requests.TryGetValue((instanceId, requestId), out ExternalRequestRecord? current)
                || current.State != ExternalRequestState.Pending
                || !TenantScope.Permits(current.TenantId))
            {
                return ValueTask.FromResult(false);
            }

            _requests[(instanceId, requestId)] = current with
            {
                State = ExternalRequestState.Answered,
                ResponseJson = responseJson,
                AnsweredBy = answeredBy,
                AnsweredAt = answeredAt
            };
            return ValueTask.FromResult(true);
        }
    }

    public ValueTask CancelForInstanceAsync(string instanceId, CancellationToken cancellationToken)
    {
        lock (_sync)
        {
            foreach (ExternalRequestRecord request in _requests.Values
                         .Where(r => r.InstanceId == instanceId && r.State == ExternalRequestState.Pending && TenantScope.Permits(r.TenantId)).ToArray())
            {
                _requests[(instanceId, request.RequestId)] = request with { State = ExternalRequestState.Cancelled };
            }
        }

        return ValueTask.CompletedTask;
    }

    public ValueTask<int> DeleteForInstanceAsync(string tenantId, string instanceId, CancellationToken cancellationToken)
        => ValueTask.FromResult(Delete(r => r.InstanceId == instanceId && string.Equals(r.TenantId, tenantId, StringComparison.Ordinal)));

    public ValueTask<int> DeleteForTenantAsync(string tenantId, CancellationToken cancellationToken)
        => ValueTask.FromResult(Delete(r => string.Equals(r.TenantId, tenantId, StringComparison.Ordinal)));

    private int Delete(Func<ExternalRequestRecord, bool> match)
    {
        lock (_sync)
        {
            ExternalRequestRecord[] doomed = [.. _requests.Values.Where(match).Where(r => TenantScope.Permits(r.TenantId))];
            foreach (ExternalRequestRecord request in doomed)
            {
                _requests.Remove((request.InstanceId, request.RequestId));
            }

            return doomed.Length;
        }
    }
}
