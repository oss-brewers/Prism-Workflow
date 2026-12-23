using Prism.Workflows.Abstractions;
using Prism.Workflows.Api;
using Prism.Workflows.Core;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Prism.Workflows.Dispatch;

/// <summary>
/// Deletes what is past its retention period, and only what it reports: terminal instances older than
/// <c>Retention:InstanceDays</c>, through <see cref="IInstanceEraser"/>, so that every store loses them
/// together; and audit entries older than <c>Retention:AuditDays</c>.
/// </summary>
/// <remarks>
/// <para>
/// Off until a deployment sets its periods: a period left unset deletes nothing of its kind.
/// </para>
/// <para>
/// Instances are read a page at a time and erased as they are read, so the next read finds the next
/// ones; an instance that could not be erased is stepped over rather than read again, which is what
/// lets a cycle end however many qualify. One replica at a time runs a cycle, under
/// <see cref="IHostMutex"/>.
/// </para>
/// </remarks>
public sealed class RetentionService : BackgroundService
{
    internal const string MutexName = "prism.workflow.retention";
    private const int PageSize = 100;

    private readonly IInstanceStore _instances;
    private readonly IAuditStore _audit;
    private readonly IInstanceEraser _eraser;
    private readonly IHostMutex _mutex;
    private readonly WorkflowHostOptions _options;
    private readonly ILogger<RetentionService> _logger;
    private readonly TimeProvider _clock;

    public RetentionService(
        IInstanceStore instances,
        IAuditStore audit,
        IInstanceEraser eraser,
        IHostMutex mutex,
        IOptions<WorkflowHostOptions> options,
        ILogger<RetentionService> logger,
        TimeProvider? clock = null)
    {
        _instances = instances;
        _audit = audit;
        _eraser = eraser;
        _mutex = mutex;
        _options = options.Value;
        _logger = logger;
        _clock = clock ?? TimeProvider.System;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!_options.Retention.IsEnabled)
        {
            _logger.LogInformation("Retention is off: no retention period is set.");
            return;
        }

        // Stagger the first run by 1–5 minutes to avoid thundering-herd on multi-replica startup.
        await Task.Delay(TimeSpan.FromSeconds(Random.Shared.Next(60, 300)), _clock, stoppingToken).ConfigureAwait(false);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await RunRetentionCycleAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Retention sweep failed; will retry next cycle.");
            }

            await Task.Delay(_options.Retention.Interval, _clock, stoppingToken).ConfigureAwait(false);
        }
    }

    /// <summary>One cycle. Returns what it deleted, or null when another replica is running one.</summary>
    internal async Task<RetentionCycleResult?> RunRetentionCycleAsync(CancellationToken cancellationToken)
    {
        await using IAsyncDisposable? held = await _mutex.TryAcquireAsync(MutexName, cancellationToken).ConfigureAwait(false);
        if (held is null)
        {
            _logger.LogDebug("Retention: another replica is running a cycle.");
            return null;
        }

        using IDisposable scope = TenantScope.BeginSystem("retention");
        DateTimeOffset now = _clock.GetUtcNow();

        int instancesPurged = _options.Retention.InstanceDays is { } instanceDays
            ? await PurgeTerminalInstancesAsync(now.AddDays(-instanceDays), cancellationToken).ConfigureAwait(false)
            : 0;

        int auditPurged = _options.Retention.AuditDays is { } auditDays
            ? await PurgeAuditAsync(now.AddDays(-auditDays), cancellationToken).ConfigureAwait(false)
            : 0;

        _logger.LogInformation(
            "Retention sweep complete: {Instances} instance(s) erased, {Audit} audit entry(ies) purged.",
            instancesPurged, auditPurged);

        return new RetentionCycleResult(instancesPurged, auditPurged);
    }

    private async Task<int> PurgeTerminalInstancesAsync(DateTimeOffset cutoff, CancellationToken cancellationToken)
    {
        int purged = 0;
        int skipped = 0;

        while (!cancellationToken.IsCancellationRequested)
        {
            Page<WorkflowInstance> page = await _instances.QueryAsync(new InstanceQuery
            {
                Statuses = [InstanceStatus.Completed, InstanceStatus.Failed, InstanceStatus.DeadStopped, InstanceStatus.Cancelled],
                CreatedBefore = cutoff,
                Limit = PageSize,
                Offset = skipped
            }, cancellationToken).ConfigureAwait(false);

            if (page.Items.Count == 0)
            {
                break;
            }

            foreach (WorkflowInstance instance in page.Items)
            {
                // Ended long enough ago, not merely created long ago.
                if ((instance.CompletedAt ?? instance.UpdatedAt) >= cutoff)
                {
                    skipped++;
                    continue;
                }

                ErasureResult result = await _eraser
                    .EraseInstanceAsync(instance.InstanceId, null, "system:retention", cancellationToken).ConfigureAwait(false);

                if (result.IsSuccess)
                {
                    purged++;
                }
                else
                {
                    skipped++;
                    _logger.LogWarning("Retention could not erase instance {InstanceId}: {Kind} {Detail}",
                        instance.InstanceId, result.Kind, result.Detail);
                }
            }

            if (page.Items.Count < PageSize)
            {
                break;
            }
        }

        return purged;
    }

    private async Task<int> PurgeAuditAsync(DateTimeOffset cutoff, CancellationToken cancellationToken)
    {
        int purged = 0;
        try
        {
            int batch;
            do
            {
                batch = await _audit.PurgeAsync(cutoff, 1000, cancellationToken).ConfigureAwait(false);
                purged += batch;
            }
            while (batch > 0 && !cancellationToken.IsCancellationRequested);
        }
        catch (NotSupportedException ex)
        {
            _logger.LogWarning(ex, "The audit store does not purge; audit retention is skipped.");
        }

        return purged;
    }
}

/// <summary>What one retention cycle deleted.</summary>
public sealed record RetentionCycleResult(int InstancesErased, int AuditEntriesPurged);
