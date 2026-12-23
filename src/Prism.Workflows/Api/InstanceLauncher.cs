using System.Text.Json;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Core;

namespace Prism.Workflows.Api;

public enum StartResultKind
{
    Accepted,
    UnknownWorkflow,
    InvalidContext,
    Duplicate
}

public sealed record StartResult(
    StartResultKind Kind,
    WorkflowInstance? Instance = null,
    IReadOnlyDictionary<string, string[]>? Errors = null)
{
    public bool IsSuccess => Kind is StartResultKind.Accepted or StartResultKind.Duplicate;
}

public sealed record StartInstanceRequest
{
    public JsonElement? Context { get; init; }
    public string? CorrelationId { get; init; }
    public int? MaxAttempts { get; init; }

    /// <summary>
    /// The principal starting the instance; segregation of duties refuses them as an approver of it.
    /// Over HTTP this is the authenticated caller, whatever the body says.
    /// </summary>
    public string? InitiatorId { get; init; }

    /// <summary>
    /// How long the instance may spend running before a retryable failure becomes final. Null takes the
    /// host's <c>Retry:MaxLifetimeHours</c>. Time parked does not count.
    /// </summary>
    public TimeSpan? MaxLifetime { get; init; }

    /// <summary>
    /// Claims the new instance at once on the replica that accepted the start, rather than leaving it
    /// for the next poll of any replica's dispatcher. For interactive starts, whose first event a
    /// user is waiting for. Ignored for a duplicate start, and when this replica is draining or full:
    /// the instance then waits for a dispatcher like any other.
    /// </summary>
    public bool ClaimImmediately { get; init; }
}

public interface IInstanceLauncher
{
    Task<StartResult> StartAsync(
        string workflowName, string? version, StartInstanceRequest request,
        string tenantId, string? idempotencyKey, CancellationToken cancellationToken);

    Task<WorkflowInstance?> WaitForTerminalAsync(string instanceId, TimeSpan timeout, CancellationToken cancellationToken);
}

/// <summary>
/// Creates instances. The record is durable before any execution is dispatched, so an accepted start
/// can never be lost to a process crash.
/// </summary>
public sealed class InstanceLauncher : IInstanceLauncher
{
    private readonly IWorkflowRegistry _registry;
    private readonly IInstanceStore _instances;
    private readonly TimeProvider _clock;
    private readonly Dispatch.DispatcherService? _dispatcher;
    private readonly RetryOptions _retry;

    public InstanceLauncher(
        IWorkflowRegistry registry, IInstanceStore instances, TimeProvider? clock = null, Dispatch.DispatcherService? dispatcher = null,
        Microsoft.Extensions.Options.IOptions<WorkflowHostOptions>? options = null)
    {
        _registry = registry;
        _instances = instances;
        _clock = clock ?? TimeProvider.System;
        _dispatcher = dispatcher;
        _retry = options?.Value.Retry ?? new RetryOptions();
    }

    public async Task<StartResult> StartAsync(
        string workflowName, string? version, StartInstanceRequest request,
        string tenantId, string? idempotencyKey, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);

        // Resolved for the tenant starting it: another tenant's private workflow is unknown here,
        // indistinguishable from one that does not exist. A source that cannot answer throws, and
        // the start fails with nothing created.
        WorkflowDescriptor? descriptor = await _registry
            .ResolveAsync(workflowName, version, tenantId, cancellationToken).ConfigureAwait(false);
        if (descriptor is null)
        {
            return new StartResult(StartResultKind.UnknownWorkflow);
        }

        // Definitions may be shared, but an instance is somebody's work. Starting one "for all tenants"
        // would create a row no tenant-filtered query returns and every tenant could arguably see —
        // so it is refused rather than quietly owned by a tenant literally named "0".
        if (!Tenancy.CanOwnInstance(tenantId))
        {
            return new StartResult(StartResultKind.InvalidContext, Errors: new Dictionary<string, string[]>
            {
                ["tenantId"] = [$"'{Tenancy.AllTenants}' is the all-tenants scope and cannot own an instance."]
            });
        }

        if (request.MaxLifetime is { } lifetime && lifetime <= TimeSpan.Zero)
        {
            return new StartResult(StartResultKind.InvalidContext, Errors: new Dictionary<string, string[]>
            {
                ["maxLifetime"] = ["Must be positive."]
            });
        }

        // Everything the start writes belongs to the tenant starting it.
        using IDisposable scope = TenantScope.Begin(tenantId);

        ContextValidationResult validation = _registry.ValidateContext(descriptor, request.Context);
        if (!validation.IsValid)
        {
            // No instance row is created for an invalid context.
            return new StartResult(StartResultKind.InvalidContext, Errors: validation.Errors);
        }

        if (idempotencyKey is { Length: > 0 })
        {
            WorkflowInstance? existing = await _instances
                .FindByIdempotencyKeyAsync(tenantId, idempotencyKey, cancellationToken).ConfigureAwait(false);

            if (existing is not null)
            {
                return new StartResult(StartResultKind.Duplicate, existing);
            }
        }

        WorkflowInstance instance = await _instances.CreateAsync(new CreateInstanceRequest
        {
            InstanceId = IdGenerator.NewId(),
            TenantId = tenantId,
            WorkflowName = descriptor.Name,
            WorkflowVersion = descriptor.Version,
            ContextJson = request.Context?.GetRawText(),
            CorrelationId = request.CorrelationId,
            IdempotencyKey = idempotencyKey,
            MaxAttempts = request.MaxAttempts ?? _retry.MaxAttempts,
            InitiatorId = request.InitiatorId,
            MaxLifetime = request.MaxLifetime
        }, cancellationToken).ConfigureAwait(false);

        // The row is durable first, as for every start: a claim that fails or loses a race leaves an
        // ordinary pending instance for the dispatchers.
        if (request.ClaimImmediately && _dispatcher is not null
            && await _dispatcher.TryClaimAsync(instance.InstanceId, cancellationToken).ConfigureAwait(false))
        {
            instance = await _instances.GetAsync(instance.InstanceId, cancellationToken).ConfigureAwait(false) ?? instance;
        }

        return new StartResult(StartResultKind.Accepted, instance);
    }

    public async Task<WorkflowInstance?> WaitForTerminalAsync(
        string instanceId, TimeSpan timeout, CancellationToken cancellationToken)
    {
        DateTimeOffset deadline = _clock.GetUtcNow() + timeout;

        while (_clock.GetUtcNow() < deadline && !cancellationToken.IsCancellationRequested)
        {
            WorkflowInstance? instance = await _instances.GetAsync(instanceId, cancellationToken).ConfigureAwait(false);
            if (instance is not null && instance.Status.IsTerminal())
            {
                return instance;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(50), _clock, cancellationToken).ConfigureAwait(false);
        }

        return null;
    }
}

public static class PreferParser
{
    /// <summary>Parses <c>Prefer: wait=30</c>. Values are clamped by the caller to the hard cap.</summary>
    public static bool TryGetWait(string? prefer, out int seconds)
    {
        seconds = 0;
        if (string.IsNullOrWhiteSpace(prefer))
        {
            return false;
        }

        foreach (string token in prefer.Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries))
        {
            if (!token.StartsWith("wait=", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            if (int.TryParse(token["wait=".Length..], out int parsed) && parsed > 0)
            {
                seconds = parsed;
                return true;
            }
        }

        return false;
    }
}
