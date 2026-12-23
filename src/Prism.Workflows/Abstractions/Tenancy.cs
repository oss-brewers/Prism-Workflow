namespace Prism.Workflows.Abstractions;

/// <summary>
/// What is scoped to a tenant and what is not.
/// </summary>
/// <remarks>
/// <para>
/// <b>Registered workflow definitions are global.</b> A definition the host was composed with is
/// code: one registry, one set of versions, the same for everyone.
/// </para>
/// <para>
/// <b>A sourced definition may belong to one tenant.</b> An <see cref="IWorkflowDefinitionSource"/>
/// can mark what it returns as private through <see cref="ResolvedWorkflow.TenantId"/>. The registry
/// then holds it apart from the shared definition and from every other tenant's, never serves it to a
/// lookup made for another tenant — to that caller there is no such workflow — and carries the owner
/// on the descriptor. That is why every path that resolves a definition passes the tenant it acts for.
/// </para>
/// <para>
/// <b>Instances are tenant-scoped.</b> An instance is somebody's work, and every query path carries
/// the tenant filter. A cross-tenant read here is a security defect, not a bug (FR-4.7).
/// </para>
/// <para>
/// <b>Configuration sits between the two.</b> A gate policy may be written for one tenant, or for
/// all of them. <see cref="AllTenants"/> is how the second is said out loud.
/// </para>
/// </remarks>
public static class Tenancy
{
    /// <summary>
    /// The tenant that means "every tenant". Policy written at this scope applies wherever no more
    /// specific policy exists.
    /// </summary>
    /// <remarks>
    /// A sentinel rather than null, because null arrives by accident — an unset header, a missing
    /// claim, a forgotten parameter — and "I did not say" must not silently become "I meant
    /// everyone". <c>0</c> has to be typed.
    /// </remarks>
    public const string AllTenants = "0";

    /// <summary>The tenant assumed when a request names none.</summary>
    public const string Default = "default";

    /// <summary>
    /// Whether this identifies the all-tenants scope. Null and blank count, because the policy store
    /// has always used null for it and existing rows must keep resolving.
    /// </summary>
    public static bool IsAllTenants(string? tenantId)
        => string.IsNullOrWhiteSpace(tenantId) || string.Equals(tenantId, AllTenants, StringComparison.Ordinal);

    /// <summary>
    /// Collapses every spelling of the all-tenants scope to null, which is what the stores key on.
    /// </summary>
    /// <remarks>
    /// Normalising at the edge is what stops <c>0</c> becoming a tenant literally named "0" holding
    /// a policy nobody can find — the failure this constant exists to prevent.
    /// </remarks>
    public static string? Normalize(string? tenantId) => IsAllTenants(tenantId) ? null : tenantId;

    /// <summary>
    /// Whether this may own an instance. The all-tenants scope may not: an instance is somebody's
    /// work, and "everyone's" is not an owner.
    /// </summary>
    public static bool CanOwnInstance(string? tenantId) => !IsAllTenants(tenantId);
}

/// <summary>The tenant one operation acts for, or the declared system scope that spans tenants.</summary>
/// <param name="TenantId">The tenant, or null in the system scope.</param>
/// <param name="Reason">Why the system scope was entered, for diagnostics. Null for a tenant scope.</param>
public sealed record TenantScopeValue(string? TenantId, string? Reason)
{
    /// <summary>True in the system scope: the dispatcher's claim, the sweepers, retention and erasure of a tenant.</summary>
    public bool IsSystem => TenantId is null;
}

/// <summary>
/// The tenant of the operation in progress, carried as an ambient value through asynchronous calls.
/// </summary>
/// <remarks>
/// <para>
/// Store members are keyed by identifier and take no tenant, and changing every signature would break
/// every store a third party has written. The scope is how a store learns the tenant instead: the
/// launcher, the runner, the control and approval services, the HTTP boundary and the sweepers set it,
/// and a store that enforces isolation — the PostgreSQL stores, through row-level security — reads it.
/// </para>
/// <para>
/// Work that spans tenants by design, such as the dispatcher's claim, enters the <em>system</em> scope,
/// and says why. There is no implicit system scope: an operation that enters neither has no scope, and a
/// store that enforces isolation refuses it, so a missed path fails loudly in a test rather than
/// silently in production.
/// </para>
/// <para>
/// A scope is restored when the handle is disposed, and flows into tasks started inside it but never
/// back out of them, as <see cref="AsyncLocal{T}"/> does.
/// </para>
/// </remarks>
public static class TenantScope
{
    private static readonly AsyncLocal<TenantScopeValue?> CurrentValue = new();

    /// <summary>The scope of the operation in progress, or null outside one.</summary>
    public static TenantScopeValue? Current => CurrentValue.Value;

    /// <summary>The tenant of the operation in progress; null in the system scope or outside a scope.</summary>
    public static string? CurrentTenant => CurrentValue.Value?.TenantId;

    /// <summary>True when the operation in progress runs in the declared system scope.</summary>
    public static bool IsSystem => CurrentValue.Value?.IsSystem == true;

    /// <summary>Acts for <paramref name="tenantId"/> until the handle is disposed.</summary>
    /// <exception cref="ArgumentException">The tenant is blank or is the all-tenants scope, which owns nothing.</exception>
    public static IDisposable Begin(string tenantId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(tenantId);
        if (Tenancy.IsAllTenants(tenantId))
        {
            throw new ArgumentException(
                $"'{tenantId}' is the all-tenants scope, which no operation acts for. Use BeginSystem for work that spans tenants.",
                nameof(tenantId));
        }

        return Push(new TenantScopeValue(tenantId, null));
    }

    /// <summary>
    /// Enters the system scope, which spans tenants, until the handle is disposed. Say why: the reason
    /// appears in diagnostics, and a system scope with no stated purpose is the first thing a review
    /// should question.
    /// </summary>
    public static IDisposable BeginSystem(string reason)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);
        return Push(new TenantScopeValue(null, reason));
    }

    /// <summary>
    /// Acts for <paramref name="tenantId"/> when one is given, and otherwise leaves the scope as it is.
    /// For a path that already runs inside a scope and may narrow it to one tenant.
    /// </summary>
    public static IDisposable BeginIfTenant(string? tenantId)
        => string.IsNullOrWhiteSpace(tenantId) || Tenancy.IsAllTenants(tenantId) ? NoChange.Instance : Begin(tenantId);

    /// <summary>The tenant an operation on <paramref name="recordTenantId"/> may act on, or a refusal.</summary>
    /// <remarks>
    /// In the system scope, or outside any scope, every tenant passes: the scope narrows access, it
    /// does not grant it. In a tenant scope, only that tenant's records pass.
    /// </remarks>
    public static bool Permits(string? recordTenantId)
        => CurrentValue.Value is not { IsSystem: false } scope
           || string.Equals(scope.TenantId, recordTenantId, StringComparison.Ordinal);

    private static IDisposable Push(TenantScopeValue value)
    {
        TenantScopeValue? previous = CurrentValue.Value;
        CurrentValue.Value = value;
        return new Restore(previous);
    }

    private sealed class Restore(TenantScopeValue? previous) : IDisposable
    {
        private bool _disposed;

        public void Dispose()
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            CurrentValue.Value = previous;
        }
    }

    private sealed class NoChange : IDisposable
    {
        public static NoChange Instance { get; } = new();

        public void Dispose()
        {
        }
    }
}
