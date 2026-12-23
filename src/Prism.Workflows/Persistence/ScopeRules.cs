using Prism.Workflows.Abstractions;

namespace Prism.Workflows.Persistence;

/// <summary>
/// How the in-memory stores honour <see cref="TenantScope"/>, the same way the PostgreSQL stores'
/// row-level security does: in a tenant's scope a store shows and changes that tenant's records alone;
/// in the system scope, or outside any scope, every record.
/// </summary>
internal static class ScopeRules
{
    /// <summary>
    /// Refuses a write of a record that belongs to another tenant than the scope's. A record with no
    /// tenant is the host's, and a tenant's scope may not write it either.
    /// </summary>
    public static void RefuseForeign(string? recordTenantId, string what)
    {
        if (!TenantScope.Permits(recordTenantId))
        {
            throw new InvalidOperationException(
                $"A {what} of tenant '{recordTenantId ?? "(none)"}' cannot be written in the scope of tenant '{TenantScope.CurrentTenant}'.");
        }
    }

    /// <summary>Shared records — host-wide listeners, cache entries written outside a tenant — are visible in every scope.</summary>
    public static bool PermitsShared(string? recordTenantId) => recordTenantId is null || TenantScope.Permits(recordTenantId);
}
