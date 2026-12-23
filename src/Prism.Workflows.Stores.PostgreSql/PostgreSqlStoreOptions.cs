namespace Prism.Workflows.Stores.PostgreSql;

/// <summary>How the PostgreSQL stores reach their database.</summary>
public sealed class PostgreSqlStoreOptions
{
    /// <summary>The database whose schema <c>prism_workflow</c> the stores use.</summary>
    public string ConnectionString { get; set; } = string.Empty;

    /// <summary>
    /// The role every connection takes before it reads or writes, so that row-level security applies even
    /// when the login could bypass it. Null or empty takes none, which a login that is itself the
    /// application role wants.
    /// </summary>
    public string? ApplicationRole { get; set; } = PostgreSqlSchema.ApplicationRole;

    /// <summary>
    /// Refuse a store call made outside any <see cref="Abstractions.TenantScope"/>. On by default: a call
    /// path that forgot the scope fails loudly in a test, rather than reading nothing in production.
    /// </summary>
    public bool RequireTenantScope { get; set; } = true;

    /// <summary>Check the schema's version when the host starts, and refuse to start against one it does not support.</summary>
    public bool VerifySchemaOnStart { get; set; } = true;

    /// <summary>How long a sweeper's claim on an expired approval holds before another may take it.</summary>
    public TimeSpan ApprovalClaimWindow { get; set; } = TimeSpan.FromMinutes(5);
}
