namespace Prism.Workflows.Stores.PostgreSql;

/// <summary>The names the schema, its roles and its session settings go by.</summary>
public static class PostgreSqlSchema
{
    /// <summary>The schema of every table.</summary>
    public const string Name = "prism_workflow";

    /// <summary>The role that owns the schema and its tables, and that the migrator acts as.</summary>
    public const string OwnerRole = "prism_workflow_owner";

    /// <summary>The role the stores act as: it may read and write rows, and change no schema.</summary>
    public const string ApplicationRole = "prism_workflow_app";

    /// <summary>The session setting that holds the tenant a connection acts for.</summary>
    public const string TenantSetting = "prism_workflow.tenant_id";

    /// <summary>The session setting that says a connection runs in the system scope.</summary>
    public const string ScopeSetting = "prism_workflow.scope";

    /// <summary>The value of <see cref="ScopeSetting"/> in the system scope.</summary>
    public const string SystemScope = "system";

    /// <summary>
    /// The schema version this package's stores are written for. The host refuses to start against
    /// a database at another version: older lacks what the stores use, newer may have moved it.
    /// </summary>
    public const int CurrentVersion = 3;

    /// <summary>Every table of the schema; each has row-level security enabled and forced.</summary>
    public static IReadOnlyList<string> Tables { get; } =
    [
        "instances", "events", "logs", "approvals", "approval_decisions", "requests", "gate_policies", "audit",
        "audit_records", "audit_record_entries", "subscriptions", "blobs", "checkpoints", "cache", "control_signals",
        "domain_messages", "domain_deliveries", "schema_info"
    ];
}
