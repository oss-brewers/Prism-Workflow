namespace Prism.Workflows.Core;

public enum CheckpointCadence
{
    None,
    SuperStep,
    Manual
}

public enum JitterMode
{
    None,
    Full
}

public sealed class WorkflowHostOptions
{
    /// <summary>The configuration section the options bind from: the suite's key root.</summary>
    public const string SectionName = "Prism:Workflow";

    /// <summary>
    /// The section of Prism Flowline and Prism AI Workflow 1.0. Still read, for one major version,
    /// beneath <see cref="SectionName"/>, and each use logs a warning that names the new key.
    /// </summary>
    public const string LegacySectionName = "WorkflowHost";

    public string? ReplicaId { get; set; }
    public int MaxConcurrentInstances { get; set; } = 100;

    /// <summary>
    /// At most this many instances of one tenant running at once, across every replica: the claim
    /// leaves out a tenant at its limit, and its further instances wait. Null for no limit.
    /// </summary>
    public int? MaxConcurrentInstancesPerTenant { get; set; }
    public int ClaimBatchSize { get; set; } = 10;
    public Dictionary<string, int> PerWorkflowConcurrency { get; set; } = [];

    public LeaseOptions Lease { get; set; } = new();
    public DrainOptions Drain { get; set; } = new();
    public CheckpointOptions Checkpoint { get; set; } = new();
    public RetryOptions Retry { get; set; } = new();
    public ApprovalOptions Approvals { get; set; } = new();
    public SseOptions Sse { get; set; } = new();
    public RetentionOptions Retention { get; set; } = new();
    public LoggingOptions Logging { get; set; } = new();
    public DriftOptions Drift { get; set; } = new();
    public EgressOptions Egress { get; set; } = new();
    public RegistryOptions Registry { get; set; } = new();
}

public sealed class LeaseOptions
{
    public int DurationSeconds { get; set; } = 60;
    public int RenewalSeconds { get; set; } = 20;

    public TimeSpan Duration => TimeSpan.FromSeconds(DurationSeconds);
    public TimeSpan Renewal => TimeSpan.FromSeconds(RenewalSeconds);
}

public sealed class DrainOptions
{
    public int GraceSeconds { get; set; } = 45;
    public TimeSpan Grace => TimeSpan.FromSeconds(GraceSeconds);
}

public sealed class CheckpointOptions
{
    /// <summary>
    /// When the engine checkpoints. Only <see cref="CheckpointCadence.SuperStep"/> is supported: parking,
    /// resumption and the yield at a superstep boundary rely on a checkpoint per superstep, and the host
    /// refuses to start with any other value rather than silently ignoring it.
    /// </summary>
    public CheckpointCadence Cadence { get; set; } = CheckpointCadence.SuperStep;
    public int InlineThresholdBytes { get; set; } = 256 * 1024;
}

public sealed class RetryOptions
{
    public int MaxAttempts { get; set; } = 5;
    public double BackoffBaseSeconds { get; set; } = 2;
    public double BackoffCapSeconds { get; set; } = 300;
    public JitterMode Jitter { get; set; } = JitterMode.Full;
    public int MaxLifetimeHours { get; set; } = 24;

    public TimeSpan BackoffBase => TimeSpan.FromSeconds(BackoffBaseSeconds);
    public TimeSpan BackoffCap => TimeSpan.FromSeconds(BackoffCapSeconds);
    public TimeSpan MaxLifetime => TimeSpan.FromHours(MaxLifetimeHours);
}

public sealed class ApprovalOptions
{
    public int DefaultExpiryHours { get; set; } = 24;

    /// <summary>
    /// What an authenticated caller must hold — a role, a <c>permission</c> claim or a word of its
    /// <c>scope</c> claim — to decide an approval that names no assignee. Empty lets any caller who
    /// reaches the route decide one, as before this option existed.
    /// </summary>
    public string? ApproverPermission { get; set; } = "prism.workflow.approve";
    public int SweepIntervalSeconds { get; set; } = 30;
    public int PolicyCacheSeconds { get; set; } = 30;
}

public sealed class SseOptions
{
    /// <summary>How often an idle event stream writes a comment, so that proxies keep it open.</summary>
    public int HeartbeatSeconds { get; set; } = 15;

    /// <summary>Live streams one process serves for one instance; a further one is refused with 429.</summary>
    public int MaxSubscribersPerInstance { get; set; } = 50;
}

/// <summary>How long ended instances and audit entries are kept. Retention is off until a period is set.</summary>
public sealed class RetentionOptions
{
    /// <summary>Terminal instances that ended this many days ago are erased from every store. Null keeps them.</summary>
    public int? InstanceDays { get; set; }

    /// <summary>Audit entries older than this many days are deleted. Null keeps them.</summary>
    public int? AuditDays { get; set; }

    /// <summary>How often a cycle runs. One replica at a time runs it.</summary>
    public int IntervalHours { get; set; } = 24;

    public TimeSpan Interval => TimeSpan.FromHours(Math.Max(1, IntervalHours));

    /// <summary>True when at least one period is set.</summary>
    public bool IsEnabled => InstanceDays is not null || AuditDays is not null;
}

public sealed class LoggingOptions
{
    public double BodySampleRate { get; set; } = 0.10;
    public int MaxBodyBytes { get; set; } = 32 * 1024;
    public HashSet<string> BodyFieldAllowList { get; set; } = new(StringComparer.OrdinalIgnoreCase);
    public HashSet<string> HeaderDenyList { get; set; } = new(StringComparer.OrdinalIgnoreCase)
    {
        "Authorization", "Cookie", "Set-Cookie", "x-api-key", "Proxy-Authorization"
    };
}

/// <summary>
/// The model node's drift monitoring. Frozen (FL-6): no new feature, off by default, and removed in
/// the next major version with its baseline store. A deployment that wants a model's behaviour
/// governed uses an agent node of Prism-Agents.
/// </summary>
public sealed class DriftOptions
{
    /// <summary>Whether the drift middleware of <c>AddBuiltInMiddleware</c> records anything. Off by default.</summary>
    public bool Enabled { get; set; }

    public int BaselineWindowDays { get; set; } = 7;
    public int MinSamples { get; set; } = 200;
    public double EmbeddingSampleRate { get; set; } = 0.05;
    public int SustainedWindowMinutes { get; set; } = 15;
    public double SigmaThreshold { get; set; } = 3.0;
}

/// <summary>
/// Where HTTP nodes of workflow documents may call. The hosts listed here are allowed for every
/// document, in addition to those a node lists itself; <see cref="Enforce"/> switches the check off for
/// every document.
/// </summary>
public sealed class EgressOptions
{
    public List<string> AllowedHosts { get; set; } = [];
    public bool Enforce { get; set; } = true;
}
