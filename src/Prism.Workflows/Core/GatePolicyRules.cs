using Prism.Workflows.Abstractions;

namespace Prism.Workflows.Core;

/// <summary>
/// Decides what a tenant-supplied gate may do to the gate the workflow author declared in code.
/// </summary>
/// <remarks>
/// An unlocked declaration is advisory: tenant configuration replaces it outright, in either
/// direction. A declaration marked <see cref="ApprovalGate.Locked"/> is the author's floor —
/// configuration may still tighten it, never loosen it. <see cref="Violations"/> is what the API
/// reports on a rejected write; <see cref="Reconcile"/> is the runtime's belt-and-braces equivalent,
/// so a policy written before a gate was locked (or through some other store client) still cannot
/// weaken it at execution time.
/// </remarks>
public static class GatePolicyRules
{
    /// <summary>Higher means more human oversight.</summary>
    private static int Enforcement(ExecutionMode mode) => mode switch
    {
        ExecutionMode.RequireApproval => 2,
        ExecutionMode.Conditional => 1,
        _ => 0
    };

    /// <summary>Higher is stricter: what an approval nobody decided does to the instance.</summary>
    private static int Strictness(ExpiryAction action) => action switch
    {
        ExpiryAction.DeadStop => 3,
        ExpiryAction.Reject => 2,
        ExpiryAction.Escalate => 1,
        _ => 0
    };

    /// <summary>Higher is stricter: a rejection that ends the instance over one the node may act on.</summary>
    private static int Strictness(RejectionAction action) => action == RejectionAction.DeadStop ? 1 : 0;

    /// <summary>The declared assignees the candidate leaves out. An empty candidate list means anyone, which leaves out everyone named.</summary>
    private static string[] Missing(IReadOnlyList<string> declared, IReadOnlyList<string> candidate)
        => [.. declared.Where(d => !candidate.Contains(d, StringComparer.OrdinalIgnoreCase))];

    private static IReadOnlyList<string> Union(IReadOnlyList<string> declared, IReadOnlyList<string> candidate)
        => declared.Count == 0
            ? candidate
            : [.. declared.Concat(candidate).Distinct(StringComparer.OrdinalIgnoreCase)];

    /// <summary>
    /// The ways <paramref name="candidate"/> weakens <paramref name="declared"/>, empty when it does
    /// not. Always empty for an unlocked declaration.
    /// </summary>
    public static IReadOnlyList<string> Violations(ApprovalGate declared, ApprovalGate candidate)
    {
        ArgumentNullException.ThrowIfNull(declared);
        ArgumentNullException.ThrowIfNull(candidate);

        if (!declared.Locked)
        {
            return [];
        }

        var violations = new List<string>();

        if (Enforcement(candidate.Mode) < Enforcement(declared.Mode))
        {
            violations.Add($"Mode cannot be weakened from '{declared.Mode}' to '{candidate.Mode}'.");
        }

        if (candidate.RequiredApprovers < declared.RequiredApprovers)
        {
            violations.Add(
                $"RequiredApprovers cannot be lowered below {declared.RequiredApprovers}.");
        }

        if (candidate.AllowModification && !declared.AllowModification)
        {
            violations.Add("AllowModification cannot be enabled.");
        }

        if (declared.RequireSegregationOfDuties && !candidate.RequireSegregationOfDuties)
        {
            violations.Add("RequireSegregationOfDuties cannot be disabled.");
        }

        if (candidate.OnExpiry == ExpiryAction.AutoApprove && declared.OnExpiry != ExpiryAction.AutoApprove)
        {
            violations.Add("OnExpiry cannot be set to AutoApprove.");
        }
        else if (Strictness(candidate.OnExpiry) < Strictness(declared.OnExpiry))
        {
            violations.Add($"OnExpiry cannot be weakened from '{declared.OnExpiry}' to '{candidate.OnExpiry}'.");
        }

        if (Missing(declared.Assignees, candidate.Assignees) is { Length: > 0 } removed)
        {
            violations.Add($"Assignees cannot drop {string.Join(", ", removed.Select(a => $"'{a}'"))}; approvers may only be added.");
        }

        if (Missing(declared.EscalationAssignees, candidate.EscalationAssignees) is { Length: > 0 } removedEscalation)
        {
            violations.Add($"EscalationAssignees cannot drop {string.Join(", ", removedEscalation.Select(a => $"'{a}'"))}.");
        }

        if (candidate.Expiry > declared.Expiry)
        {
            violations.Add($"Expiry cannot be lengthened beyond {declared.Expiry}; it may only be shortened.");
        }

        if (Strictness(candidate.OnRejection) < Strictness(declared.OnRejection))
        {
            violations.Add($"OnRejection cannot be weakened from '{declared.OnRejection}' to '{candidate.OnRejection}'.");
        }

        return violations;
    }

    /// <summary>
    /// The gate that actually runs: <paramref name="candidate"/> with every field that weakens a
    /// locked <paramref name="declared"/> pulled back to the declaration.
    /// </summary>
    public static ApprovalGate Reconcile(ApprovalGate declared, ApprovalGate candidate)
    {
        ArgumentNullException.ThrowIfNull(declared);
        ArgumentNullException.ThrowIfNull(candidate);

        if (!declared.Locked)
        {
            return candidate;
        }

        bool keepDeclaredMode = Enforcement(candidate.Mode) < Enforcement(declared.Mode);

        return candidate with
        {
            Mode = keepDeclaredMode ? declared.Mode : candidate.Mode,

            // The predicate only lives on the declaration, so a Conditional floor keeps its own.
            Predicate = keepDeclaredMode || candidate.Mode == ExecutionMode.Conditional
                ? declared.Predicate
                : candidate.Predicate,

            RequiredApprovers = Math.Max(candidate.RequiredApprovers, declared.RequiredApprovers),
            AllowModification = candidate.AllowModification && declared.AllowModification,
            RequireSegregationOfDuties = candidate.RequireSegregationOfDuties || declared.RequireSegregationOfDuties,
            OnExpiry = Strictness(candidate.OnExpiry) < Strictness(declared.OnExpiry)
                ? declared.OnExpiry
                : candidate.OnExpiry,

            // Assignees, quorum, expiry and the expiry action are a floor: a tenant can add approvers
            // and shorten the window, never remove an approver or lengthen it.
            Assignees = Union(declared.Assignees, candidate.Assignees),
            EscalationAssignees = Union(declared.EscalationAssignees, candidate.EscalationAssignees),
            Expiry = candidate.Expiry < declared.Expiry ? candidate.Expiry : declared.Expiry,
            EscalationWindow = (declared.EscalationWindow, candidate.EscalationWindow) switch
            {
                ({ } d, { } c) => c < d ? c : d,
                (var d, var c) => d ?? c
            },
            OnRejection = Strictness(candidate.OnRejection) < Strictness(declared.OnRejection)
                ? declared.OnRejection
                : candidate.OnRejection,
            Ungated = declared.Ungated,
            Locked = true
        };
    }
}
