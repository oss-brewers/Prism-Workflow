using Prism.Workflows.Core;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Prism.Workflows.Api;

/// <summary>
/// Configuration keys of the old roots that a deployment still sets: <c>WorkflowHost:*</c> and
/// <c>Prism:Llm:*</c>. They are read, for one major version, as aliases of the keys under
/// <c>Prism:Workflow:</c>, which win where both are set.
/// </summary>
public sealed class LegacyConfigurationKeys
{
    /// <summary>The model node's prices: the new key, and the old one it replaces.</summary>
    public const string PricingKey = "Prism:Workflow:Llm:Pricing";
    public const string LegacyPricingKey = "Prism:Llm:Pricing";

    public LegacyConfigurationKeys(IReadOnlyList<(string OldKey, string NewKey)> keys) => Keys = keys;

    /// <summary>Each old key in use, with the key that replaces it.</summary>
    public IReadOnlyList<(string OldKey, string NewKey)> Keys { get; }

    /// <summary>Every leaf key set under an old root, paired with its replacement.</summary>
    public static IReadOnlyList<(string OldKey, string NewKey)> Find(IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);

        var found = new List<(string, string)>();
        foreach (IConfigurationSection leaf in Leaves(configuration.GetSection(WorkflowHostOptions.LegacySectionName)))
        {
            found.Add((leaf.Path, WorkflowHostOptions.SectionName + leaf.Path[WorkflowHostOptions.LegacySectionName.Length..]));
        }

        foreach (IConfigurationSection leaf in Leaves(configuration.GetSection(LegacyPricingKey)))
        {
            found.Add((leaf.Path, PricingKey + leaf.Path[LegacyPricingKey.Length..]));
        }

        return found;
    }

    /// <summary>The section prices are read from: the new key when it is set, else the old one.</summary>
    public static IConfigurationSection? PricingSection(IConfiguration? configuration)
    {
        if (configuration is null)
        {
            return null;
        }

        IConfigurationSection current = configuration.GetSection(PricingKey);
        return current.Exists() ? current : configuration.GetSection(LegacyPricingKey);
    }

    private static IEnumerable<IConfigurationSection> Leaves(IConfigurationSection section)
    {
        foreach (IConfigurationSection child in section.GetChildren())
        {
            if (child.Value is not null)
            {
                yield return child;
            }

            foreach (IConfigurationSection leaf in Leaves(child))
            {
                yield return leaf;
            }
        }
    }
}

/// <summary>Logs one warning for each old configuration key in use, at start-up.</summary>
internal sealed class LegacyConfigurationReporter(LegacyConfigurationKeys keys, ILogger<LegacyConfigurationReporter> logger) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken)
    {
        foreach ((string oldKey, string newKey) in keys.Keys)
        {
            logger.LogWarning(
                "Configuration key '{OldKey}' is deprecated and will stop being read in the next major version. Use '{NewKey}'.",
                oldKey, newKey);
        }

        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
