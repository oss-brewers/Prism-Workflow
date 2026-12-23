using System.Text.Json;
using Microsoft.Agents.AI.Workflows.Checkpointing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Api;
using Prism.Workflows.Core;

namespace Prism.Workflows.Stores.PostgreSql;

/// <summary>Registers the PostgreSQL implementations of every store.</summary>
public static class PostgreSqlServiceCollectionExtensions
{
    /// <summary>
    /// Replaces every store of the host — the twelve store interfaces, the checkpoint store, its maintenance
    /// side and its describer — and the host mutex with the PostgreSQL ones, so that nothing is served from memory. The schema
    /// is created by <see cref="WorkflowMigrator"/>, never here; the host checks its version at start-up.
    /// </summary>
    public static WorkflowHostBuilder AddPostgreSqlStores(
        this WorkflowHostBuilder builder, string connectionString, Action<PostgreSqlStoreOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.AddPostgreSqlStores(connectionString, configure);
        return builder;
    }

    /// <inheritdoc cref="AddPostgreSqlStores(WorkflowHostBuilder, string, Action{PostgreSqlStoreOptions}?)"/>
    public static IServiceCollection AddPostgreSqlStores(
        this IServiceCollection services, string connectionString, Action<PostgreSqlStoreOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

        var options = new PostgreSqlStoreOptions { ConnectionString = connectionString };
        configure?.Invoke(options);

        services.TryAddSingleton(TimeProvider.System);
        services.RemoveAll<PostgreSqlWorkflowDatabase>();
        services.AddSingleton(_ => new PostgreSqlWorkflowDatabase(options));

        Replace<IInstanceStore>(services, sp => new PostgreSqlInstanceStore(Db(sp), Clock(sp)));
        Replace<IEventStore>(services, sp => new PostgreSqlEventStore(Db(sp)));
        Replace<ILogStore>(services, sp => new PostgreSqlLogStore(Db(sp)));
        Replace<IApprovalStore>(services, sp => new PostgreSqlApprovalStore(Db(sp)));
        Replace<IExternalRequestStore>(services, sp => new PostgreSqlExternalRequestStore(Db(sp)));
        Replace<IGatePolicyStore>(services, sp => new PostgreSqlGatePolicyStore(Db(sp)));
        Replace<IAuditStore>(services, sp => new PostgreSqlAuditStore(Db(sp)));
        Replace<IAuditRecordStore>(services, sp => new PostgreSqlAuditRecordStore(Db(sp)));
        Replace<IBlobStore>(services, sp => new PostgreSqlBlobStore(Db(sp), Clock(sp)));
        Replace<IDomainEventSubscriptionStore>(services, sp => new PostgreSqlSubscriptionStore(Db(sp)));
        Replace<ICacheStore>(services, sp => new PostgreSqlCacheStore(Db(sp), Clock(sp)));

        services.RemoveAll<PostgreSqlCheckpointStore>();
        services.AddSingleton(sp => new PostgreSqlCheckpointStore(Db(sp), Clock(sp)));
        Replace<ICheckpointStore<JsonElement>>(services, sp => sp.GetRequiredService<PostgreSqlCheckpointStore>());
        Replace<ICheckpointMaintenance>(services, sp => sp.GetRequiredService<PostgreSqlCheckpointStore>());
        Replace<ICheckpointDescriber>(services, sp => new PostgreSqlCheckpointDescriber(sp.GetRequiredService<PostgreSqlCheckpointStore>()));

        // One replica at a time for work such as retention, across every replica on the database.
        Replace<IHostMutex>(services, sp => new PostgreSqlHostMutex(Db(sp)));

        services.TryAddSingleton(sp => new PostgreSqlSchemaGuard(Db(sp)));
        if (options.VerifySchemaOnStart)
        {
            services.AddHostedService<PostgreSqlSchemaGuardService>();
        }

        return services;
    }

    /// <summary>The store interfaces <see cref="AddPostgreSqlStores(IServiceCollection, string, Action{PostgreSqlStoreOptions}?)"/> replaces.</summary>
    public static IReadOnlyList<Type> ReplacedServices { get; } =
    [
        typeof(IInstanceStore), typeof(IEventStore), typeof(ILogStore), typeof(IApprovalStore), typeof(IExternalRequestStore),
        typeof(IGatePolicyStore), typeof(IAuditStore), typeof(IAuditRecordStore), typeof(IBlobStore), typeof(IDomainEventSubscriptionStore),
        typeof(ICacheStore), typeof(ICheckpointStore<JsonElement>), typeof(ICheckpointMaintenance), typeof(ICheckpointDescriber),
        typeof(IHostMutex)
    ];

    private static PostgreSqlWorkflowDatabase Db(IServiceProvider services) => services.GetRequiredService<PostgreSqlWorkflowDatabase>();

    private static TimeProvider Clock(IServiceProvider services) => services.GetRequiredService<TimeProvider>();

    private static void Replace<TService>(IServiceCollection services, Func<IServiceProvider, TService> factory) where TService : class
    {
        services.RemoveAll<TService>();
        services.AddSingleton(factory);
    }
}
