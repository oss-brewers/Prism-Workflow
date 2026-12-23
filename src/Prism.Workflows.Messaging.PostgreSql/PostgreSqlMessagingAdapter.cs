using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;
using Prism.Workflows.Abstractions;
using Prism.Workflows.Api;
using Prism.Workflows.Core;
using Prism.Workflows.Stores.PostgreSql;

namespace Prism.Workflows.Messaging.PostgreSql;

/// <summary>The messaging adapter over PostgreSQL: domain events and control signals across replicas.</summary>
public sealed class PostgreSqlMessagingAdapter(PostgreSqlDomainEventBroker broker, PostgreSqlControlChannel control) : IMessagingAdapter, IAsyncDisposable
{
    public string Technology => "PostgreSql";

    public bool IsDistributed => true;

    public IDomainEventBroker DomainEventBroker => broker;

    public IControlChannel ControlChannel => control;

    public ValueTask DisposeAsync() => broker.DisposeAsync();
}

/// <summary>The cache adapter over PostgreSQL: the cache table, and the live-event backplane over <c>NOTIFY</c>.</summary>
public sealed class PostgreSqlCacheAdapter(ICacheStore store, PostgreSqlNotificationBus bus) : ICacheAdapter
{
    public string Technology => "PostgreSql";

    public bool IsDistributed => true;

    public ICacheStore Store => store;

    public INotificationBus NotificationBackplane => bus;
}

/// <summary>Registers messaging over PostgreSQL.</summary>
public static class PostgreSqlMessagingServiceCollectionExtensions
{
    /// <summary>
    /// Replaces the messaging adapter (domain events and control signals) and the cache adapter's live-event
    /// backplane with the PostgreSQL ones, over the database <c>AddPostgreSqlStores</c> registered. After it a
    /// deployment of several replicas needs PostgreSQL and nothing else.
    /// </summary>
    public static WorkflowHostBuilder AddPostgreSqlMessaging(this WorkflowHostBuilder builder)
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.Services.AddPostgreSqlMessaging();
        return builder;
    }

    /// <inheritdoc cref="AddPostgreSqlMessaging(WorkflowHostBuilder)"/>
    public static IServiceCollection AddPostgreSqlMessaging(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        if (!services.Any(d => d.ServiceType == typeof(PostgreSqlWorkflowDatabase)))
        {
            throw new InvalidOperationException("AddPostgreSqlMessaging uses the database of the PostgreSQL stores: call AddPostgreSqlStores first.");
        }

        services.TryAddSingleton(sp => new PostgreSqlListener(
            sp.GetRequiredService<PostgreSqlWorkflowDatabase>(), sp.GetService<ILogger<PostgreSqlListener>>()));
        services.TryAddSingleton(sp => new PostgreSqlControlChannel(
            sp.GetRequiredService<PostgreSqlWorkflowDatabase>(), sp.GetRequiredService<PostgreSqlListener>(), sp.GetService<TimeProvider>()));
        services.TryAddSingleton(sp => new PostgreSqlNotificationBus(
            sp.GetRequiredService<PostgreSqlWorkflowDatabase>(), sp.GetRequiredService<IEventStore>(), sp.GetRequiredService<PostgreSqlListener>()));
        services.TryAddSingleton(sp => new PostgreSqlDomainEventBroker(
            sp.GetRequiredService<PostgreSqlWorkflowDatabase>(), sp.GetRequiredService<PostgreSqlListener>(), sp.GetService<ILoggerFactory>(),
            sp.GetService<TimeProvider>()));

        // Replace rather than TryAdd: naming PostgreSQL is a decision, as naming Redis or RabbitMQ is. The
        // listener starts once the components that handle its channels exist; blocking here at composition
        // is deliberate, so that a database that cannot be listened to fails start-up.
        services.RemoveAll<IMessagingAdapter>();
        services.AddSingleton<IMessagingAdapter>(sp =>
        {
            var adapter = new PostgreSqlMessagingAdapter(sp.GetRequiredService<PostgreSqlDomainEventBroker>(), sp.GetRequiredService<PostgreSqlControlChannel>());
            _ = sp.GetRequiredService<PostgreSqlNotificationBus>();
            sp.GetRequiredService<PostgreSqlListener>().StartAsync().GetAwaiter().GetResult();
            return adapter;
        });

        services.RemoveAll<ICacheAdapter>();
        services.AddSingleton<ICacheAdapter>(sp =>
        {
            var adapter = new PostgreSqlCacheAdapter(sp.GetRequiredService<ICacheStore>(), sp.GetRequiredService<PostgreSqlNotificationBus>());
            _ = sp.GetRequiredService<IMessagingAdapter>();   // starts the listener with every handler in place
            return adapter;
        });

        return services;
    }
}
