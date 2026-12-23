using Prism.Gateway;
using Prism.Workflows.Messaging.RabbitMQ;
using Prism.Workflows.Cache.Redis;
using Prism.Workflows.Api;
using Prism.Workflows.Service.ControlPlane;
using Prism.Workflows.Stores.SqlServer;
using Prism.Workflows.Stores.PostgreSql;
using Prism.Workflows.Messaging.PostgreSql;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

namespace Prism.Workflows.Service;

public sealed class PrismServiceOptions
{
    /// <summary>When set, SQL Server replaces the framework's in-memory stores.</summary>
    public string? SqlServerConnectionString { get; set; }

    /// <summary>
    /// When set, Redis becomes the SSE backplane, so a subscriber can connect to any replica rather
    /// than only the one running the instance. Cache only — it carries no domain messages.
    /// </summary>
    public string? RedisConnectionString { get; set; }

    public bool EnsureDatabaseCreated { get; set; }

    public int RedisMaxStreamLength { get; set; } = 10_000;

    /// <summary>
    /// When set, RabbitMQ carries domain events between services. Unset leaves the framework's
    /// in-process broker in place, which is correct for a single-service deployment.
    /// </summary>
    public string? RabbitMqConnectionString { get; set; }

    /// <summary>
    /// The suite's database. When set, every store — audit records included — is PostgreSQL, and so is
    /// messaging unless Redis or RabbitMQ is configured: one database, one backup.
    /// </summary>
    public string? PostgreSqlConnectionString { get; set; }

    /// <summary>
    /// Applies the schema's migrations at start-up. For a development host or a single-process deployment;
    /// elsewhere the migrator runs as its own step, under the owner role.
    /// </summary>
    public bool PostgreSqlMigrateOnStart { get; set; }

    /// <summary>
    /// Whether to register Prism Gateway, with its OpenAI, Anthropic, OpenAI-compatible and Ollama providers,
    /// as the model node's client. Null: when the <c>Prism:Gateway</c> section is configured.
    /// </summary>
    public bool? UseGateway { get; set; }
}

/// <summary>
/// Composition root for the host: turns on the Prism.Workflows framework, then substitutes the concrete
/// infrastructure this deployment uses.
/// </summary>
/// <remarks>
/// Everything reusable — API endpoints, SSE, dispatcher, approvals, control plane — comes from the
/// <c>Prism.Workflows</c> library, and the environment-specific implementations (SQL Server, Redis,
/// RabbitMQ) from their adapter projects. This project contributes the wiring that selects them.
/// With no connection string configured
/// the host runs entirely on the library's in-memory defaults, which is what keeps local dev and the
/// integration tests dependency-free.
/// </remarks>
public static class PrismServiceCollectionExtensions
{
    public static WorkflowHostBuilder AddPrism(
        this IServiceCollection services,
        IConfiguration configuration,
        Action<PrismServiceOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);

        var options = new PrismServiceOptions
        {
            SqlServerConnectionString = configuration["Prism:SqlServer:ConnectionString"]
                ?? configuration.GetConnectionString("Prism"),
            RedisConnectionString = configuration["Prism:Redis:ConnectionString"],
            EnsureDatabaseCreated = configuration.GetValue("Prism:SqlServer:EnsureDatabaseCreated", false),
            RedisMaxStreamLength = configuration.GetValue("Prism:Redis:MaxStreamLength", 10_000),
            RabbitMqConnectionString = configuration["Prism:RabbitMq:ConnectionString"],
            PostgreSqlConnectionString = configuration["Prism:PostgreSql:ConnectionString"],
            PostgreSqlMigrateOnStart = configuration.GetValue("Prism:PostgreSql:MigrateOnStart", false)
        };
        configure?.Invoke(options);

        // 1. The framework, with its in-memory defaults.
        WorkflowHostBuilder host = services
            .AddWorkflowHost(configuration)
            .AddBuiltInMiddleware()
            .AddBackgroundServices();

        // The control plane is part of this deployable, not the framework.
        services.AddControlPlane();

        // 2. Concrete infrastructure, when configured, displacing those defaults.
        if (!string.IsNullOrWhiteSpace(options.PostgreSqlConnectionString))
        {
            if (!string.IsNullOrWhiteSpace(options.SqlServerConnectionString))
            {
                throw new InvalidOperationException(
                    "Both Prism:PostgreSql and Prism:SqlServer are configured. A host keeps its records in one database.");
            }

            // Registered first, so that it runs before the schema guard the stores register.
            if (options.PostgreSqlMigrateOnStart)
            {
                string migrateWith = options.PostgreSqlConnectionString;
                services.AddHostedService(_ => new PostgreSqlMigrateOnStart(migrateWith));
            }

            services.AddPostgreSqlStores(options.PostgreSqlConnectionString);

            if (string.IsNullOrWhiteSpace(options.RedisConnectionString) && string.IsNullOrWhiteSpace(options.RabbitMqConnectionString))
            {
                services.AddPostgreSqlMessaging();
            }
        }

        if (!string.IsNullOrWhiteSpace(options.SqlServerConnectionString))
        {
            services.AddSqlServerStores(options.SqlServerConnectionString, options.EnsureDatabaseCreated);
        }

        // Cache: the SSE backplane, so a subscriber can reach any replica. Unset leaves the
        // framework's in-memory bus, which is correct for a single replica.
        if (!string.IsNullOrWhiteSpace(options.RedisConnectionString))
        {
            services.AddRedisCache(options.RedisConnectionString, options.RedisMaxStreamLength);
        }

        // Messaging: domain events between services. Unset leaves the in-process broker, which is
        // correct for a single service. The two are independent — a deployment may want either,
        // both, or neither.
        if (!string.IsNullOrWhiteSpace(options.RabbitMqConnectionString))
        {
            services.AddRabbitMqMessaging(options.RabbitMqConnectionString);
        }

        // Models: the model node of a workflow document takes its client from Prism Gateway (FL-6). The
        // gateway reads its connections, models, routes and prices from Prism:Gateway; with the section
        // unset no gateway is registered, and a document with a model node stops the start with the fix.
        if (options.UseGateway ?? configuration.GetSection("Prism:Gateway").Exists())
        {
            services.AddPrismGateway(configuration)
                .AddOpenAI()
                .AddAnthropic()
                .AddModelProvider<Prism.Gateway.Providers.OpenAI.OpenAICompatibleModelProvider>()
                .AddOllama();
        }

        return host;
    }
}

/// <summary>Applies the PostgreSQL schema's migrations when the host starts.</summary>
internal sealed class PostgreSqlMigrateOnStart(string connectionString) : IHostedService
{
    public async Task StartAsync(CancellationToken cancellationToken)
        => await new WorkflowMigrator(connectionString).MigrateAsync(cancellationToken).ConfigureAwait(false);

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
