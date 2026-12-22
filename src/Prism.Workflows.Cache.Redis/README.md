# Prism AI Workflow - Redis cache adapter

The Redis cache adapter for [Prism AI Workflow](https://github.com/oss-brewers/Prism-Workflow).

One call replaces the framework's in-memory cache adapter with Redis, and every cache-shaped capability
moves with it: the general cache, the Redis Streams event bus that backs server-sent events, the workflow
event broker and the cross-replica control channel. With it, a client can follow a run's events from a
replica that is not running it.

Nothing in Redis is a system of record. The durable event store stays the source of truth, so trimming a
stream or evicting a key loses nothing a reader cannot recover.

```bash
dotnet add package PrismAI.Workflow.Cache.Redis
```

## Use

```csharp
using Prism.Workflows.Cache.Redis;

builder.Services
    .AddWorkflowHost(builder.Configuration)
    .AddBackgroundServices();

builder.Services.AddRedisCache(
    "localhost:6379",
    maxStreamLength: 10_000,      // approximate entries kept per instance stream (MAXLEN ~)
    keyPrefix: "prism:cache:");   // so that one Redis can serve several applications
```

The adapter registers one `IConnectionMultiplexer` unless the host has registered its own. A single
replica works without this package; it is what several replicas need.

Messaging is a separate choice: see `PrismAI.Workflow.Messaging.RabbitMQ`.
