# Prism AI Workflow - RabbitMQ messaging adapter

The RabbitMQ messaging adapter for [Prism AI Workflow](https://github.com/oss-brewers/Prism-Workflow).

One call replaces the framework's in-process messaging adapter with a RabbitMQ topic exchange, for
domain events and control signals. Workflows in separate services can then publish and subscribe to each
other, and a control signal such as a cancellation reaches every replica.

Only messages published at `DeliveryScope.Distributed` cross the wire. Local ones keep the in-process
path, so registering the adapter widens what a publisher may do without changing what any existing
publisher does.

```bash
dotnet add package PrismAI.Workflow.Messaging.RabbitMQ
```

## Use

```csharp
using Prism.Workflows.Messaging.RabbitMQ;

builder.Services
    .AddWorkflowHost(builder.Configuration)
    .AddBackgroundServices();

builder.Services.AddRabbitMqMessaging("amqp://guest:guest@localhost:5672");
```

The adapter connects when it is first resolved, and a broker it cannot reach fails there instead of
leaving workflows that never trigger. A single service works without this package.

Caching is a separate choice: see `PrismAI.Workflow.Cache.Redis`.
