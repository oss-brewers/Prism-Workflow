# PrismAI.Workflow.Messaging.PostgreSql

Messaging for Prism AI Workflow over PostgreSQL alone, so that a deployment of several replicas needs no Redis and
no RabbitMQ.

```csharp
services.AddWorkflowHost(configuration)
        .AddPostgreSqlStores(connectionString)
        .AddPostgreSqlMessaging();
```

- **Control channel.** A cancel or a suspend is a `NOTIFY` and a row in `control_signals`. The replica running the
  instance acts on the notification; a replica that was not listening finds the row when it next subscribes to the
  instance, which it does when it claims it.
- **Live events.** A durable event's notification carries its instance and sequence, and the subscriber reads the
  event from the event store; a transient event (`llm.delta`, `agent.update`) carries its payload, split in chunks
  below the 8000-byte limit of a notification. A subscriber that sees a gap reads the missing events from the store.
  A slow subscriber falls behind and catches up from the store; it never blocks the listener.
- **Domain events.** A distributed message is kept in `domain_messages` and announced by `NOTIFY`; a consumer group's
  delivery is claimed with a row, so exactly one replica handles it. Replay and dead letters are supported. Local
  messages never leave the process.
- **Connections.** One dedicated listening connection for each process, re-established with backoff, with a
  catch-up read after each reconnection. It needs a direct connection: a pooler in transaction mode drops `LISTEN`.
