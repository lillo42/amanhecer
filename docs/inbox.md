# Inbox (at-most-once processing)

The inbox deduplicates consumed messages: a message that was already processed successfully
is not dispatched again. Attach it to a subscription — or to a gateway, as the default for
all its subscriptions — through the fluent API on configurators that implement
`IInboxConfigurator` (RabbitMQ classic queues, Confluent Kafka, Dekaf, and in-memory).

Relational implementations live in `Amanhecer.Postgres`, `Amanhecer.MySql`,
`Amanhecer.SqlServer`, `Amanhecer.Sqlite`, `Amanhecer.Oracle` and `Amanhecer.Db2`.
Their fluent methods are respectively `UsePostgresInbox`, `UseMySqlInbox`,
`UseSqlServerInbox`, `UseSqliteInbox`, `UseOracleInbox` and `UseDb2Inbox`.
The in-memory implementation lives in `Amanhecer.InMemory`. See [Outbox](outbox.md)
for the publish side. Each relational package README documents its schema and database
version requirements.

## Attaching an inbox

```csharp
services.AddAmanhecer(a => a
    .UsingMessagingGateway(messaging => messaging.UsingRabbitMq(rabbit => rabbit
        .Subscriptions(subscriptions => subscriptions.AddSubscription(subscription => subscription
            .ToRoutingKey("greeting")
            .UsePostgresInbox("Host=localhost;Database=amanhecer;Username=postgres;Password=postgres"))))));
```

A gateway-level inbox applies to every subscription that does not declare one of its own:

```csharp
.UsingRabbitMq(rabbit => rabbit
    .UsePostgresInbox("Host=localhost;Database=amanhecer;Username=postgres;Password=postgres")
    .Subscriptions(subscriptions => subscriptions.AddSubscription(subscription => subscription
        .ToRoutingKey("greeting"))))
```

## Behaviour

- **Deduplication.** Every consumed message id is recorded with `ON CONFLICT DO NOTHING`:
  a redelivery inserts no row and is reported as `AlreadyProcess` instead of dispatching
  again. The same message consumed by two subscriptions deduplicates independently.
- **The entry commits with the handling.** The inbox joins the ambient transaction, so a
  failed or rolled-back handling releases the dedup claim and the message is processed
  again. At-most-once applies to *successfully completed* handlings.
- **The deduplication window is the retention period.** Deleting an entry erases the
  deduplication record: a message redelivered after its entry was cleaned up is processed
  again. Retain entries as long as redelivery is possible.

## Configuration

`InboxConfiguration` (set through the `configure` delegate of `UsePostgresInbox`):

| Option | Default | Meaning |
|---|---|---|
| `Mode` | `Simple` | `Simple` records the message id only; `Full` also stores the serialized message as JSONB. |
| `OnDuplicate` | `Skip` | What happens when an already-processed message arrives again (`Skip`, `Throw`). |
| `Cleanup` | `null` (disabled) | Retention deletion of processed entries: `DeleteBatchSize` (100), `DeleteBatchDelay` (1 minute), `RetentionPeriod` (1 day). |

When cleanup is enabled and the inbox is attached through the host (`AddAmanhecerHost`),
the `InboxCleanHostedService` runs the deletion in batches.

## In-memory inbox

`Amanhecer.InMemory` ships `UseInMemoryInbox()` with the same semantics, backed by a
concurrent dictionary — ideal for tests and broker-free deployments. It accepts a
`keyPrefix` (so two gateways deduplicate independently), an `entryLimit` safety net
(compacting the oldest entries once exceeded) and a `TimeProvider` for deterministic
retention in tests.

## The PostgreSQL store

The inbox is stored in one table in the configured schema (`public` by default) and table
(`amanhecer_inbox` by default):

- `id` uuid — the row's primary key
- `message_id` and `subscription_name`, unique constraint `(subscription_name, message_id)` —
  the constraint the deduplication arbitrates on
- `at` timestamptz — the processing instant, indexed for the cleanup batches
- `payload` jsonb — the serialized message, in `Full` mode only

### Provisioning

Create the table with the provisioner — at startup or in a migration, before the gateway
consumes. It is idempotent and safe to run on every startup, and creates a non-default
schema when configured:

```csharp
await new AmanhecerPostgresInboxProvisioner(inboxConfiguration).ProvisionAsync();
```

Or let the gateway provisioning prepare the store when the gateway is first used, with the
`provisionerStrategy` parameter of `UsePostgresInbox`:

- **`StoreProvisionerStrategy.AssumeExists`** (the default) — no data definition runs; the
  store must already exist (created by a migration or a DBA-run script).
- **`StoreProvisionerStrategy.ValidateIfExists`** — gateway start fails loudly when the
  table is missing, instead of the first consumed message failing.
- **`StoreProvisionerStrategy.CreateIfNotExists`** — the store is created when missing and
  left untouched when it exists; safe on every startup.

```csharp
.UsePostgresInbox("Host=localhost;Database=amanhecer;Username=postgres;Password=postgres",
    provisionerStrategy: StoreProvisionerStrategy.CreateIfNotExists)
```

### Running PostgreSQL locally

The repository ships a compose file matching the test defaults
(`Host=localhost;Database=amanhecer;Username=postgres;Password=postgres`):

```bash
podman compose -f docker-compose-postgres.yaml up -d
# or: docker compose -f docker-compose-postgres.yaml up -d
```
