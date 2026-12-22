# Outbox (at-least-once publishing)

The outbox records outgoing messages in the same transaction as the handling that produced
them, so a message is published if and only if the handling commits. Attach it to a
publication — or to a gateway, as the default for all its publications — through the fluent
API; every transport's configurators accept it.

The PostgreSQL implementation lives in the `Amanhecer.Postgres` package
([package README](../src/Amanhecer.Postgres/README.md)); the in-memory one in
`Amanhecer.InMemory`. See [Inbox](inbox.md) for the consume side.

## Attaching an outbox

```csharp
services.AddAmanhecer(a => a
    .UsingMessagingGateway(messaging => messaging.UsingRabbitMq(rabbit => rabbit
        .UsePostgresOutbox("Host=localhost;Database=amanhecer;Username=postgres;Password=postgres")
        .Publications(publications => publications.AddPublication(publication => publication
            .RoutingKey("greeting"))))));
```

A publication-level outbox overrides the gateway default for that publication alone.

## Depositing instead of posting

Instead of posting to the transport directly, the handler deposits the message:

```csharp
[RoutingKey("greeting")]
public record Greeting(string Name);

// in the handler, instead of dispatcher.PostAsync(...):
await dispatcher.DepositAsync(new Greeting("world"), context, cancellationToken);
```

The deposit resolves the publication for the routing key, maps the request through the
publication's message mapper and records the resulting message in the outbox under the
ambient transaction — or under a transaction the deposit begins and commits itself when
none flows. The entry becomes visible to the outbox publisher only when that transaction
commits, so a rolled-back handling never publishes.

## The publisher

A background publisher (`OutboxPublisherHostedService`, registered by `AddAmanhecerHost`)
drains the outbox: it claims a batch, posts it to the transport, and marks the entries
published. Two behaviours matter:

- **Claims are atomic.** The claim stamps the loaded entries invisible for the
  `VisibilityTimeout`, so concurrent publishers (several instances, several loops) never
  post the same message twice. A crashed publisher's claims lapse, and its messages are
  produced again — hence at-least-once: a publish may run twice, never zero times.
- **Producers that confirm publishes** (RabbitMQ publisher confirms, Kafka acks) mark the
  entry only on the broker's acknowledgement; the others are marked inline after the post.

## Configuration

`OutboxConfiguration` (set through the `configure` delegate of `UsePostgresOutbox`):

| Option | Default | Meaning |
|---|---|---|
| `VisibilityTimeout` | 1 minute | How long claimed entries stay invisible to other publishers before becoming eligible again. |
| `PollingDelay` | 10 ms | Delay between publish polls; also the back-off after a failed poll. |
| `PublishBatchSize` | 100 | Maximum messages claimed per poll. |
| `Cleanup` | `null` (disabled) | Retention deletion of published entries: `DeleteBatchSize` (100), `DeleteBatchDelay` (1 minute), `RetentionPeriod` (1 day). |

The outbox's deduplication window is the retention period as well: depositing the same
message id again after its entry was cleaned up publishes it again.

## In-memory outbox

`Amanhecer.InMemory` ships `UseInMemoryOutbox()` with the same semantics, backed by a
concurrent dictionary — ideal for tests and broker-free deployments. It accepts a
`keyPrefix` (so two gateways deduplicate independently), an `entryLimit` safety net and a
`TimeProvider` for deterministic retention in tests.

## The PostgreSQL store

The outbox is stored in one table in the configured schema (`public` by default) and table
(`amanhecer_outbox` by default):

- `message_id` and `publication_name`, primary key `(publication_name, message_id)` — the
  constraint the deposit deduplication arbitrates on
- `inserted_at` timestamptz — defaulting to the database's `clock_timestamp()`, indexed
  (partially, on never-claimed entries) for the claim's ordering
- `visible_timeout` timestamptz — the visibility claim stamped by the publisher
- `attempts` int — how often the entry was claimed
- `payload` jsonb — the serialized message

The claim runs as a single `UPDATE ... FOR UPDATE SKIP LOCKED`, so no lock table or
advisory locks are needed. The claim runs on the **database's clock** (`clock_timestamp()`,
not `now()`), so a long-running transaction does not hand rows over with a stale visibility
window.

### Provisioning

Create the table with the provisioner — at startup or in a migration, before the gateway
publishes. It is idempotent and safe to run on every startup, and creates a non-default
schema when configured:

```csharp
await new AmanhecerPostgresOutboxProvisioner(outboxConfiguration).ProvisionAsync();
```

Or let the gateway provisioning prepare the store when the gateway is first used, with the
`provisionerStrategy` parameter of `UsePostgresOutbox`:

- **`StoreProvisionerStrategy.AssumeExists`** (the default) — no data definition runs; the
  store must already exist (created by a migration or a DBA-run script).
- **`StoreProvisionerStrategy.ValidateIfExists`** — gateway start fails loudly when the
  table is missing, instead of the first deposited message failing.
- **`StoreProvisionerStrategy.CreateIfNotExists`** — the store is created when missing and
  left untouched when it exists; safe on every startup.

```csharp
.UsePostgresOutbox("Host=localhost;Database=amanhecer;Username=postgres;Password=postgres",
    provisionerStrategy: StoreProvisionerStrategy.CreateIfNotExists)
```

### Running PostgreSQL locally

The repository ships a compose file matching the test defaults
(`Host=localhost;Database=amanhecer;Username=postgres;Password=postgres`):

```bash
podman compose -f docker-compose-postgres.yaml up -d
# or: docker compose -f docker-compose-postgres.yaml up -d
```

## Caveats and limits

- **Message metadata is not persisted.** Metadata (the publication stamp, the resolved
  subscription) is process-local. A message loaded back from the store carries no
  publication metadata, so the outbox publisher marks it published inline instead of
  waiting for a broker confirmation.
- **Ordering is not guaranteed within a millisecond.** Claims order by the deposit
  instant; two entries deposited in the same instant are produced in arbitrary order.
- **Retention erases deduplication.** The outbox trades retention size for the length of
  the deposit deduplication window — size `Cleanup.RetentionPeriod` for how long your
  producers may retry a deposit.
