# Outbox (at-least-once publishing)

The outbox records outgoing messages in the same transaction as the handling that produced
them: a committed handling leaves an entry for the background publisher, while a rolled-back
handling leaves none. Delivery is at least once while the entry remains in the store, and
duplicates are possible. Attach the outbox to a publication — or to a gateway, as the default
for all its publications — through the fluent API on configurators that implement
`IOutboxConfigurator` (RabbitMQ classic queues, Confluent Kafka, Dekaf, and in-memory).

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
drains the outbox: it claims a batch, posts the batch entries concurrently to the transport,
and marks the entries published. `PublishBatchSize` therefore also bounds how many entries a
single outbox loop can have in flight. Two behaviours matter:

- **Claims are atomic.** The claim stamps the loaded entries invisible for the
  `VisibilityTimeout`, so concurrent publishers (several instances, several loops) do not
  claim the same entry while that timeout is active. When the timeout lapses, the entry can
  be claimed and posted again, including when the original publisher crashed or its publish
  is still running. Duplicates are therefore possible.
- **Completion uses a stable entry id.** Every claimed entry carries a UUID and its
  publication name. Producers that confirm publishes (RabbitMQ publisher confirms, Kafka
  acks) mark that UUID published only on the broker's acknowledgement; other producers mark
  it after a successful post. Completion stamps the application's UTC timestamp.

## Configuration

`OutboxConfiguration` (set through the `configure` delegate of `UsePostgresOutbox`):

| Option | Default | Meaning |
|---|---|---|
| `VisibilityTimeout` | 1 minute | How long claimed entries stay invisible to other publishers before becoming eligible again. |
| `PollingDelay` | 10 ms | Delay between publish polls; also the back-off after a failed poll. |
| `PublishBatchSize` | 100 | Maximum messages claimed per poll. |
| `Cleanup` | `null` (disabled) | Retention deletion of published entries whose `published_at` is older than `RetentionPeriod`: `DeleteBatchSize` (100), `DeleteBatchDelay` (1 minute), `RetentionPeriod` (1 day). Pending entries are retained. |

When cleanup is enabled and the outbox is attached through the host (`AddAmanhecerHost`),
the `OutboxCleanHostedService` runs the deletion in batches.

Publishing stamps `published_at` and retains the entry for retention cleanup. Deposit
deduplication applies while that entry remains in the store: a repeated deposit is ignored
whether the original is pending or published. Cleanup removes published history and releases
the deduplication key, so retain entries as long as duplicate deposits must be suppressed.

## In-memory outbox

`Amanhecer.InMemory` ships `InMemoryOutbox` with the same pending-entry semantics, backed by
a concurrent dictionary — ideal for tests and single-process deployments. Attach it with
`.UseOutbox(new InMemoryOutbox(...))`. Its constructor accepts a `keyPrefix` (so two gateways
deduplicate independently), an `entryLimit` safety net and a `TimeProvider` for deterministic
retention in tests. Once `entryLimit` is exceeded, the oldest entries are compacted; this can
discard pending messages and ends deduplication for the removed entries.

## The PostgreSQL store

The outbox is stored in one table in the configured schema (`public` by default) and table
(`amanhecer_outbox` by default):

- `id` uuid — the stable entry identifier and primary key
- `message_id` and `publication_name` — covered by a unique index that arbitrates deposit
  deduplication until retention cleanup
- `inserted_at` timestamptz — supplied by the application, indexed for pending claim ordering
- `visible_timeout` timestamptz — the visibility claim stamped by the publisher
- `published_at` timestamptz — the application publication timestamp, indexed for cleanup
- `attempts` int — how often the entry was claimed
- `payload` jsonb — the serialized message

The claim runs as a single `UPDATE ... FOR UPDATE SKIP LOCKED`, so no lock table or
advisory locks are needed. The application supplies both the current timestamp used to find
expired claims and the new visibility deadline. Applications sharing an outbox should keep
their clocks synchronized; duplicate claims remain possible when a deadline lapses.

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

- **Message metadata is not persisted.** The publication object and resolved subscription
  are process-local. Claimed entries separately retain the stable entry id and publication
  name needed for completion and producer-confirmation routing.
- **Publication order is not guaranteed.** Claims are selected oldest-first by
  `inserted_at`, but concurrent publisher loops and delayed retries can produce entries in a
  different order.
- **Retention covers published history only.** Cleanup deletes entries by `published_at`;
  pending entries remain stored until they publish. At-least-once delivery still depends on
  retaining the pending entry.
