# Outbox (at-least-once publishing)

The outbox records outgoing messages in the same transaction as the handling that produced
them: a committed handling leaves an entry for the background publisher, while a rolled-back
handling leaves none. Delivery is at least once while the entry remains in the store, and
duplicates are possible. Attach the outbox to a publication — or to a gateway, as the default
for all its publications — through the fluent API on configurators that implement
`IOutboxConfigurator` (RabbitMQ classic queues, Confluent Kafka, Dekaf, and in-memory).

Relational implementations live in `Amanhecer.Postgres`, `Amanhecer.MySql`,
`Amanhecer.SqlServer`, `Amanhecer.Sqlite`, `Amanhecer.Oracle` and `Amanhecer.Db2`.
Their fluent methods are respectively `UsePostgresOutbox`, `UseMySqlOutbox`,
`UseSqlServerOutbox`, `UseSqliteOutbox`, `UseOracleOutbox` and `UseDb2Outbox`.
The in-memory implementation lives in `Amanhecer.InMemory`. See [Inbox](inbox.md)
for the consume side. Each relational package README documents its schema and database
version requirements.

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
commits, so a rolled-back handling never publishes. The publication name and routing key are
stored with the entry, so replay uses the original route through the real dispatcher.

## The publisher

A background publisher (`OutboxPublisherHostedService`, registered by `AddAmanhecerHost`)
drains the outbox: it claims a batch, posts the batch entries concurrently by default, and
marks the entries published. `PublishBatchSize` bounds the entries in one outbox loop.

- **Claims are atomic and fenced.** The claim stamps entries invisible for the
  `VisibilityTimeout` and assigns a claim token. Completion, terminal failure and renewal
  require both the stable entry id and that token, so an expired worker cannot complete a
  newer claim. When the timeout lapses, another publisher can claim and post the entry again.
  Duplicates remain possible, including when a broker accepted a publish whose confirmation
  was not observed.
- **Active claims send heartbeats.** The publisher renews each active claim at
  `ClaimHeartbeatInterval`, defaulting to one-third of `VisibilityTimeout`. Renewal covers the
  initial transport post and the wait for broker confirmation. A renewal failure stops the
  heartbeat; the entry becomes recoverable when its last deadline expires.
- **Completion uses the transport outcome.** Producers that confirm publishes (RabbitMQ
  publisher confirms, Kafka acks) mark the stable UUID published only on acknowledgement;
  other producers mark it after a successful post. Completion stamps the application's UTC
  timestamp.
- **Timeouts and attempts have explicit outcomes.** `PublishTimeout` bounds the initial
  transport post. Confirmation-aware producers apply their own acknowledgement timeout.
  `MaxAttempts` is zero (unlimited) by default; when it is positive, an entry reaching that
  many claims is marked terminally failed on its next publish failure or rejection.
- **Terminal entries remain stored.** `failed_at` and `last_error` retain diagnostics. Terminal
  entries are excluded from claims and published-entry cleanup, and continue to suppress a
  duplicate deposit. Retaining them therefore requires storage capacity planning.

## Polling

Productive, idle and failed polls have separate timing:

- `PollingDelay` applies after a non-empty claim batch.
- `IdlePollingDelay` applies after an empty poll. The publisher also records pending count,
  terminal count and oldest-pending age on these polls.
- A failed store or poll operation uses exponential backoff with jitter, bounded by
  `MaximumFailureBackoff`. A successful poll resets the backoff.

## Publication order

Publishing is concurrent and publication order is not guaranteed. Claims are selected
oldest-first by `inserted_at`, but concurrent loops and delayed retries can post entries in
another order.

## Configuration

`OutboxConfiguration` (set through the `configure` delegate of `UsePostgresOutbox`):

| Option | Default | Meaning |
|---|---|---|
| `VisibilityTimeout` | 1 minute | How long claims stay invisible before recovery. |
| `ClaimHeartbeatInterval` | `null` | Active-claim renewal interval; null uses one-third of the visibility timeout. |
| `PollingDelay` | 10 ms | Delay after a productive publish poll. |
| `IdlePollingDelay` | 1 second | Delay after an empty poll. |
| `MinimumFailureBackoff` | 100 ms | Initial failed-poll delay. |
| `MaximumFailureBackoff` | 30 seconds | Maximum failed-poll delay, including jitter. |
| `PublishBatchSize` | 100 | Maximum messages claimed per poll. |
| `PublishTimeout` | 30 seconds | Timeout for the initial transport post of one entry. |
| `MaxAttempts` | 0 | Attempts before terminal failure; zero retries indefinitely. |
| `Cleanup` | `null` (disabled) | Retention deletion of published entries whose `published_at` is older than `RetentionPeriod`: `DeleteBatchSize` (100), `DeleteBatchDelay` (1 minute), `RetentionPeriod` (1 day). Pending and terminal entries are retained. |

When cleanup is enabled and the outbox is attached through the host (`AddAmanhecerHost`),
the `OutboxCleanHostedService` runs the deletion in batches.

Publishing stamps `published_at` and retains the entry for retention cleanup. Deposit
deduplication applies while that entry remains in the store: a repeated deposit is ignored
whether the original is pending, published or terminally failed. Cleanup removes published
history and releases the deduplication key, so retain entries as long as duplicate deposits
must be suppressed.

## In-memory outbox

`Amanhecer.InMemory` ships `InMemoryOutbox` with the same committed-entry semantics. Deposits
are staged per transaction and become visible together only at commit. Competing deposits wait
for the first transaction: commit reports a duplicate, while rollback lets one waiter insert.
Attach it with `.UseOutbox(new InMemoryOutbox(...))`. Its constructor accepts a `keyPrefix`
(so two gateways deduplicate independently), an `entryLimit` safety net and a `TimeProvider`
for deterministic retention in tests. Once `entryLimit` is exceeded, the oldest committed
entries are compacted; this can discard pending messages and ends deduplication for removed
entries.

## The PostgreSQL store

The outbox is stored in one table in the configured schema (`public` by default) and table
(`amanhecer_outbox` by default):

- `id` uuid — the stable entry identifier and primary key
- `message_id` and `publication_name` — the unique index that arbitrates deposit deduplication
- `routing_key` text — the original publication routing key used during replay
- `inserted_at` timestamptz — supplied by the application, indexed for pending claim ordering
- `visible_timeout` timestamptz — the visibility deadline stamped by the publisher
- `claim_token` uuid — the token fencing renewal and completion to one claim
- `published_at` timestamptz — the application publication timestamp, indexed for cleanup
- `failed_at` timestamptz and `last_error` text — terminal failure state and diagnostics
- `attempts` int — how often the entry was claimed
- `payload` jsonb — the serialized message envelope

The claim runs as a single `UPDATE ... FOR UPDATE SKIP LOCKED`. The pending index covers both
new and expired claims. Applications sharing an outbox should keep their clocks synchronized;
duplicate claims remain possible when a deadline lapses or a process cannot send heartbeats.

### Provisioning

Create the table with the provisioner — at startup or in a migration, before the gateway
publishes. It is idempotent and creates a non-default schema when configured:

```csharp
await new AmanhecerPostgresOutboxProvisioner(outboxConfiguration).ProvisionAsync();
```

Or let gateway provisioning prepare the store when the gateway is first used, with the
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

## Other relational stores

MySQL, SQL Server, SQLite, Oracle and Db2 retain the same entry state and fencing fields as
PostgreSQL. Their packages use the native claim mechanism: locked candidate selection and an
update on MySQL, Oracle and Db2; a CTE `UPDATE ... OUTPUT` on SQL Server; and
`UPDATE ... RETURNING` on SQLite. All claims commit before transport publication.

Provider defaults are the connection database for MySQL, `dbo` for SQL Server, `main` for
SQLite, the connected user for Oracle and the current schema for Db2. Oracle custom schemas
must be pre-created. Provider READMEs document identifier lengths, storage types, supported
versions and local Podman setup.

## Caveats and limits

- **The publication object is process-local.** The stored routing key identifies the current
  publication and producer used during replay. Keep that publication configured while its
  entries remain pending.
- **Confirmation timeouts belong to the producer.** `PublishTimeout` bounds the initial post;
  the producer's own acknowledgement policy determines when an outstanding confirmation fails.
- **Terminal failure is not replay.** Moving or replaying terminal entries requires an
  operational migration or a future replay feature.
- **At-least-once delivery requires the stored entry.** Pending and terminal entries are not
  removed by published-entry retention cleanup.
