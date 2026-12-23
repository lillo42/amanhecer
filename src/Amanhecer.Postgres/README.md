# Amanhecer.Postgres

PostgreSQL stores for [Amanhecer](https://github.com/lillo42/amanhecer), a lightweight request dispatcher (mediator) for .NET. A relational **inbox** providing at-most-once processing by deduplicating consumed messages, and a relational **outbox** providing at-least-once publishing by recording outgoing messages in the same transaction as the handling that produced them — both with transactions over Npgsql connections.

Works with any PostgreSQL-compatible server (PostgreSQL 12+; `uuidv7()`-era features are not required).

## Configuring the stores

Attach the inbox to a subscription (or a gateway, as the default for all its subscriptions)
and the outbox to a publication (or a gateway) — every transport's configurators accept
them:

```csharp
using Amanhecer.Configurator;

services.AddAmanhecer(a => a
    .UsingMessagingGateway(messaging => messaging.UsingRabbitMq(rabbit => rabbit
        .UsePostgresOutbox("Host=localhost;Database=amanhecer;Username=postgres;Password=postgres")
        .Publications(publications => publications.AddPublication(publication => publication
            .RoutingKey("greeting")))
        .Subscriptions(subscriptions => subscriptions.AddSubscription(subscription => subscription
            .ToRoutingKey("greeting")
            .UsePostgresInbox("Host=localhost;Database=amanhecer;Username=postgres;Password=postgres"))))));
```

Both accept an optional `configure` delegate: schema, table, command timeout, transaction
knobs — and the behaviour (`InboxConfiguration`: deduplication mode, duplicate action,
cleanup; `OutboxConfiguration`: visibility timeout, polling, batch size, cleanup).

The outbox publisher and the cleanups run as hosted services (`AddAmanhecerHost` registers
them).

## Provisioning the stores

The gateway provisioning prepares the stores when the gateway is first used, according to
the `provisionerStrategy` parameter of `UsePostgresInbox` / `UsePostgresOutbox`:

- **`StoreProvisionerStrategy.AssumeExists`** (the default) — no data definition runs; the
  stores must already exist.
- **`StoreProvisionerStrategy.ValidateIfExists`** — gateway start fails loudly when a store
  is missing.
- **`StoreProvisionerStrategy.CreateIfNotExists`** — missing stores are created (schema
  included); existing ones are left untouched. Safe on every startup.

```csharp
.UsePostgresOutbox("Host=localhost;Database=amanhecer;Username=postgres;Password=postgres",
    provisionerStrategy: StoreProvisionerStrategy.CreateIfNotExists)
```

The provisioners can also be run directly — at startup or in a migration. They are
idempotent and safe to run on every startup:

```csharp
await new AmanhecerPostgresInboxProvisioner(inboxConfiguration).ProvisionAsync();
await new AmanhecerPostgresOutboxProvisioner(outboxConfiguration).ProvisionAsync();
```

The provisioners create the schema (when configured), the table and the indexes. The inbox
unique constraint `(subscription_name, message_id)` and the outbox unique index on
`(publication_name, message_id)` entries are the deduplication arbiters.

### Schema contract

**Inbox** (`amanhecer_inbox` by default): `id` uuid primary key, `message_id`,
`subscription_name`, `at` timestamptz, `payload` jsonb (in `Full` mode), unique constraint
`(subscription_name, message_id)`, index on `at` for the cleanup batches.

**Outbox** (`amanhecer_outbox` by default): `id` uuid primary key, `message_id`,
`publication_name`, `routing_key`, claim visibility/token fields, publication and terminal
failure timestamps, `last_error`, `attempts`, and `payload` jsonb. A unique index deduplicates
`(publication_name, message_id)` entries until cleanup. Other indexes cover new and expired
pending claims plus published retention cleanup. Claims run as a single
`UPDATE ... FOR UPDATE SKIP LOCKED`, and claim tokens fence renewal and completion.

## Behaviour

- **Inbox** — a redelivered message inserts no row (`ON CONFLICT DO NOTHING`) and is
  skipped instead of dispatched again. The entry commits with the handling, so a rolled-back
  handling releases the dedup claim. The deduplication window is the retention period.
- **Outbox** — deposited entries become visible to the publisher only when their
  transaction commits; claims lapse after the `VisibilityTimeout`, so a crashed publisher's
  messages are produced again (at-least-once: duplicates are possible). Publishing stamps
  `published_at`; retention cleanup later removes entries older than the configured window,
  while pending and terminally failed entries remain stored. Publish timeouts, attempt limits
  and claim heartbeats are configurable through `OutboxConfiguration`.

For the full semantics, the configuration reference and the caveats, see
[inbox](https://github.com/lillo42/amanhecer/blob/main/docs/inbox.md) and
[outbox](https://github.com/lillo42/amanhecer/blob/main/docs/outbox.md).

## Running PostgreSQL locally

The repository ships a compose file matching the defaults:

```bash
podman compose -f docker-compose-postgres.yaml up -d
# or: docker compose -f docker-compose-postgres.yaml up -d
```

## Documentation

Full documentation lives in the [repository docs](https://github.com/lillo42/amanhecer/blob/main/docs/inbox.md)
and [outbox](https://github.com/lillo42/amanhecer/blob/main/docs/outbox.md).

## Licence

[LGPL-3.0-or-later](https://github.com/lillo42/amanhecer/blob/main/LICENSE)
