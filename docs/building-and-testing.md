# Building and testing

## Building

```bash
dotnet build Amanhecer.slnx
```

## Testing

The test projects use TUnit with Microsoft.Testing.Platform. On the .NET 10 SDK, run the whole suite with:

```bash
dotnet test --solution Amanhecer.slnx
```

Note: do not pass `--nologo` — it is forwarded to the test apps, which reject it (exit code 5, "zero tests ran"). `--no-build` is likewise unsupported by the MTP runner.

Test projects can also be run directly as executables:

```bash
dotnet run --project tests/Amanhecer.Tests -f net10.0
dotnet run --project tests/Amanhecer.Abstractions.Tests -f net10.0
dotnet run --project tests/Amanhecer.Extensions.Hosting.Tests -f net10.0
dotnet run --project tests/Amanhecer.InMemory.Tests -f net10.0
dotnet run --project tests/Amanhecer.IntegrationTests -f net10.0
dotnet run --project tests/Amanhecer.OpenTelemetry.Tests -f net10.0
dotnet run --project tests/Amanhecer.Polly.Tests -f net10.0
dotnet run --project tests/Amanhecer.Extensions.Resilience.Tests -f net10.0
```

## RabbitMQ tests

`tests/Amanhecer.RabbitMq.Tests` contains two kinds of tests:

- **Broker-free unit tests** — configurator validation, producer properties, exchange
  provisioners and the unreachable-broker connection test run against mocks or an unused
  port, so they pass anywhere with no broker running.
- **Broker-backed integration tests** — the transport-agnostic messaging gateway contract
  tests from `tests/Amanhecer.Messaging.Base.Tests`, plus provisioning, dead-lettering,
  routing and redelivery tests, all run against a real broker.

In CI, the build workflow runs the broker-free test projects in a `build` job first and, once
it passes, a dependent `rabbitmq` job runs `tests/Amanhecer.RabbitMq.Tests` against a
`rabbitmq:4-management` service container. Locally, start one with the compose file at the
repository root (works with both Docker and Podman):

```bash
podman compose -f docker-compose-rabbitmq.yaml up -d
# or: docker compose -f docker-compose-rabbitmq.yaml up -d
```

The tests connect to `amqp://guest:guest@localhost:5672` by default; set the
`AMANHECER_RABBITMQ_URI` environment variable to point at a different broker. The management UI
is exposed on <http://localhost:15672> (guest/guest).

```bash
dotnet run --project tests/Amanhecer.RabbitMq.Tests -f net10.0
```

## RabbitMQ Streams tests

`tests/Amanhecer.RabbitMq.Streams.Tests` follows the same split: broker-free unit tests
(configurator validation, producer/consumer mapping, provisioner type guards) and
broker-backed tests (the messaging gateway contract, offset tracking and the expiration
round-trip) that run against the same broker, with the
`rabbitmq_stream` plugin enabled — the compose file enables it through
`rabbitmq-enabled-plugins`. In CI the project runs in the `rabbitmq` job, after the AMQP
tests.

The tests connect to `localhost:5552` by default; set the
`AMANHECER_RABBITMQ_STREAM_ENDPOINT` environment variable (in `host[:port]` form) to point at
a different broker.

```bash
dotnet run --project tests/Amanhecer.RabbitMq.Streams.Tests -f net10.0
```

## Kafka tests

`tests/Amanhecer.ConfluentKafka.Tests` and `tests/Amanhecer.Dekaf.Tests` follow the same
split: broker-free unit tests (producer/consumer mapping, offset commit behavior, provisioner
validation) and broker-backed messaging gateway contract tests. Both run against Apache
Kafka 4, because Dekaf's consumer requires the KIP-848 consumer group protocol (Kafka 4.0+,
unsupported by Redpanda). In CI they share a single Apache Kafka 4 container in the `kafka`
job; locally, start the broker with the compose file at the repository root:

```bash
podman compose -f docker-compose-kafka.yaml up -d
# or: docker compose -f docker-compose-kafka.yaml up -d
```

The tests connect to `localhost:9092` by default; set `AMANHECER_KAFKA_BOOTSTRAP_SERVERS` /
`AMANHECER_DEKAF_BOOTSTRAP_SERVERS` to point at different clusters.

```bash
dotnet run --project tests/Amanhecer.ConfluentKafka.Tests -f net10.0
dotnet run --project tests/Amanhecer.Dekaf.Tests -f net10.0
```

## PostgreSQL tests

`tests/Amanhecer.Postgres.Tests` contains configurator unit tests (no database needed) and
store-backed tests for the inbox and outbox provisioners and stores, which run against a
real PostgreSQL. In CI they run in a `postgres` job with a `postgres:18` service container;
locally, start one with the compose file at the repository root (works with both Docker and
Podman):

```bash
podman compose -f docker-compose-postgres.yaml up -d
# or: docker compose -f docker-compose-postgres.yaml up -d
```

The tests connect to `Host=localhost;Database=amanhecer;Username=postgres;Password=postgres`
by default; set the `AMANHECER_POSTGRES_CONNECTION_STRING` environment variable to point at
a different database.

```bash
dotnet run --project tests/Amanhecer.Postgres.Tests -f net10.0
```

## Other relational provider tests

MySQL, SQL Server, Oracle and Db2 run the same store contracts against real databases in
separate GitHub Actions jobs. Start the required service with its Podman-compatible compose
file and run its test project:

```bash
podman compose -f docker-compose-mysql.yaml up -d
podman compose -f docker-compose-sqlserver.yaml up -d
podman compose -f docker-compose-oracle.yaml up -d
podman compose -f docker-compose-db2.yaml up -d

dotnet test tests/Amanhecer.MySql.Tests/Amanhecer.MySql.Tests.csproj
dotnet test tests/Amanhecer.SqlServer.Tests/Amanhecer.SqlServer.Tests.csproj
dotnet test tests/Amanhecer.Oracle.Tests/Amanhecer.Oracle.Tests.csproj
dotnet test tests/Amanhecer.Db2.Tests/Amanhecer.Db2.Tests.csproj
```

The test defaults match the compose files. Override them with
`AMANHECER_MYSQL_CONNECTION_STRING`, `AMANHECER_SQLSERVER_CONNECTION_STRING`,
`AMANHECER_ORACLE_CONNECTION_STRING` or `AMANHECER_DB2_CONNECTION_STRING`.
Oracle and Db2 can take several minutes to become healthy. Db2 requires a 64-bit Windows or
Linux IBM driver; the project selects the driver for the build host. On Linux, install `libxml2`.
The test output contains the native driver under `clidriver`; set `DB2_CLI_DRIVER_INSTALL_PATH`
to that directory and add its `lib` subdirectory to `LD_LIBRARY_PATH`, as shown in the GitHub Db2 job.

SQLite tests use an isolated temporary database per fixture and need no service:

```bash
dotnet test tests/Amanhecer.Sqlite.Tests/Amanhecer.Sqlite.Tests.csproj
```

## Inbox and outbox provider contract tests

`tests/Amanhecer.Messaging.Base.Tests/Stores` contains the provider-agnostic `InboxTests<TInbox>` and `OutboxTests<TOutbox>` contracts. They cover deduplication, transactions, existence or claiming, publication, cleanup, message round-tripping, concurrency, and cancellation. Every store provider runs these contracts against its real implementation.

To add a provider:

1. Reference `Amanhecer.Messaging.Base.Tests` from the provider's test project.
2. Implement `InboxTestFixture<TInbox>` or `OutboxTestFixture<TOutbox>`. The fixture creates an isolated store for each test, disposes its resources, and implements `StoreAtAsync` or `DepositAtAsync` to make retention tests deterministic.
3. Inherit the contract and mark the concrete class with `[InheritsTests]`:

```csharp
[InheritsTests]
public sealed class ExampleInboxTests : InboxTests<ExampleInbox>
{
    protected override async ValueTask<InboxTestFixture<ExampleInbox>> CreateFixtureAsync()
    {
        return await ExampleInboxFixture.CreateAsync();
    }
}
```

The in-memory and PostgreSQL test projects contain complete fixtures. PostgreSQL runs the inbox contract in both `Simple` and `Full` modes. Provider-specific behavior such as compaction, gateway prefixes, insertion ordering, and database diagnostics remains in the concrete provider suites.

## Project layout

- `src/Amanhecer.Abstractions` — interfaces, base classes, attributes and contexts.
- `src/Amanhecer` — the dispatcher, pipeline, factories, configurators, messaging abstractions and DI extensions.
- `src/Amanhecer.InMemory` — in-memory transport and transactional inbox/outbox stores.
- `src/Amanhecer.RabbitMq` — RabbitMQ transport for the messaging gateway.
- `src/Amanhecer.ConfluentKafka` — Kafka transport for the messaging gateway, built on Confluent.Kafka.
- `src/Amanhecer.Dekaf` — Kafka transport for the messaging gateway, built on Dekaf (pure C#).
- `src/Amanhecer.Postgres`, `src/Amanhecer.MySql`, `src/Amanhecer.SqlServer`, `src/Amanhecer.Sqlite`, `src/Amanhecer.Oracle`, `src/Amanhecer.Db2` — transactional inbox/outbox stores and provisioners.
- `src/Amanhecer.Compression.LZ4`, `src/Amanhecer.Compression.Snappier`, `src/Amanhecer.Compression.Zstd` — payload compression transformers (LZ4, Snappy, Zstandard).
- `src/Amanhecer.Extensions.Hosting` — generic-host integration running the message consumers.
- `src/Amanhecer.OpenTelemetry` — OpenTelemetry instrumentation.
- `src/Amanhecer.Polly` — Polly resilience middleware.
- `src/Amanhecer.Extensions.Resilience` — `Microsoft.Extensions.Resilience` middleware with telemetry enrichment.
- `samples/Simple`, `samples/Middleware` — console examples.
- `samples/InMemory` — a broker-free example using the in-memory transport.
- `samples/RabbitMqQuorum` — RabbitMQ example using a quorum queue.
- `tests/Amanhecer.Messaging.Base.Tests` — transport-agnostic messaging gateway and store-provider contract tests; new transports and inbox/outbox providers inherit them.
- `tests/*` — unit and integration tests (TUnit).
