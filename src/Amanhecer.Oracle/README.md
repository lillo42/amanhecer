# Amanhecer.Oracle

Oracle inbox and outbox stores for Amanhecer, using managed ODP.NET. Supports transactional deduplication, fenced outbox claims, renewal, terminal failures, statistics and retention cleanup.

```csharp
services.AddAmanhecer(a => a
    .UsingMessagingGateway(messaging => messaging.UsingInMemory(inMemory => inMemory
        .UseOracleOutbox(connectionString)
        .UseOracleInbox(connectionString))));
```

The default schema is the connected user. Custom schemas must already exist; provisioning creates tables and indexes but does not create database users. Claims atomically update an eligible batch with a unique fencing token and read that batch back in the same transaction. GUIDs use `RAW(16)`, JSON uses `CLOB`, and timestamps use `TIMESTAMP(6) WITH TIME ZONE`. Message IDs and subscription/publication names are limited to 200 characters; routing keys to 512. Oracle 19c+ is supported.

Modern .NET targets use Oracle.ManagedDataAccess.Core; `net462` uses a compatible Oracle.ManagedDataAccess release.

```bash
podman compose -f docker-compose-oracle.yaml up -d
dotnet test tests/Amanhecer.Oracle.Tests/Amanhecer.Oracle.Tests.csproj
```

Set `AMANHECER_ORACLE_CONNECTION_STRING` to override the test default.

## Licence

[LGPL-3.0-or-later](https://github.com/lillo42/amanhecer/blob/main/LICENSE)
