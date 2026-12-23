# Amanhecer.SqlServer

SQL Server inbox and outbox stores for Amanhecer, using Microsoft.Data.SqlClient. Supports transactional deduplication, fenced outbox claims, renewal, terminal failures, statistics and retention cleanup.

```csharp
services.AddAmanhecer(a => a
    .UsingMessagingGateway(messaging => messaging.UsingInMemory(inMemory => inMemory
        .UseSqlServerOutbox(connectionString)
        .UseSqlServerInbox(connectionString))));
```

Both methods accept configuration and provisioning options. The default schema is `dbo`; `CreateIfNotExists` also creates an explicitly configured schema. Claims use an atomic CTE update with `UPDLOCK` and `ROWLOCK`; competing claims recheck visibility after lock waits. JSON uses `nvarchar(max)` and timestamps use `datetimeoffset(6)`. Message IDs and subscription/publication names are limited to 200 characters; routing keys to 512.

Run SQL Server locally with Podman and execute the tests:

```bash
podman compose -f docker-compose-sqlserver.yaml up -d
dotnet test tests/Amanhecer.SqlServer.Tests/Amanhecer.SqlServer.Tests.csproj
```

Set `AMANHECER_SQLSERVER_CONNECTION_STRING` to override the test default. SQL Server 2019+ and Azure SQL Database are supported.

## Licence

[LGPL-3.0-or-later](https://github.com/lillo42/amanhecer/blob/main/LICENSE)
