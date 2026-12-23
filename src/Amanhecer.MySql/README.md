# Amanhecer.MySql

MySQL inbox and outbox stores for Amanhecer, using MySqlConnector. Supports transactional deduplication, fenced outbox claims, renewal, terminal failures, statistics and retention cleanup.

```csharp
services.AddAmanhecer(a => a
    .UsingMessagingGateway(messaging => messaging.UsingInMemory(inMemory => inMemory
        .UseMySqlOutbox(connectionString)
        .UseMySqlInbox(connectionString))));
```

The default schema is the connection string's database. Explicit schemas are created by `CreateIfNotExists`. Claims assign a fencing token with a bounded update and read the token's rows in the same transaction; competing claims recheck visibility after lock waits. JSON uses MySQL `JSON`; timestamps are UTC `datetime(6)`. Message IDs and subscription/publication names are limited to 200 characters; routing keys to 512. MySQL 8.0+ is required.

```bash
podman compose -f docker-compose-mysql.yaml up -d
dotnet test tests/Amanhecer.MySql.Tests/Amanhecer.MySql.Tests.csproj
```

Set `AMANHECER_MYSQL_CONNECTION_STRING` to override the test default.

## Licence

[LGPL-3.0-or-later](https://github.com/lillo42/amanhecer/blob/main/LICENSE)
