# Amanhecer.Sqlite

SQLite inbox and outbox stores for Amanhecer, using Microsoft.Data.Sqlite. The inbox provides at-most-once processing and the outbox provides fenced, at-least-once publication with claim renewal, terminal failure diagnostics and published-entry retention.

```csharp
services.AddAmanhecer(a => a
    .UsingMessagingGateway(messaging => messaging.UsingInMemory(inMemory => inMemory
        .UseSqliteOutbox("Data Source=amanhecer.db")
        .UseSqliteInbox("Data Source=amanhecer.db"))));
```

Both methods accept a configuration delegate and a `StoreProvisionerStrategy`. Use `CreateIfNotExists` or call `AmanhecerSqliteInboxProvisioner` / `AmanhecerSqliteOutboxProvisioner` directly. SQLite uses the `main` schema, `TEXT` JSON and ISO-8601 UTC timestamps. Claims use immediate write transactions and `UPDATE ... RETURNING`; SQLite serializes writers.

SQLite is embedded, so tests need no container:

```bash
dotnet test tests/Amanhecer.Sqlite.Tests/Amanhecer.Sqlite.Tests.csproj
```

## Licence

[LGPL-3.0-or-later](https://github.com/lillo42/amanhecer/blob/main/LICENSE)
