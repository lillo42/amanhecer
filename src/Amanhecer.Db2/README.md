# Amanhecer.Db2

Db2 LUW inbox and outbox stores for Amanhecer, using IBM Data Server Provider for .NET. Supports transactional deduplication, fenced outbox claims, renewal, terminal failures, statistics and retention cleanup.

```csharp
services.AddAmanhecer(a => a
    .UsingMessagingGateway(messaging => messaging.UsingInMemory(inMemory => inMemory
        .UseDb2Outbox(connectionString)
        .UseDb2Inbox(connectionString))));
```

The current schema is used by default; custom schemas are created when permissions allow. Claims use update locks and `SKIP LOCKED DATA`. GUIDs use `CHAR(36)`, JSON uses `CLOB`, and timestamps are UTC `TIMESTAMP(6)`. Message IDs and subscription/publication names are limited to 200 characters; routing keys to 512. Db2 LUW 11.5+ is supported on 64-bit Windows and Linux.

IBM publishes platform-specific drivers. The project selects `Net.IBM.Data.Db2` on Windows and `Net.IBM.Data.Db2-lnx` on Linux. On Linux, install the native `libxml2` dependency, set `DB2_CLI_DRIVER_INSTALL_PATH` to the output directory's `clidriver` directory and add its `lib` subdirectory to `LD_LIBRARY_PATH`; the CI workflow shows the required configuration. Db2 for z/OS and Db2 for i may require separate validation and licensing.

```bash
podman compose -f docker-compose-db2.yaml up -d
dotnet test tests/Amanhecer.Db2.Tests/Amanhecer.Db2.Tests.csproj
```

Set `AMANHECER_DB2_CONNECTION_STRING` to override the test default.

## Licence

[LGPL-3.0-or-later](https://github.com/lillo42/amanhecer/blob/main/LICENSE)
