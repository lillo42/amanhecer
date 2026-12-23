using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Messaging.Outboxes;
using Microsoft.Data.SqlClient;

namespace Amanhecer.SqlServer.Outbox;

/// <summary>Creates and validates the SQL Server outbox schema, table and indexes.</summary>
public class AmanhecerSqlServerOutboxProvisioner(AmanhecerRdsOutboxConfiguration configuration)
{
    /// <summary>Creates missing outbox objects.</summary>
    public async ValueTask ProvisionAsync(CancellationToken cancellationToken = default)
    {
#if NETFRAMEWORK || NETSTANDARD
        using var connection = new SqlConnection(configuration.ConnectionString);
#else
        await using var connection = new SqlConnection(configuration.ConnectionString);
#endif
        await connection.OpenAsync(cancellationToken);
        var schema = configuration.Schema ?? "dbo";
        if (!string.Equals(schema, "dbo", StringComparison.OrdinalIgnoreCase))
        {
            await ExecuteAsync(connection, string.Format(CreateSchema,
                SqlServerStoreNames.Literal(SqlServerStoreNames.Quote(schema)), SqlServerStoreNames.Literal(schema)), cancellationToken);
        }
        var table = GetTable();
        await ExecuteAsync(connection, string.Format(CreateTable, table, Name("pkey"),
            SqlServerStoreNames.Literal(table)), cancellationToken);
        await CreateIndexAsync(connection, CreatePublicationMessageKey, "publication_message_key", cancellationToken);
        await CreateIndexAsync(connection, CreatePendingIndex, "pending_idx", cancellationToken);
        await CreateIndexAsync(connection, CreatePublishedIndex, "published_idx", cancellationToken);
    }

    /// <summary>Determines whether the configured outbox table exists.</summary>
    public async ValueTask<bool> ExistsAsync(CancellationToken cancellationToken = default)
    {
#if NETFRAMEWORK || NETSTANDARD
        using var connection = new SqlConnection(configuration.ConnectionString);
#else
        await using var connection = new SqlConnection(configuration.ConnectionString);
#endif
        await connection.OpenAsync(cancellationToken);
#if NETFRAMEWORK || NETSTANDARD
        using var command = connection.CreateCommand();
#else
        await using var command = connection.CreateCommand();
#endif
        command.CommandText = "SELECT CASE WHEN OBJECT_ID(@Table, N'U') IS NULL THEN 0 ELSE 1 END;";
        command.CommandTimeout = configuration.CommandTimeout;
        command.Parameters.AddWithValue("@Table", GetTable());
        return Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture) == 1;
    }

    private ValueTask CreateIndexAsync(SqlConnection connection, string format, string suffix,
        CancellationToken cancellationToken)
    {
        var table = GetTable();
        return new ValueTask(ExecuteAsync(connection, string.Format(format, table, Name(suffix),
            SqlServerStoreNames.Literal(SqlServerStoreNames.Create(GetTableName(), suffix)),
            SqlServerStoreNames.Literal(table)), cancellationToken));
    }

    private async Task ExecuteAsync(SqlConnection connection, string commandText, CancellationToken cancellationToken)
    {
#if NETFRAMEWORK || NETSTANDARD
        using var command = connection.CreateCommand();
#else
        await using var command = connection.CreateCommand();
#endif
        command.CommandText = commandText;
        command.CommandTimeout = configuration.CommandTimeout;
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private string GetTableName() => configuration.Table ?? "amanhecer_outbox";
    private string GetTable() => SqlServerStoreNames.Table(configuration.Schema, GetTableName());
    private string Name(string suffix) => SqlServerStoreNames.Quote(SqlServerStoreNames.Create(GetTableName(), suffix));

    private const string CreateSchema =
        "IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'{1}') EXEC(N'CREATE SCHEMA {0}');";

    private const string CreateTable =
        """
        IF OBJECT_ID(N'{2}', N'U') IS NULL
        BEGIN
            CREATE TABLE {0} (
                id uniqueidentifier NOT NULL,
                message_id nvarchar(200) NOT NULL,
                publication_name nvarchar(200) NOT NULL,
                routing_key nvarchar(512) NOT NULL,
                inserted_at datetimeoffset(6) NOT NULL,
                visible_timeout datetimeoffset(6) NULL,
                claim_token uniqueidentifier NULL,
                published_at datetimeoffset(6) NULL,
                failed_at datetimeoffset(6) NULL,
                last_error nvarchar(max) NULL,
                attempts int NOT NULL DEFAULT 0,
                payload nvarchar(max) NOT NULL,
                CONSTRAINT {1} PRIMARY KEY (id));
        END;
        """;

    private const string CreatePublicationMessageKey =
        """
        IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'{2}' AND object_id = OBJECT_ID(N'{3}'))
            CREATE UNIQUE INDEX {1} ON {0} (publication_name, message_id);
        """;

    private const string CreatePendingIndex =
        """
        IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'{2}' AND object_id = OBJECT_ID(N'{3}'))
            CREATE INDEX {1} ON {0} (inserted_at, visible_timeout)
            WHERE published_at IS NULL AND failed_at IS NULL;
        """;

    private const string CreatePublishedIndex =
        """
        IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'{2}' AND object_id = OBJECT_ID(N'{3}'))
            CREATE INDEX {1} ON {0} (published_at) WHERE published_at IS NOT NULL;
        """;
}
