using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Messaging.Outboxes;
using IBM.Data.Db2;

namespace Amanhecer.Db2.Outbox;

/// <summary>Creates and validates Db2 outbox objects.</summary>
public class AmanhecerDb2OutboxProvisioner(AmanhecerRdsOutboxConfiguration configuration)
{
    /// <summary>Creates the configured schema and missing outbox objects.</summary>
    public async ValueTask ProvisionAsync(CancellationToken cancellationToken = default)
    {
        await using var connection = new DB2Connection(configuration.ConnectionString);
        await connection.OpenAsync(cancellationToken);
        if (configuration.Schema is not null)
        {
            await ExecuteAsync(connection, $"CREATE SCHEMA {Db2StoreNames.Quote(configuration.Schema)}", cancellationToken);
        }
        await ExecuteAsync(connection, string.Format(CreateTable, GetTable(), Name("pkey")), cancellationToken);
        await ExecuteAsync(connection, string.Format(CreatePublicationMessageKey, GetTable(), Name("publication_message_key")), cancellationToken);
        await ExecuteAsync(connection, string.Format(CreatePendingIndex, GetTable(), Name("pending_idx")), cancellationToken);
        await ExecuteAsync(connection, string.Format(CreatePublishedIndex, GetTable(), Name("published_idx")), cancellationToken);
    }

    /// <summary>Determines whether the configured outbox table exists.</summary>
    public async ValueTask<bool> ExistsAsync(CancellationToken cancellationToken = default)
    {
        await using var connection = new DB2Connection(configuration.ConnectionString);
        await connection.OpenAsync(cancellationToken);
        await using var command = connection.CreateCommand();
        command.CommandText = """
            SELECT COUNT(*) FROM SYSCAT.TABLES
            WHERE TABSCHEMA = COALESCE(CAST(@Schema AS VARCHAR(128)), CURRENT SCHEMA) AND TABNAME = @Table
            """;
        command.CommandTimeout = configuration.CommandTimeout;
        command.Parameters.Add(new DB2Parameter("@Schema", DB2Type.VarChar) { Value = configuration.Schema ?? (object)DBNull.Value });
        command.Parameters.Add(new DB2Parameter("@Table", DB2Type.VarChar) { Value = GetTableName() });
        return Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture) == 1;
    }

    private async Task ExecuteAsync(DB2Connection connection, string commandText, CancellationToken cancellationToken)
    {
        await using var command = connection.CreateCommand();
        command.CommandText = commandText;
        command.CommandTimeout = configuration.CommandTimeout;
        try
        {
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (DB2Exception ex) when (ex.SqlState == "42710")
        {
        }
    }

    private string GetTableName() => configuration.Table ?? "amanhecer_outbox";
    private string GetTable() => Db2StoreNames.Table(configuration.Schema, GetTableName());
    private string Name(string suffix) => Db2StoreNames.Quote(Db2StoreNames.Create(GetTableName(), suffix));

    private const string CreateTable =
        """
        CREATE TABLE {0} (
            id CHAR(36) NOT NULL,
            message_id VARCHAR(200) NOT NULL,
            publication_name VARCHAR(200) NOT NULL,
            routing_key VARCHAR(512) NOT NULL,
            inserted_at TIMESTAMP(6) NOT NULL,
            visible_timeout TIMESTAMP(6) NULL,
            claim_token CHAR(36) NULL,
            published_at TIMESTAMP(6) NULL,
            failed_at TIMESTAMP(6) NULL,
            last_error CLOB NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            payload CLOB NOT NULL,
            CONSTRAINT {1} PRIMARY KEY (id))
        """;

    private const string CreatePublicationMessageKey =
        "CREATE UNIQUE INDEX {1} ON {0} (publication_name, message_id)";
    private const string CreatePendingIndex = "CREATE INDEX {1} ON {0} (inserted_at, visible_timeout)";
    private const string CreatePublishedIndex = "CREATE INDEX {1} ON {0} (published_at)";
}
