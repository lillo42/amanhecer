using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Messaging.Outboxes;
using Oracle.ManagedDataAccess.Client;

namespace Amanhecer.Oracle.Outbox;

/// <summary>Creates and validates Oracle outbox objects in a pre-existing schema.</summary>
public class AmanhecerOracleOutboxProvisioner(AmanhecerRdsOutboxConfiguration configuration)
{
    /// <summary>Creates missing outbox objects.</summary>
    public async ValueTask ProvisionAsync(CancellationToken cancellationToken = default)
    {
#if NETFRAMEWORK
        using var connection = new OracleConnection(configuration.ConnectionString);
#else
        await using var connection = new OracleConnection(configuration.ConnectionString);
#endif
        await connection.OpenAsync(cancellationToken);
        await ExecuteAsync(connection, string.Format(CreateTable, GetTable(), Name("pkey")), cancellationToken);
        await ExecuteAsync(connection, string.Format(CreatePublicationMessageKey, GetTable(), Name("publication_message_key")), cancellationToken);
        await ExecuteAsync(connection, string.Format(CreatePendingIndex, GetTable(), Name("pending_idx")), cancellationToken);
        await ExecuteAsync(connection, string.Format(CreatePublishedIndex, GetTable(), Name("published_idx")), cancellationToken);
    }

    /// <summary>Determines whether the configured outbox table exists.</summary>
    public async ValueTask<bool> ExistsAsync(CancellationToken cancellationToken = default)
    {
#if NETFRAMEWORK
        using var connection = new OracleConnection(configuration.ConnectionString);
#else
        await using var connection = new OracleConnection(configuration.ConnectionString);
#endif
        await connection.OpenAsync(cancellationToken);
#if NETFRAMEWORK
        using var command = connection.CreateCommand();
#else
        await using var command = connection.CreateCommand();
#endif
        command.BindByName = true;
        command.CommandText = "SELECT COUNT(*) FROM all_tables WHERE owner = NVL(:Schema, USER) AND table_name = :Table";
        command.CommandTimeout = configuration.CommandTimeout;
        command.Parameters.Add(new OracleParameter("Schema", OracleDbType.Varchar2) { Value = configuration.Schema ?? (object)DBNull.Value });
        command.Parameters.Add(new OracleParameter("Table", OracleDbType.Varchar2) { Value = GetTableName() });
        return Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture) == 1;
    }

    private async Task ExecuteAsync(OracleConnection connection, string commandText, CancellationToken cancellationToken)
    {
#if NETFRAMEWORK
        using var command = connection.CreateCommand();
#else
        await using var command = connection.CreateCommand();
#endif
        command.CommandText = commandText;
        command.CommandTimeout = configuration.CommandTimeout;
        try
        {
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (OracleException ex) when (ex.Number == 955)
        {
        }
    }

    private string GetTableName() => configuration.Table ?? "amanhecer_outbox";
    private string GetTable() => OracleStoreNames.Table(configuration.Schema, GetTableName());
    private string Name(string suffix) => OracleStoreNames.Quote(OracleStoreNames.Create(GetTableName(), suffix));

    private const string CreateTable =
        """
        CREATE TABLE {0} (
            id RAW(16) NOT NULL,
            message_id NVARCHAR2(200) NOT NULL,
            publication_name NVARCHAR2(200) NOT NULL,
            routing_key NVARCHAR2(512) NOT NULL,
            inserted_at TIMESTAMP(6) WITH TIME ZONE NOT NULL,
            visible_timeout TIMESTAMP(6) WITH TIME ZONE NULL,
            claim_token RAW(16) NULL,
            published_at TIMESTAMP(6) WITH TIME ZONE NULL,
            failed_at TIMESTAMP(6) WITH TIME ZONE NULL,
            last_error CLOB NULL,
            attempts NUMBER(10) DEFAULT 0 NOT NULL,
            payload CLOB NOT NULL,
            CONSTRAINT {1} PRIMARY KEY (id))
        """;

    private const string CreatePublicationMessageKey =
        "CREATE UNIQUE INDEX {1} ON {0} (publication_name, message_id)";
    private const string CreatePendingIndex =
        "CREATE INDEX {1} ON {0} (inserted_at, visible_timeout)";
    private const string CreatePublishedIndex = "CREATE INDEX {1} ON {0} (published_at)";
}
