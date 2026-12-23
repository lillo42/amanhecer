using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Messaging.Inboxes;
using Oracle.ManagedDataAccess.Client;

namespace Amanhecer.Oracle.Inbox;

/// <summary>Creates and validates Oracle inbox objects in a pre-existing schema.</summary>
public class AmanhecerOracleInboxProvisioner(AmanhecerRdsInboxConfiguration configuration)
{
    /// <summary>Creates missing inbox objects.</summary>
    public async ValueTask ProvisionAsync(CancellationToken cancellationToken = default)
    {
#if NETFRAMEWORK
        using var connection = new OracleConnection(configuration.ConnectionString);
#else
        await using var connection = new OracleConnection(configuration.ConnectionString);
#endif
        await connection.OpenAsync(cancellationToken);
        await ExecuteAsync(connection, string.Format(CreateTable, GetTable(), Name("pkey")), true, cancellationToken);
        await ExecuteAsync(connection, string.Format(CreateAtIndex, GetTable(), Name("at_idx")), true, cancellationToken);
    }

    /// <summary>Determines whether the configured inbox table exists.</summary>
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

    private async Task ExecuteAsync(OracleConnection connection, string commandText, bool ignoreExisting,
        CancellationToken cancellationToken)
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
        catch (OracleException ex) when (ignoreExisting && ex.Number == 955)
        {
        }
    }

    private string GetTableName() => configuration.Table ?? "amanhecer_inbox";
    private string GetTable() => OracleStoreNames.Table(configuration.Schema, GetTableName());
    private string Name(string suffix) => OracleStoreNames.Quote(OracleStoreNames.Create(GetTableName(), suffix));

    private const string CreateTable =
        """
        CREATE TABLE {0} (
            message_id NVARCHAR2(200) NOT NULL,
            subscription_name NVARCHAR2(200) NOT NULL,
            at TIMESTAMP(6) WITH TIME ZONE NOT NULL,
            payload CLOB NULL,
            CONSTRAINT {1} PRIMARY KEY (subscription_name, message_id))
        """;

    private const string CreateAtIndex = "CREATE INDEX {1} ON {0} (at)";
}
