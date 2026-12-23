using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Messaging.Inboxes;
using Microsoft.Data.SqlClient;

namespace Amanhecer.SqlServer.Inbox;

/// <summary>Creates and validates the SQL Server inbox schema, table and index.</summary>
public class AmanhecerSqlServerInboxProvisioner(AmanhecerRdsInboxConfiguration configuration)
{
    /// <summary>Creates missing inbox objects.</summary>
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
        await ExecuteAsync(connection, string.Format(CreateAtIndex, table, Name("at_idx"),
            SqlServerStoreNames.Literal(SqlServerStoreNames.Create(GetTableName(), "at_idx")),
            SqlServerStoreNames.Literal(table)), cancellationToken);
    }

    /// <summary>Determines whether the configured inbox table exists.</summary>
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

    private string GetTableName() => configuration.Table ?? "amanhecer_inbox";
    private string GetTable() => SqlServerStoreNames.Table(configuration.Schema, GetTableName());
    private string Name(string suffix) => SqlServerStoreNames.Quote(SqlServerStoreNames.Create(GetTableName(), suffix));

    private const string CreateSchema =
        "IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'{1}') EXEC(N'CREATE SCHEMA {0}');";

    private const string CreateTable =
        """
        IF OBJECT_ID(N'{2}', N'U') IS NULL
        BEGIN
            CREATE TABLE {0} (
                message_id nvarchar(200) NOT NULL,
                subscription_name nvarchar(200) NOT NULL,
                at datetimeoffset(6) NOT NULL,
                payload nvarchar(max) NULL,
                CONSTRAINT {1} PRIMARY KEY (subscription_name, message_id));
        END;
        """;

    private const string CreateAtIndex =
        """
        IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'{2}' AND object_id = OBJECT_ID(N'{3}'))
            CREATE INDEX {1} ON {0} (at);
        """;
}
