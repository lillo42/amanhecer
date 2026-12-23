using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Messaging.Inboxes;
using Microsoft.Data.Sqlite;

namespace Amanhecer.Sqlite.Inbox;

/// <summary>Creates and validates the SQLite inbox table and indexes.</summary>
public class AmanhecerSqliteInboxProvisioner(AmanhecerRdsInboxConfiguration configuration)
{
    /// <summary>Creates the table and indexes when they do not exist.</summary>
    public async ValueTask ProvisionAsync(CancellationToken cancellationToken = default)
    {
        using var connection = new SqliteConnection(configuration.ConnectionString);
        await connection.OpenAsync(cancellationToken);
        var table = GetTable();
        await ExecuteAsync(connection, string.Format(CreateTable, table,
            SqliteStoreNames.Quote(SqliteStoreNames.Create(GetTableName(), "pkey"))), cancellationToken);
        await ExecuteAsync(connection, string.Format(CreateAtIndex, table,
            SqliteStoreNames.Quote(SqliteStoreNames.Create(GetTableName(), "at_idx"))), cancellationToken);
    }

    /// <summary>Determines whether the configured inbox table exists.</summary>
    public async ValueTask<bool> ExistsAsync(CancellationToken cancellationToken = default)
    {
        using var connection = new SqliteConnection(configuration.ConnectionString);
        await connection.OpenAsync(cancellationToken);
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = $Table);";
        command.CommandTimeout = configuration.CommandTimeout;
        command.Parameters.AddWithValue("$Table", GetTableName());
        return (long)(await command.ExecuteScalarAsync(cancellationToken))! == 1;
    }

    private async Task ExecuteAsync(
        SqliteConnection connection, string commandText, CancellationToken cancellationToken)
    {
        using var command = connection.CreateCommand();
        command.CommandText = commandText;
        command.CommandTimeout = configuration.CommandTimeout;
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private string GetTableName() => configuration.Table ?? "amanhecer_inbox";

    private string GetTable() => SqliteStoreNames.Table(configuration.Schema, GetTableName());

    private const string CreateTable =
        """
        CREATE TABLE IF NOT EXISTS {0} (
            message_id TEXT NOT NULL,
            subscription_name TEXT NOT NULL,
            at TEXT NOT NULL,
            payload TEXT NULL,
            CONSTRAINT {1} PRIMARY KEY (subscription_name, message_id));
        """;

    private const string CreateAtIndex = "CREATE INDEX IF NOT EXISTS {1} ON {0} (at);";
}
