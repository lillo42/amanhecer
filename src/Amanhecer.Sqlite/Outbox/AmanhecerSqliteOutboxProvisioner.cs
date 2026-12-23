using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Messaging.Outboxes;
using Microsoft.Data.Sqlite;

namespace Amanhecer.Sqlite.Outbox;

/// <summary>Creates and validates the SQLite outbox table and indexes.</summary>
public class AmanhecerSqliteOutboxProvisioner(AmanhecerRdsOutboxConfiguration configuration)
{
    /// <summary>Creates the table and indexes when they do not exist.</summary>
    public async ValueTask ProvisionAsync(CancellationToken cancellationToken = default)
    {
        using var connection = new SqliteConnection(configuration.ConnectionString);
        await connection.OpenAsync(cancellationToken);
        var table = GetTable();
        await ExecuteAsync(connection, string.Format(CreateTable, table,
            Name("pkey")), cancellationToken);
        await ExecuteAsync(connection, string.Format(CreatePublicationMessageKey,
            table, Name("publication_message_key")), cancellationToken);
        await ExecuteAsync(connection, string.Format(CreatePendingIndex,
            table, Name("pending_idx")), cancellationToken);
        await ExecuteAsync(connection, string.Format(CreatePublishedIndex,
            table, Name("published_idx")), cancellationToken);
    }

    /// <summary>Determines whether the configured outbox table exists.</summary>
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

    private string GetTableName() => configuration.Table ?? "amanhecer_outbox";

    private string GetTable() => SqliteStoreNames.Table(configuration.Schema, GetTableName());

    private string Name(string suffix) => SqliteStoreNames.Quote(
        SqliteStoreNames.Create(configuration.Table ?? "amanhecer_outbox", suffix));

    private const string CreateTable =
        """
        CREATE TABLE IF NOT EXISTS {0} (
            id TEXT NOT NULL,
            message_id TEXT NOT NULL,
            publication_name TEXT NOT NULL,
            routing_key TEXT NOT NULL,
            inserted_at TEXT NOT NULL,
            visible_timeout TEXT NULL,
            claim_token TEXT NULL,
            published_at TEXT NULL,
            failed_at TEXT NULL,
            last_error TEXT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            payload TEXT NOT NULL,
            CONSTRAINT {1} PRIMARY KEY (id));
        """;

    private const string CreatePublicationMessageKey =
        "CREATE UNIQUE INDEX IF NOT EXISTS {1} ON {0} (publication_name, message_id);";

    private const string CreatePendingIndex =
        """
        CREATE INDEX IF NOT EXISTS {1} ON {0} (inserted_at, visible_timeout)
        WHERE published_at IS NULL AND failed_at IS NULL;
        """;

    private const string CreatePublishedIndex =
        "CREATE INDEX IF NOT EXISTS {1} ON {0} (published_at) WHERE published_at IS NOT NULL;";
}
