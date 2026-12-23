using System;
using System.IO;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Messaging.Base.Tests.Stores;
using Amanhecer.Sqlite.Inbox;
using Microsoft.Data.Sqlite;

namespace Amanhecer.Sqlite.Tests.Inbox;

internal sealed class SqliteInboxFixture : InboxTestFixture<AmanhecerSqliteInbox>
{
    private readonly SqliteConnection _connection;
    private readonly string _databasePath;
    private readonly string _tableName;

    private SqliteInboxFixture(AmanhecerSqliteInbox inbox, SqliteConnection connection,
        string databasePath, string tableName) : base(inbox)
    {
        _connection = connection;
        _databasePath = databasePath;
        _tableName = tableName;
    }

    public static async ValueTask<InboxTestFixture<AmanhecerSqliteInbox>> CreateAsync(InboxMode mode)
    {
        var databasePath = Path.Combine(Path.GetTempPath(), $"amanhecer-inbox-{Guid.NewGuid():N}.db");
        var connectionString = $"Data Source={databasePath};Pooling=False";
        var tableName = $"amanhecer_inbox_{Guid.NewGuid():N}";
        var configuration = new AmanhecerSqliteInboxConfiguration(connectionString)
        {
            Table = tableName,
            Mode = mode,
            CommandTimeout = 30
        };
        await new AmanhecerSqliteInboxProvisioner(configuration).ProvisionAsync();
        var connection = new SqliteConnection(connectionString);
        await connection.OpenAsync();
        return new SqliteInboxFixture(new AmanhecerSqliteInbox(configuration), connection, databasePath, tableName);
    }

    public override async ValueTask StoreAtAsync(Message message, DateTimeOffset storedAt)
    {
        await StoreCommittedAsync(message);
        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);
        await using var command = _connection.CreateCommand();
        command.CommandText = $"UPDATE \"{_tableName}\" SET at = $At WHERE subscription_name = $Subscription AND message_id = $Message;";
        command.Parameters.AddWithValue("$At", storedAt.ToUniversalTime().ToString("O"));
        command.Parameters.AddWithValue("$Subscription", subscription.Name);
        command.Parameters.AddWithValue("$Message", message.Id);
        await command.ExecuteNonQueryAsync();
    }

    public override async ValueTask DisposeAsync()
    {
        try
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = $"DROP TABLE \"{_tableName}\";";
            await command.ExecuteNonQueryAsync();
        }
        finally
        {
            await _connection.DisposeAsync();
            SqliteConnection.ClearAllPools();
            File.Delete(_databasePath);
        }
    }
}
