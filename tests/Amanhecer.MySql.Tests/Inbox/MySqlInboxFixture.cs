using System;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Messaging.Base.Tests.Stores;
using Amanhecer.MySql.Inbox;
using MySqlConnector;

namespace Amanhecer.MySql.Tests.Inbox;

internal sealed class MySqlInboxFixture : InboxTestFixture<AmanhecerMySqlInbox>
{
    public static readonly string ConnectionString = Environment.GetEnvironmentVariable("AMANHECER_MYSQL_CONNECTION_STRING")
        ?? "Server=localhost;Port=3306;Database=amanhecer;User ID=root;Password=mysql";
    private readonly MySqlConnection _connection;
    private readonly string _tableName;

    private MySqlInboxFixture(AmanhecerMySqlInbox inbox, MySqlConnection connection, string tableName) : base(inbox)
    {
        _connection = connection;
        _tableName = tableName;
    }

    public static async ValueTask<InboxTestFixture<AmanhecerMySqlInbox>> CreateAsync(InboxMode mode)
    {
        var tableName = $"amanhecer_inbox_{Guid.NewGuid():N}";
        var configuration = new AmanhecerMySqlInboxConfiguration(ConnectionString)
        {
            Table = tableName, Mode = mode, CommandTimeout = 30
        };
        await new AmanhecerMySqlInboxProvisioner(configuration).ProvisionAsync();
        var connection = new MySqlConnection(ConnectionString);
        await connection.OpenAsync();
        return new MySqlInboxFixture(new AmanhecerMySqlInbox(configuration), connection, tableName);
    }

    public override async ValueTask StoreAtAsync(Message message, DateTimeOffset storedAt)
    {
        await StoreCommittedAsync(message);
        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);
        await using var command = _connection.CreateCommand();
        command.CommandText = $"UPDATE `{_tableName}` SET at = @At WHERE subscription_name = @Subscription AND message_id = @Message;";
        command.Parameters.AddWithValue("@At", storedAt.UtcDateTime);
        command.Parameters.AddWithValue("@Subscription", subscription.Name);
        command.Parameters.AddWithValue("@Message", message.Id);
        await command.ExecuteNonQueryAsync();
    }

    public override async ValueTask DisposeAsync()
    {
        try
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = $"DROP TABLE `{_tableName}`;";
            await command.ExecuteNonQueryAsync();
        }
        finally { await _connection.DisposeAsync(); }
    }
}
