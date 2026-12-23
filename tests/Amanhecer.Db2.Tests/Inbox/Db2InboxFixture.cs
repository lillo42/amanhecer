using System;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Db2.Inbox;
using Amanhecer.Messaging.Base.Tests.Stores;
using IBM.Data.Db2;

namespace Amanhecer.Db2.Tests.Inbox;

internal sealed class Db2InboxFixture : InboxTestFixture<AmanhecerDb2Inbox>
{
    public static readonly string ConnectionString = Environment.GetEnvironmentVariable("AMANHECER_DB2_CONNECTION_STRING")
        ?? "Server=localhost:50000;Database=AMANHEC;User ID=db2inst1;Password=db2-password";
    private readonly DB2Connection _connection;
    private readonly string _tableName;

    private Db2InboxFixture(AmanhecerDb2Inbox inbox, DB2Connection connection, string tableName) : base(inbox)
    {
        _connection = connection;
        _tableName = tableName;
    }

    public static async ValueTask<InboxTestFixture<AmanhecerDb2Inbox>> CreateAsync(InboxMode mode)
    {
        var tableName = $"amanhecer_inbox_{Guid.NewGuid():N}";
        var configuration = new AmanhecerDb2InboxConfiguration(ConnectionString)
        {
            Table = tableName, Mode = mode, CommandTimeout = 30
        };
        await new AmanhecerDb2InboxProvisioner(configuration).ProvisionAsync();
        var connection = new DB2Connection(ConnectionString);
        await connection.OpenAsync();
        return new Db2InboxFixture(new AmanhecerDb2Inbox(configuration), connection, tableName);
    }

    public override async ValueTask StoreAtAsync(Message message, DateTimeOffset storedAt)
    {
        await StoreCommittedAsync(message);
        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);
        await using var command = _connection.CreateCommand();
        command.CommandText = $"UPDATE \"{_tableName}\" SET at = @At WHERE subscription_name = @Subscription AND message_id = @Message";
        command.Parameters.Add(new DB2Parameter("@At", DB2Type.Timestamp) { Value = storedAt.UtcDateTime });
        command.Parameters.Add(new DB2Parameter("@Subscription", DB2Type.VarChar) { Value = subscription.Name });
        command.Parameters.Add(new DB2Parameter("@Message", DB2Type.VarChar) { Value = message.Id });
        await command.ExecuteNonQueryAsync();
    }

    public override async ValueTask DisposeAsync()
    {
        try
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = $"DROP TABLE \"{_tableName}\"";
            await command.ExecuteNonQueryAsync();
        }
        finally { await _connection.DisposeAsync(); }
    }
}
