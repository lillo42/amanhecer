using System;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Messaging.Base.Tests.Stores;
using Amanhecer.SqlServer.Inbox;
using Microsoft.Data.SqlClient;

namespace Amanhecer.SqlServer.Tests.Inbox;

internal sealed class SqlServerInboxFixture : InboxTestFixture<AmanhecerSqlServerInbox>
{
    public static readonly string ConnectionString = Environment.GetEnvironmentVariable("AMANHECER_SQLSERVER_CONNECTION_STRING")
        ?? "Server=127.0.0.1,1433;Database=amanhecer;User Id=sa;Password=Amanhecer!Test123;TrustServerCertificate=True";
    private readonly SqlConnection _connection;
    private readonly string _tableName;

    private SqlServerInboxFixture(AmanhecerSqlServerInbox inbox, SqlConnection connection, string tableName) : base(inbox)
    {
        _connection = connection;
        _tableName = tableName;
    }

    public static async ValueTask<InboxTestFixture<AmanhecerSqlServerInbox>> CreateAsync(InboxMode mode)
    {
        var tableName = $"amanhecer_inbox_{Guid.NewGuid():N}";
        var configuration = new AmanhecerSqlServerInboxConfiguration(ConnectionString)
        {
            Table = tableName, Mode = mode, CommandTimeout = 30
        };
        await new AmanhecerSqlServerInboxProvisioner(configuration).ProvisionAsync();
        var connection = new SqlConnection(ConnectionString);
        await connection.OpenAsync();
        return new SqlServerInboxFixture(new AmanhecerSqlServerInbox(configuration), connection, tableName);
    }

    public override async ValueTask StoreAtAsync(Message message, DateTimeOffset storedAt)
    {
        await StoreCommittedAsync(message);
        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);
        await using var command = _connection.CreateCommand();
        command.CommandText = $"UPDATE [dbo].[{_tableName}] SET at = @At WHERE subscription_name = @Subscription AND message_id = @Message;";
        command.Parameters.AddWithValue("@At", storedAt);
        command.Parameters.AddWithValue("@Subscription", subscription.Name);
        command.Parameters.AddWithValue("@Message", message.Id);
        await command.ExecuteNonQueryAsync();
    }

    public override async ValueTask DisposeAsync()
    {
        try
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = $"DROP TABLE [dbo].[{_tableName}];";
            await command.ExecuteNonQueryAsync();
        }
        finally
        {
            await _connection.DisposeAsync();
        }
    }
}
