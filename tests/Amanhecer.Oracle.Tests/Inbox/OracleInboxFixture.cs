using System;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Messaging.Base.Tests.Stores;
using Amanhecer.Oracle.Inbox;
using Oracle.ManagedDataAccess.Client;

namespace Amanhecer.Oracle.Tests.Inbox;

internal sealed class OracleInboxFixture : InboxTestFixture<AmanhecerOracleInbox>
{
    public static readonly string ConnectionString = Environment.GetEnvironmentVariable("AMANHECER_ORACLE_CONNECTION_STRING")
        ?? "User Id=amanhecer;Password=oracle;Data Source=localhost:1521/FREEPDB1";
    private readonly OracleConnection _connection;
    private readonly string _tableName;

    private OracleInboxFixture(AmanhecerOracleInbox inbox, OracleConnection connection, string tableName) : base(inbox)
    {
        _connection = connection;
        _tableName = tableName;
    }

    public static async ValueTask<InboxTestFixture<AmanhecerOracleInbox>> CreateAsync(InboxMode mode)
    {
        var tableName = $"amanhecer_inbox_{Guid.NewGuid():N}";
        var configuration = new AmanhecerOracleInboxConfiguration(ConnectionString)
        {
            Table = tableName, Mode = mode, CommandTimeout = 30
        };
        await new AmanhecerOracleInboxProvisioner(configuration).ProvisionAsync();
        var connection = new OracleConnection(ConnectionString);
        await connection.OpenAsync();
        return new OracleInboxFixture(new AmanhecerOracleInbox(configuration), connection, tableName);
    }

    public override async ValueTask StoreAtAsync(Message message, DateTimeOffset storedAt)
    {
        await StoreCommittedAsync(message);
        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);
        await using var command = _connection.CreateCommand();
        command.BindByName = true;
        command.CommandText = $"UPDATE \"{_tableName}\" SET at = :At WHERE subscription_name = :Subscription AND message_id = :Message";
        command.Parameters.Add(new OracleParameter("At", OracleDbType.TimeStampTZ) { Value = storedAt });
        command.Parameters.Add(new OracleParameter("Subscription", OracleDbType.NVarchar2) { Value = subscription.Name });
        command.Parameters.Add(new OracleParameter("Message", OracleDbType.NVarchar2) { Value = message.Id });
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
