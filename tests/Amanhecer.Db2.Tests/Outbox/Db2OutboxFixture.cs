using System;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Db2.Outbox;
using Amanhecer.Db2.Tests.Inbox;
using Amanhecer.Messaging.Base.Tests.Stores;
using IBM.Data.Db2;

namespace Amanhecer.Db2.Tests.Outbox;

internal sealed class Db2OutboxFixture : OutboxTestFixture<AmanhecerDb2Outbox>
{
    private readonly DB2Connection _connection;
    private readonly string _tableName;

    private Db2OutboxFixture(AmanhecerDb2Outbox outbox, DB2Connection connection, string tableName) : base(outbox)
    {
        _connection = connection;
        _tableName = tableName;
    }

    public static async Task<Db2OutboxFixture> CreateAsync()
    {
        var tableName = $"amanhecer_outbox_{Guid.NewGuid():N}";
        var configuration = new AmanhecerDb2OutboxConfiguration(Db2InboxFixture.ConnectionString)
        {
            Table = tableName, CommandTimeout = 30
        };
        await new AmanhecerDb2OutboxProvisioner(configuration).ProvisionAsync();
        var connection = new DB2Connection(Db2InboxFixture.ConnectionString);
        await connection.OpenAsync();
        return new Db2OutboxFixture(new AmanhecerDb2Outbox(configuration), connection, tableName);
    }

    public override async ValueTask DepositAtAsync(Message message, DateTimeOffset depositedAt)
    {
        await DepositCommittedAsync(message);
        var publication = message.GetRequiredMetadata<IPublication>(MetadataName.Publication);
        await using var command = _connection.CreateCommand();
        command.CommandText = $"UPDATE \"{_tableName}\" SET inserted_at = @At WHERE publication_name = @Publication AND message_id = @Message";
        command.Parameters.Add(new DB2Parameter("@At", DB2Type.Timestamp) { Value = depositedAt.UtcDateTime });
        command.Parameters.Add(new DB2Parameter("@Publication", DB2Type.VarChar) { Value = publication.Name });
        command.Parameters.Add(new DB2Parameter("@Message", DB2Type.VarChar) { Value = message.Id });
        await command.ExecuteNonQueryAsync();
    }

    public override async ValueTask<int> CountEntriesAsync()
    {
        await using var command = _connection.CreateCommand();
        command.CommandText = $"SELECT COUNT(*) FROM \"{_tableName}\"";
        return Convert.ToInt32(await command.ExecuteScalarAsync());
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
