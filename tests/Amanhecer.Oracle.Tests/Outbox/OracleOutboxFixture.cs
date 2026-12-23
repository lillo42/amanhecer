using System;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Messaging.Base.Tests.Stores;
using Amanhecer.Oracle.Outbox;
using Amanhecer.Oracle.Tests.Inbox;
using Oracle.ManagedDataAccess.Client;

namespace Amanhecer.Oracle.Tests.Outbox;

internal sealed class OracleOutboxFixture : OutboxTestFixture<AmanhecerOracleOutbox>
{
    private readonly OracleConnection _connection;
    private readonly string _tableName;

    private OracleOutboxFixture(AmanhecerOracleOutbox outbox, OracleConnection connection, string tableName) : base(outbox)
    {
        _connection = connection;
        _tableName = tableName;
    }

    public static async Task<OracleOutboxFixture> CreateAsync()
    {
        var tableName = $"amanhecer_outbox_{Guid.NewGuid():N}";
        var configuration = new AmanhecerOracleOutboxConfiguration(OracleInboxFixture.ConnectionString)
        {
            Table = tableName, CommandTimeout = 30
        };
        await new AmanhecerOracleOutboxProvisioner(configuration).ProvisionAsync();
        var connection = new OracleConnection(OracleInboxFixture.ConnectionString);
        await connection.OpenAsync();
        return new OracleOutboxFixture(new AmanhecerOracleOutbox(configuration), connection, tableName);
    }

    public override async ValueTask DepositAtAsync(Message message, DateTimeOffset depositedAt)
    {
        await DepositCommittedAsync(message);
        var publication = message.GetRequiredMetadata<IPublication>(MetadataName.Publication);
        await using var command = _connection.CreateCommand();
        command.BindByName = true;
        command.CommandText = $"UPDATE \"{_tableName}\" SET inserted_at = :At WHERE publication_name = :Publication AND message_id = :Message";
        command.Parameters.Add(new OracleParameter("At", OracleDbType.TimeStampTZ) { Value = depositedAt });
        command.Parameters.Add(new OracleParameter("Publication", OracleDbType.NVarchar2) { Value = publication.Name });
        command.Parameters.Add(new OracleParameter("Message", OracleDbType.NVarchar2) { Value = message.Id });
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
