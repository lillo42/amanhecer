using System;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Messaging.Base.Tests.Stores;
using Amanhecer.SqlServer.Outbox;
using Amanhecer.SqlServer.Tests.Inbox;
using Microsoft.Data.SqlClient;

namespace Amanhecer.SqlServer.Tests.Outbox;

internal sealed class SqlServerOutboxFixture : OutboxTestFixture<AmanhecerSqlServerOutbox>
{
    private readonly SqlConnection _connection;
    private readonly string _tableName;

    private SqlServerOutboxFixture(AmanhecerSqlServerOutbox outbox, SqlConnection connection, string tableName) : base(outbox)
    {
        _connection = connection;
        _tableName = tableName;
    }

    public static async Task<SqlServerOutboxFixture> CreateAsync()
    {
        var tableName = $"amanhecer_outbox_{Guid.NewGuid():N}";
        var configuration = new AmanhecerSqlServerOutboxConfiguration(SqlServerInboxFixture.ConnectionString)
        {
            Table = tableName, CommandTimeout = 30
        };
        await new AmanhecerSqlServerOutboxProvisioner(configuration).ProvisionAsync();
        var connection = new SqlConnection(SqlServerInboxFixture.ConnectionString);
        await connection.OpenAsync();
        return new SqlServerOutboxFixture(new AmanhecerSqlServerOutbox(configuration), connection, tableName);
    }

    public override async ValueTask DepositAtAsync(Message message, DateTimeOffset depositedAt)
    {
        await DepositCommittedAsync(message);
        var publication = message.GetRequiredMetadata<IPublication>(MetadataName.Publication);
        await using var command = _connection.CreateCommand();
        command.CommandText = $"UPDATE [dbo].[{_tableName}] SET inserted_at = @At WHERE publication_name = @Publication AND message_id = @Message;";
        command.Parameters.AddWithValue("@At", depositedAt);
        command.Parameters.AddWithValue("@Publication", publication.Name);
        command.Parameters.AddWithValue("@Message", message.Id);
        await command.ExecuteNonQueryAsync();
    }

    public override async ValueTask<int> CountEntriesAsync()
    {
        await using var command = _connection.CreateCommand();
        command.CommandText = $"SELECT COUNT(*) FROM [dbo].[{_tableName}];";
        return Convert.ToInt32(await command.ExecuteScalarAsync());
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
