using System;
using System.IO;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Messaging.Base.Tests.Stores;
using Amanhecer.Sqlite.Outbox;
using Microsoft.Data.Sqlite;

namespace Amanhecer.Sqlite.Tests.Outbox;

internal sealed class SqliteOutboxFixture : OutboxTestFixture<AmanhecerSqliteOutbox>
{
    private readonly SqliteConnection _connection;
    private readonly string _databasePath;
    private readonly string _tableName;

    private SqliteOutboxFixture(AmanhecerSqliteOutbox outbox, SqliteConnection connection,
        string databasePath, string tableName) : base(outbox)
    {
        _connection = connection;
        _databasePath = databasePath;
        _tableName = tableName;
    }

    public static async Task<SqliteOutboxFixture> CreateAsync()
    {
        var databasePath = Path.Combine(Path.GetTempPath(), $"amanhecer-outbox-{Guid.NewGuid():N}.db");
        var connectionString = $"Data Source={databasePath};Pooling=False;Default Timeout=30";
        var tableName = $"amanhecer_outbox_{Guid.NewGuid():N}";
        var configuration = new AmanhecerSqliteOutboxConfiguration(connectionString)
        {
            Table = tableName,
            CommandTimeout = 30
        };
        await new AmanhecerSqliteOutboxProvisioner(configuration).ProvisionAsync();
        var connection = new SqliteConnection(connectionString);
        await connection.OpenAsync();
        return new SqliteOutboxFixture(new AmanhecerSqliteOutbox(configuration), connection, databasePath, tableName);
    }

    public override async ValueTask DepositAtAsync(Message message, DateTimeOffset depositedAt)
    {
        await DepositCommittedAsync(message);
        var publication = message.GetRequiredMetadata<IPublication>(MetadataName.Publication);
        await using var command = _connection.CreateCommand();
        command.CommandText = $"UPDATE \"{_tableName}\" SET inserted_at = $At WHERE publication_name = $Publication AND message_id = $Message;";
        command.Parameters.AddWithValue("$At", depositedAt.ToUniversalTime().ToString("O"));
        command.Parameters.AddWithValue("$Publication", publication.Name);
        command.Parameters.AddWithValue("$Message", message.Id);
        await command.ExecuteNonQueryAsync();
    }

    public override async ValueTask<int> CountEntriesAsync()
    {
        await using var command = _connection.CreateCommand();
        command.CommandText = $"SELECT COUNT(*) FROM \"{_tableName}\";";
        return Convert.ToInt32(await command.ExecuteScalarAsync());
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
