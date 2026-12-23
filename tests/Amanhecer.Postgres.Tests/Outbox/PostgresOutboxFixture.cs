using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Messaging.Base.Tests.Stores;
using Amanhecer.Postgres.Outbox;
using NSubstitute;
using Npgsql;

namespace Amanhecer.Postgres.Tests.Outbox;

internal sealed class PostgresOutboxFixture : OutboxTestFixture<AmanhecerPostgresOutbox>
{
    public static readonly string ConnectionString =
        Environment.GetEnvironmentVariable("AMANHECER_POSTGRES_CONNECTION_STRING")
        ?? "Host=localhost;Database=amanhecer;Username=postgres;Password=postgres";

    private readonly NpgsqlConnection _connection;

    private PostgresOutboxFixture(AmanhecerPostgresOutbox outbox, NpgsqlConnection connection, string tableName)
        : base(outbox)
    {
        _connection = connection;
        TableName = tableName;
    }

    public AmanhecerPostgresOutbox Outbox => Store;

    public string TableName { get; }

    public static async Task<PostgresOutboxFixture> CreateAsync()
    {
        var tableName = $"amanhecer_outbox_tests_{Guid.NewGuid():N}";
        var configuration = new AmanhecerPostgresOutboxConfiguration(ConnectionString)
        {
            Table = tableName,
            CommandTimeout = 5
        };
        await new AmanhecerPostgresOutboxProvisioner(configuration).ProvisionAsync();
        var connection = new NpgsqlConnection(ConnectionString);
        await connection.OpenAsync();

        return new PostgresOutboxFixture(new AmanhecerPostgresOutbox(configuration), connection, tableName);
    }

    public new static Message CreateMessage(string? messageId = null, string publicationName = "tests.publication")
    {
        var publication = Substitute.For<IPublication>();
        publication.Name.Returns(publicationName);
        publication.RoutingKey.Returns($"routing.{publicationName}");

        var message = new Message
        {
            Id = messageId ?? Guid.NewGuid().ToString(),
            Type = "tests.type",
            Subject = "tests.subject",
            Payload = "hello outbox"u8.ToArray(),
            ContentType = new System.Net.Mime.ContentType("application/json")
        };
        message.Metadata[MetadataName.Publication] = publication;

        return message;
    }

    public override async ValueTask DepositAtAsync(Message message, DateTimeOffset depositedAt)
    {
        await DepositCommittedAsync(message);
        var publication = message.GetRequiredMetadata<IPublication>(MetadataName.Publication);
        await ExecuteAsync(
            """
            UPDATE {Table} SET "inserted_at" = @DepositedAt
            WHERE "publication_name" = @PublicationName AND "message_id" = @MessageId;
            """,
            new NpgsqlParameter("@DepositedAt", depositedAt),
            new NpgsqlParameter("@PublicationName", publication.Name),
            new NpgsqlParameter("@MessageId", message.Id));
    }

    public async Task<int> ExecuteAsync(string sql, params NpgsqlParameter[] parameters)
    {
        await using var command = _connection.CreateCommand();
        command.CommandText = sql.Replace("{Table}", TableName);
        foreach (var parameter in parameters)
        {
            command.Parameters.Add(parameter);
        }

        return await command.ExecuteNonQueryAsync();
    }

    public async Task<long> CountRowsAsync()
    {
        await using var command = _connection.CreateCommand();
        command.CommandText = $"SELECT COUNT(*) FROM \"public\".\"{TableName}\"";

        return (long)(await command.ExecuteScalarAsync())!;
    }

    public override async ValueTask<int> CountEntriesAsync()
    {
        return (int)await CountRowsAsync();
    }

    public async Task<object?> ReadColumnAsync(string column, string messageId)
    {
        await using var command = _connection.CreateCommand();
        command.CommandText = $"SELECT \"{column}\" FROM \"public\".\"{TableName}\" WHERE \"message_id\" = @MessageId";
        command.Parameters.AddWithValue("@MessageId", messageId);

        var result = await command.ExecuteScalarAsync();

        return result is DBNull ? null : result;
    }

    public override async ValueTask DisposeAsync()
    {
        try
        {
            await ExecuteAsync($"DROP TABLE \"public\".\"{TableName}\";");
        }
        finally
        {
            await _connection.DisposeAsync();
        }
    }
}
