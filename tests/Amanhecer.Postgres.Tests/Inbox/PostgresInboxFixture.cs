using System;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Messaging.Base.Tests.Stores;
using Amanhecer.Postgres.Inbox;
using Npgsql;

namespace Amanhecer.Postgres.Tests.Inbox;

internal sealed class PostgresInboxFixture : InboxTestFixture<AmanhecerPostgresInbox>
{
    private static readonly string ConnectionString =
        Environment.GetEnvironmentVariable("AMANHECER_POSTGRES_CONNECTION_STRING")
        ?? "Host=localhost;Database=amanhecer;Username=postgres;Password=postgres";

    private readonly NpgsqlConnection _connection;
    private readonly string _tableName;

    private PostgresInboxFixture(
        AmanhecerPostgresInbox inbox,
        NpgsqlConnection connection,
        string tableName) : base(inbox)
    {
        _connection = connection;
        _tableName = tableName;
    }

    public static async ValueTask<InboxTestFixture<AmanhecerPostgresInbox>> CreateAsync(InboxMode mode)
    {
        var tableName = $"amanhecer_inbox_tests_{Guid.NewGuid():N}";
        var configuration = new AmanhecerPostgresInboxConfiguration(ConnectionString)
        {
            Table = tableName,
            Mode = mode,
            CommandTimeout = 5
        };
        await new AmanhecerPostgresInboxProvisioner(configuration).ProvisionAsync();
        var connection = new NpgsqlConnection(ConnectionString);
        await connection.OpenAsync();

        return new PostgresInboxFixture(new AmanhecerPostgresInbox(configuration), connection, tableName);
    }

    public override async ValueTask StoreAtAsync(Message message, DateTimeOffset storedAt)
    {
        await StoreCommittedAsync(message);
        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);
        await using var command = _connection.CreateCommand();
        command.CommandText = $"""
            UPDATE "public"."{_tableName}" SET "at" = @StoredAt
            WHERE "subscription_name" = @SubscriptionName AND "message_id" = @MessageId;
            """;
        command.Parameters.AddWithValue("@StoredAt", storedAt);
        command.Parameters.AddWithValue("@SubscriptionName", subscription.Name);
        command.Parameters.AddWithValue("@MessageId", message.Id);
        await command.ExecuteNonQueryAsync();
    }

    public override async ValueTask DisposeAsync()
    {
        try
        {
            await using var command = _connection.CreateCommand();
            command.CommandText = $"DROP TABLE \"public\".\"{_tableName}\";";
            await command.ExecuteNonQueryAsync();
        }
        finally
        {
            await _connection.DisposeAsync();
        }
    }
}
