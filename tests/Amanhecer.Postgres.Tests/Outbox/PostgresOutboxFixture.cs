using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Postgres.Outbox;
using NSubstitute;
using Npgsql;

namespace Amanhecer.Postgres.Tests.Outbox;

/// <summary>
/// Builds an <see cref="AmanhecerPostgresOutbox"/> over a throwaway table: each fixture
/// creates a uniquely named outbox table (the schema contract documented on the outbox's
/// remarks — there is no provisioner to lean on) and drops it on disposal, so tests stay
/// isolated and can run in parallel.
/// </summary>
internal sealed class PostgresOutboxFixture : IAsyncDisposable
{
    /// <summary>
    /// The connection string of the database the tests run against. Defaults to the
    /// database started by the repository's docker-compose-postgres.yaml (or the CI's
    /// service container); override with the AMANHECER_POSTGRES_CONNECTION_STRING
    /// environment variable.
    /// </summary>
    public static readonly string ConnectionString =
        Environment.GetEnvironmentVariable("AMANHECER_POSTGRES_CONNECTION_STRING")
        ?? "Host=localhost;Database=amanhecer;Username=postgres;Password=postgres";

    private readonly NpgsqlConnection _connection;

    private PostgresOutboxFixture(AmanhecerPostgresOutbox outbox, NpgsqlConnection connection, string tableName)
    {
        Outbox = outbox;
        _connection = connection;
        TableName = tableName;
    }

    /// <summary>
    /// Gets the outbox the test drives.
    /// </summary>
    public AmanhecerPostgresOutbox Outbox { get; }

    /// <summary>
    /// Gets the name of the table the fixture created for the test.
    /// </summary>
    public string TableName { get; }

    /// <summary>
    /// Creates the fixture: opens a connection, creates the outbox table with the schema
    /// contract the outbox documents, and builds the outbox over it.
    /// </summary>
    /// <returns>The fixture; disposed once the test has run.</returns>
    public static async Task<PostgresOutboxFixture> CreateAsync()
    {
        var tableName = $"amanhecer_outbox_tests_{Guid.NewGuid():N}";

        var connection = new NpgsqlConnection(ConnectionString);
        await connection.OpenAsync();

        await ExecuteAsync(connection,
            $"""
            CREATE TABLE "public"."{tableName}" (
                "message_id" text NOT NULL,
                "publication_name" text NOT NULL,
                "inserted_at" timestamptz NOT NULL DEFAULT clock_timestamp(),
                "visible_timeout" timestamptz NULL,
                "attempts" int NOT NULL DEFAULT 0,
                "payload" jsonb NULL,
                CONSTRAINT "{tableName}_pkey" PRIMARY KEY ("publication_name", "message_id")
            );
            CREATE INDEX "{tableName}_pending_idx"
                ON "public"."{tableName}" ("inserted_at")
                WHERE "visible_timeout" IS NULL;
            """);

        var configuration = new AmanhecerPostgresOutboxConfiguration(ConnectionString)
        {
            Table = tableName,
            CommandTimeout = 5
        };

        return new PostgresOutboxFixture(new AmanhecerPostgresOutbox(configuration), connection, tableName);
    }

    /// <summary>
    /// Creates a message carrying the publication metadata the deposit resolves the
    /// publication name from, ready to be deposited.
    /// </summary>
    /// <param name="messageId">The message id; defaults to a random UUID.</param>
    /// <param name="publicationName">The publication the message is deposited for.</param>
    /// <returns>The message to deposit.</returns>
    public static Message CreateMessage(string? messageId = null, string publicationName = "tests.publication")
    {
        var publication = Substitute.For<IPublication>();
        publication.Name.Returns(publicationName);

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

    /// <summary>
    /// Runs a SQL statement directly on the fixture's connection, for assertions on rows
    /// and for nudging the store into a state the outbox's own API cannot produce (a
    /// lapsed claim, a staggered deposit time).
    /// </summary>
    /// <param name="sql">The SQL to run; the table is referenced as {Table}.</param>
    /// <param name="parameters">The parameters the SQL references.</param>
    /// <returns>The number of affected rows.</returns>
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

    /// <summary>
    /// Counts the outbox entries currently stored.
    /// </summary>
    /// <returns>The number of rows in the fixture's outbox table.</returns>
    public async Task<long> CountRowsAsync()
    {
        await using var command = _connection.CreateCommand();
        command.CommandText = $"SELECT COUNT(*) FROM \"public\".\"{TableName}\"";

        return (long)(await command.ExecuteScalarAsync())!;
    }

    /// <summary>
    /// Reads a single text column of the entry stored for a message id, so tests can
    /// assert the columns the outbox stamps behind its API.
    /// </summary>
    /// <param name="column">The column to read.</param>
    /// <param name="messageId">The message id the entry is keyed by.</param>
    /// <returns>The column value; <c>null</c> when the entry does not exist.</returns>
    public async Task<object?> ReadColumnAsync(string column, string messageId)
    {
        await using var command = _connection.CreateCommand();
        command.CommandText = $"SELECT \"{column}\" FROM \"public\".\"{TableName}\" WHERE \"message_id\" = @MessageId";
        command.Parameters.AddWithValue("@MessageId", messageId);

        // A SQL NULL surfaces as DBNull.Value; tests expect null.
        var result = await command.ExecuteScalarAsync();

        return result is DBNull ? null : result;
    }

    /// <summary>
    /// Drops the fixture's table and closes the connection.
    /// </summary>
    /// <returns>A <see cref="ValueTask"/> that completes when the fixture is disposed.</returns>
    public async ValueTask DisposeAsync()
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

    private static async Task<int> ExecuteAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = connection.CreateCommand();
        command.CommandText = sql;

        return await command.ExecuteNonQueryAsync();
    }
}
