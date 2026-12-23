using System;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Messaging.Outboxes;
using Npgsql;

namespace Amanhecer.Postgres.Outbox;

/// <summary>
/// Provisions the PostgreSQL schema, table and indexes an
/// <see cref="AmanhecerPostgresOutbox"/> relies on, creating each object only when it does
/// not exist. Run at startup (or in a migration) before publishing: the primary key identifies
/// each entry, and the unique index on <c>(publication_name, message_id)</c> arbitrates
/// deposit deduplication until retention cleanup removes the entry.
/// </summary>
/// <param name="configuration">The configuration of the outbox whose store is provisioned.</param>
public partial class AmanhecerPostgresOutboxProvisioner(AmanhecerRdsOutboxConfiguration configuration)
{
    /// <summary>
    /// Creates the outbox schema (when configured), table and indexes when they do not
    /// exist. Safe to run on every startup.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>A <see cref="ValueTask"/> that completes when the store is provisioned.</returns>
    public async ValueTask ProvisionAsync(CancellationToken cancellationToken = default)
    {
#if NETFRAMEWORK || NETSTANDARD
        using var connection = new NpgsqlConnection(configuration.ConnectionString);
#else
        await using var connection = new NpgsqlConnection(configuration.ConnectionString);
#endif
        await connection.OpenAsync(cancellationToken);

        var schema = GetSchema();

        if (!string.Equals(schema, "public", StringComparison.OrdinalIgnoreCase))
        {
            await ExecuteAsync(connection, string.Format(CreateSchema, schema), cancellationToken);
        }

        await ExecuteAsync(connection, string.Format(CreateTable, schema, GetTable(),
            PostgresStoreNames.Create(GetTable(), "pkey")), cancellationToken);
        await ExecuteAsync(connection, string.Format(CreatePublicationMessageKey, schema, GetTable(),
            PostgresStoreNames.Create(GetTable(), "publication_message_key")), cancellationToken);
        await ExecuteAsync(connection, string.Format(CreatePendingIndex, schema, GetTable(),
            PostgresStoreNames.Create(GetTable(), "pending_idx")), cancellationToken);
        await ExecuteAsync(connection, string.Format(CreatePublishedIndex, schema, GetTable(),
            PostgresStoreNames.Create(GetTable(), "published_idx")), cancellationToken);
    }

    /// <summary>
    /// Determines whether the outbox table exists in the configured schema. The schema
    /// itself is not required to exist: a missing schema means a missing table.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns><c>true</c> when the table exists; otherwise <c>false</c>.</returns>
    public async ValueTask<bool> ExistsAsync(CancellationToken cancellationToken = default)
    {
#if NETFRAMEWORK || NETSTANDARD
        using var connection = new NpgsqlConnection(configuration.ConnectionString);
#else
        await using var connection = new NpgsqlConnection(configuration.ConnectionString);
#endif
        await connection.OpenAsync(cancellationToken);

#if NETFRAMEWORK || NETSTANDARD
        using var command = connection.CreateCommand();
#else
        await using var command = connection.CreateCommand();
#endif
        command.CommandText = Exists;
        command.CommandTimeout = configuration.CommandTimeout;
        command.Parameters.AddWithValue("@Schema", GetSchema());
        command.Parameters.AddWithValue("@Table", GetTable());

        var result = await command.ExecuteScalarAsync(cancellationToken);

        return result is bool exists && exists;
    }

    private async Task ExecuteAsync(NpgsqlConnection connection, string commandText, CancellationToken cancellationToken)
    {
#if NETFRAMEWORK || NETSTANDARD
        using var command = connection.CreateCommand();
#else
        await using var command = connection.CreateCommand();
#endif
        command.CommandText = commandText;
        command.CommandTimeout = configuration.CommandTimeout;
        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    private string GetSchema() => configuration.Schema ?? "public";

    private string GetTable() => configuration.Table ?? "amanhecer_outbox";

    private const string CreateSchema =
        """
        CREATE SCHEMA IF NOT EXISTS "{0}";
        """;

    private const string CreateTable =
        """
        CREATE TABLE IF NOT EXISTS "{0}"."{1}" (
            "id" uuid NOT NULL,
            "message_id" text NOT NULL,
            "publication_name" text NOT NULL,
            "routing_key" text NOT NULL,
            "inserted_at" timestamptz NOT NULL,
            "visible_timeout" timestamptz NULL,
            "claim_token" uuid NULL,
            "published_at" timestamptz NULL,
            "failed_at" timestamptz NULL,
            "last_error" text NULL,
            "attempts" int NOT NULL DEFAULT 0,
            "payload" jsonb NOT NULL,
            CONSTRAINT "{2}" PRIMARY KEY ("id")
        );
        """;

    private const string CreatePublicationMessageKey =
        """
        CREATE UNIQUE INDEX IF NOT EXISTS "{2}" ON "{0}"."{1}"
            ("publication_name", "message_id");
        """;

    private const string CreatePendingIndex =
        """
        CREATE INDEX IF NOT EXISTS "{2}" ON "{0}"."{1}" ("inserted_at", "visible_timeout")
            WHERE "published_at" IS NULL AND "failed_at" IS NULL;
        """;

    private const string CreatePublishedIndex =
        """
        CREATE INDEX IF NOT EXISTS "{2}" ON "{0}"."{1}" ("published_at")
            WHERE "published_at" IS NOT NULL;
        """;

    private const string Exists =
        """
        SELECT EXISTS (
            SELECT 1 FROM information_schema.tables
                WHERE table_schema = @Schema AND table_name = @Table
        );
        """;
}
