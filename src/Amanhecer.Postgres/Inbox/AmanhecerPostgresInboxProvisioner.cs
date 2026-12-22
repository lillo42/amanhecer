using System;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Messaging.Inboxes;
using Npgsql;

namespace Amanhecer.Postgres.Inbox;

/// <summary>
/// Provisions the PostgreSQL schema, table and indexes an <see cref="AmanhecerPostgresInbox"/>
/// relies on, creating each object only when it does not exist. Run at startup (or in a
/// migration) before consuming: the unique constraint on
/// <c>(subscription_name, message_id)</c> is what the inbox's deduplication arbitrates on,
/// so the inbox is not correct without it.
/// </summary>
/// <param name="configuration">The configuration of the inbox whose store is provisioned.</param>
public partial class AmanhecerPostgresInboxProvisioner(AmanhecerRdsInboxConfiguration configuration)
{
    /// <summary>
    /// Creates the inbox schema (when configured), table and indexes when they do not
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

        await ExecuteAsync(connection, string.Format(CreateTable, schema, GetTable()), cancellationToken);
        await ExecuteAsync(connection, string.Format(CreateAtIndex, schema, GetTable()), cancellationToken);
    }

    /// <summary>
    /// Determines whether the inbox table exists in the configured schema. The schema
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

    private string GetTable() => configuration.Table ?? "amanhecer_inbox";

    private const string CreateSchema =
        """
        CREATE SCHEMA IF NOT EXISTS "{0}";
        """;

    private const string CreateTable =
        """
        CREATE TABLE IF NOT EXISTS "{0}"."{1}" (
            "message_id" text NOT NULL,
            "subscription_name" text NOT NULL,
            "at" timestamptz NOT NULL,
            "payload" jsonb NULL,
            CONSTRAINT "{1}_pkey" PRIMARY KEY ("subscription_name", "message_id")
        );
        """;

    private const string CreateAtIndex =
        """
        CREATE INDEX IF NOT EXISTS "{1}_at_idx" ON "{0}"."{1}" ("at");
        """;

    private const string Exists =
        """
        SELECT EXISTS (
            SELECT 1 FROM information_schema.tables
                WHERE table_schema = @Schema AND table_name = @Table
        );
        """;
}
