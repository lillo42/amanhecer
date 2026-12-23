using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Messaging.Outboxes;
using MySqlConnector;

namespace Amanhecer.MySql.Outbox;

/// <summary>Creates and validates the MySQL outbox database objects.</summary>
public class AmanhecerMySqlOutboxProvisioner(AmanhecerRdsOutboxConfiguration configuration)
{
    /// <summary>Creates the configured database when explicit and missing outbox objects.</summary>
    public async ValueTask ProvisionAsync(CancellationToken cancellationToken = default)
    {
        var connection = CreateConnection();
#if NETFRAMEWORK || NETSTANDARD
        using (connection)
#else
        await using (connection)
#endif
        {
            await connection.OpenAsync(cancellationToken);
            var schema = GetSchema();
            if (configuration.Schema is not null)
            {
                await ExecuteAsync(connection, $"CREATE DATABASE IF NOT EXISTS {MySqlStoreNames.Quote(schema)};", cancellationToken);
            }
            await ExecuteAsync(connection, string.Format(CreateTable, MySqlStoreNames.Table(schema, GetTableName()),
                Name("publication_message_key"), Name("pending_idx"), Name("published_idx")), cancellationToken);
        }
    }

    /// <summary>Determines whether the configured outbox table exists.</summary>
    public async ValueTask<bool> ExistsAsync(CancellationToken cancellationToken = default)
    {
        var connection = CreateConnection();
#if NETFRAMEWORK || NETSTANDARD
        using (connection)
#else
        await using (connection)
#endif
        {
            await connection.OpenAsync(cancellationToken);
#if NETFRAMEWORK || NETSTANDARD
            using var command = connection.CreateCommand();
#else
            await using var command = connection.CreateCommand();
#endif
            command.CommandText = """
                SELECT EXISTS (SELECT 1 FROM information_schema.tables
                    WHERE table_schema = @Schema AND table_name = @Table);
                """;
            command.CommandTimeout = configuration.CommandTimeout;
            command.Parameters.AddWithValue("@Schema", GetSchema());
            command.Parameters.AddWithValue("@Table", GetTableName());
            return Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken), CultureInfo.InvariantCulture) == 1;
        }
    }

    private MySqlConnection CreateConnection()
    {
        var builder = new MySqlConnectionStringBuilder(configuration.ConnectionString);
        if (configuration.Schema is not null)
        {
            builder.Database = string.Empty;
        }
        return new MySqlConnection(builder.ConnectionString);
    }

    private async Task ExecuteAsync(MySqlConnection connection, string commandText, CancellationToken cancellationToken)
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

    private string GetSchema()
    {
        var schema = configuration.Schema ?? new MySqlConnectionStringBuilder(configuration.ConnectionString).Database;
        if (string.IsNullOrWhiteSpace(schema))
        {
            throw new InvalidOperationException("The MySQL connection string must specify a database when Schema is not configured.");
        }
        return schema;
    }

    private string GetTableName() => configuration.Table ?? "amanhecer_outbox";
    private string Name(string suffix) => MySqlStoreNames.Quote(MySqlStoreNames.Create(GetTableName(), suffix));

    private const string CreateTable =
        """
        CREATE TABLE IF NOT EXISTS {0} (
            id char(36) CHARACTER SET ascii NOT NULL,
            message_id varchar(200) NOT NULL,
            publication_name varchar(200) NOT NULL,
            routing_key varchar(512) NOT NULL,
            inserted_at datetime(6) NOT NULL,
            visible_timeout datetime(6) NULL,
            claim_token char(36) CHARACTER SET ascii NULL,
            published_at datetime(6) NULL,
            failed_at datetime(6) NULL,
            last_error text NULL,
            attempts int NOT NULL DEFAULT 0,
            payload json NOT NULL,
            PRIMARY KEY (id),
            UNIQUE KEY {1} (publication_name, message_id),
            KEY {2} (inserted_at, visible_timeout),
            KEY {3} (published_at))
            ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
        """;
}
