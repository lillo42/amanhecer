using System;
using System.Data.Common;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Abstractions.Messaging.Transactions;
using Amanhecer.Messaging.Inboxes;
using Amanhecer.Messaging.Serializer;
using Amanhecer.Postgres.Transaction;
using Npgsql;
using NpgsqlTypes;
using AmanhecerSerializerContext = Amanhecer.Messaging.Serializer.AmanhecerSerializerContext;

namespace Amanhecer.Postgres.Inbox;

/// <summary>
/// An <see cref="AmanhecerRdsInbox"/> backed by PostgreSQL. Inserts the consumed message
/// id (and, in <see cref="InboxMode.Full"/>, the serialized message payload as JSONB) into
/// a PostgreSQL table with <c>ON CONFLICT DO NOTHING</c>, so a duplicate insert affects no
/// rows and is reported as <see cref="InboxStoreResponse.AlreadyProcess"/> without
/// aborting the surrounding transaction; the unique-constraint violation is still caught
/// as a safety net.
/// </summary>
/// <param name="configuration">The configuration of the inbox, including the connection
/// string, schema and table.</param>
/// <remarks>
/// The inbox table must already exist in the configured schema. It should define an
/// <c>id</c> UUID primary key, a unique constraint on <c>(subscription_name, message_id)</c>
/// for deduplication, and an index on <c>at</c> so cleanup batch deletes remain efficient.
/// </remarks>
public partial class AmanhecerPostgresInbox(AmanhecerRdsInboxConfiguration configuration)
    : AmanhecerRdsInbox(configuration), IProvisionableStore
{
    /// <inheritdoc cref="IProvisionableStore.ProvisionAsync"/>
    /// <remarks>
    /// The strategy the configuration declares decides what runs:
    /// <see cref="StoreProvisionerStrategy.AssumeExists"/> performs no action (the store
    /// is created outside the application), <see cref="StoreProvisionerStrategy.ValidateIfExists"/>
    /// fails with an <see cref="InvalidOperationException"/> when the table is missing,
    /// and <see cref="StoreProvisionerStrategy.CreateIfNotExists"/> creates the schema
    /// (when configured), table and indexes through the
    /// <see cref="AmanhecerPostgresInboxProvisioner"/>.
    /// </remarks>
    public async ValueTask ProvisionAsync(CancellationToken cancellationToken = default)
    {
        var provisioner = new AmanhecerPostgresInboxProvisioner(Configuration);

        switch (Configuration.ProvisionerStrategy)
        {
            case StoreProvisionerStrategy.AssumeExists:
                break;
            case StoreProvisionerStrategy.ValidateIfExists:
                if (!await provisioner.ExistsAsync(cancellationToken))
                {
                    throw new InvalidOperationException(
                        $"The inbox table '{GetSchema()}'.'{GetTable()}' does not exist. Create it " +
                        $"with the '{nameof(AmanhecerPostgresInboxProvisioner)}' or configure the " +
                        $"'{StoreProvisionerStrategy.CreateIfNotExists}' provisioner strategy.");
                }

                break;
            case StoreProvisionerStrategy.CreateIfNotExists:
                await provisioner.ProvisionAsync(cancellationToken);
                break;
            default:
                throw new ArgumentOutOfRangeException(
                    nameof(Configuration.ProvisionerStrategy), Configuration.ProvisionerStrategy,
                    "The provisioner strategy is not supported.");
        }
    }

    /// <summary>
    /// Gets or sets the transaction manager that opens PostgreSQL connections.
    /// </summary>
    public override ITransactionManager TransactionManager { get; set; } =
        new AmanhecerPostgresTransactionManager(
            configuration.ConnectionString,
            configuration.CreateTransaction,
            configuration.IsolationLevel,
            configuration.UseTransactionScope);

    /// <summary>
    /// Creates the PostgreSQL insert command for the consumed message: a bare message id
    /// insert in <see cref="InboxMode.Simple"/>, or one carrying the message payload as
    /// JSONB in <see cref="InboxMode.Full"/>.
    /// </summary>
    /// <param name="connection">The connection the command is executed on.</param>
    /// <param name="message">The consumed message being recorded.</param>
    /// <returns>The command that inserts the inbox entry.</returns>
    protected override DbCommand CreateInsertCommand(DbConnection connection, Message message)
    {
        if (connection is not NpgsqlConnection npgsqlConnection)
        {
            throw new InvalidOperationException(
                $"The connection must be an '{nameof(NpgsqlConnection)}', but got " +
                $"'{connection.GetType().Name}'. Ensure the inbox is used with a transaction " +
                "begun by its transaction manager.");
        }

        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);

        var command = npgsqlConnection.CreateCommand();
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@Id", Value = Guid.NewGuid() });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@MessageId", Value = message.Id });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@SubscriptionName", Value = subscription.Name });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@At", Value = DateTimeOffset.UtcNow });

        if (Configuration.Mode == InboxMode.Simple)
        {
            command.CommandText = string.Format(SimpleInsert, GetSchema(), GetTable());
        }
        else
        {
            command.CommandText = string.Format(FullInsert, GetSchema(), GetTable());
            command.Parameters.Add(new NpgsqlParameter
            {
                ParameterName = "@Payload",
                Value = JsonSerializer.SerializeToUtf8Bytes(
                    new StoreMessage(message),
                    AmanhecerSerializerContext.Default.StoreMessage),
                NpgsqlDbType = NpgsqlDbType.Jsonb
            });
        }

        return command;
    }

    /// <summary>
    /// Creates the PostgreSQL delete command that removes processed inbox entries older
    /// than <paramref name="before"/>, limited to <paramref name="batchSize"/> entries.
    /// </summary>
    /// <param name="connection">The connection the command is executed on.</param>
    /// <param name="before">The instant before which entries become eligible for deletion.</param>
    /// <param name="batchSize">The maximum number of entries to remove in this command.</param>
    /// <returns>The command that deletes the inbox entries.</returns>
    protected override DbCommand CreateDeleteCommand(DbConnection connection, DateTimeOffset before, int batchSize)
    {
        if (connection is not NpgsqlConnection npgsqlConnection)
        {
            throw new InvalidOperationException(
                $"The connection must be an '{nameof(NpgsqlConnection)}', but got " +
                $"'{connection.GetType().Name}'. Ensure the inbox is used with a transaction " +
                "begun by its transaction manager.");
        }

        var command = npgsqlConnection.CreateCommand();
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@Before", Value = before });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@BatchSize", Value = batchSize });
        command.CommandText = string.Format(Delete, GetSchema(), GetTable());

        return command;
    }

    /// <summary>
    /// Determines whether the exception thrown by the insert represents a duplicate inbox
    /// entry: a PostgreSQL <see cref="PostgresException"/> with SQLSTATE 23505
    /// (unique_violation) on the inbox table's unique constraint.
    /// </summary>
    /// <param name="ex">The exception thrown while inserting the inbox entry.</param>
    /// <returns><c>true</c> when the exception means the message was already processed.</returns>
    protected override bool IsDuplicated(Exception ex)
    {
        return ex is PostgresException { SqlState: PostgresErrorCodes.UniqueViolation };
    }

    /// <summary>
    /// Creates the PostgreSQL command that checks whether the consumed message id is
    /// already recorded for the subscription it carries.
    /// </summary>
    /// <param name="connection">The connection the command is executed on.</param>
    /// <param name="message">The message being looked up.</param>
    /// <returns>The command that checks for the inbox entry.</returns>
    protected override DbCommand CreateExistsCommand(DbConnection connection, Message message)
    {
        if (connection is not NpgsqlConnection npgsqlConnection)
        {
            throw new InvalidOperationException(
                $"The connection must be an '{nameof(NpgsqlConnection)}', but got " +
                $"'{connection.GetType().Name}'. Ensure the inbox is used with a transaction " +
                "begun by its transaction manager.");
        }

        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);

        var command = npgsqlConnection.CreateCommand();
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@MessageId", Value = message.Id });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@SubscriptionName", Value = subscription.Name });
        command.CommandText = string.Format(Exists, GetSchema(), GetTable());

        return command;
    }

    private const string Exists =
        """
        SELECT EXISTS (
            SELECT 1 FROM "{0}"."{1}"
                WHERE "message_id" = @MessageId AND "subscription_name" = @SubscriptionName
        );
        """;

    private const string SimpleInsert =
        """
        INSERT INTO "{0}"."{1}"("id", "message_id", "subscription_name", "at") VALUES (@Id, @MessageId, @SubscriptionName, @At)
            ON CONFLICT DO NOTHING;
        """;

    private const string FullInsert =
        """
        INSERT INTO "{0}"."{1}"("id", "message_id", "subscription_name", "at", "payload") VALUES (@Id, @MessageId, @SubscriptionName, @At, @Payload)
            ON CONFLICT DO NOTHING;
        """;

    private const string Delete =
        """
        DELETE FROM "{0}"."{1}"
            WHERE ctid IN (
                SELECT ctid FROM "{0}"."{1}"
                    WHERE "at" < @Before
                    LIMIT @BatchSize
            );
        """;

    private string GetSchema() => Configuration.Schema ?? "public";

    private string GetTable() => Configuration.Table ?? "amanhecer_inbox";
}