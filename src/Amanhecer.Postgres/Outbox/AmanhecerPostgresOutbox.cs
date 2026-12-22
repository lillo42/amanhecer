using System;
using System.Data.Common;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Abstractions.Messaging.Transactions;
using Amanhecer.Messaging.Outboxes;
using Amanhecer.Messaging.Serializer;
using Amanhecer.Postgres.Transaction;
using Npgsql;
using NpgsqlTypes;
using AmanhecerSerializerContext = Amanhecer.Messaging.Serializer.AmanhecerSerializerContext;

namespace Amanhecer.Postgres.Outbox;

/// <summary>
/// An <see cref="AmanhecerRdsOutbox"/> backed by PostgreSQL. Deposits are inserted with
/// <c>ON CONFLICT DO NOTHING</c> into a table keyed by
/// <c>(publication_name, message_id)</c>, so a message deposited twice within its
/// retention window is stored once and reported as
/// <see cref="OutboxStoreResponse.AlreadyInserted"/>; the unique-constraint violation is
/// still caught as a safety net. Claims run as a single
/// <c>UPDATE ... FOR UPDATE SKIP LOCKED</c> statement, so concurrent publish loops never
/// load and post the same message twice; a message whose publish did not stick becomes
/// eligible again once its claim (<c>visible_timeout</c>) lapses.
/// </summary>
/// <param name="configuration">The configuration of the outbox, including the connection
/// string, schema and table.</param>
/// <remarks>
/// The outbox table must exist in the configured schema (or be created by an
/// <see cref="AmanhecerPostgresOutboxProvisioner"/>). It must define the
/// primary key <c>(publication_name, message_id)</c> — the constraint the deposit
/// deduplication arbitrates on — and the columns <c>inserted_at timestamptz NOT NULL
/// DEFAULT clock_timestamp()</c>, <c>visible_timeout timestamptz NULL</c>,
/// <c>attempts int NOT NULL DEFAULT 0</c> and <c>payload jsonb NULL</c>.
///
/// The claim runs on the database's <c>clock_timestamp()</c>, not <c>now()</c>:
/// <c>now()</c> is pinned to the transaction start, so a claim transaction that runs long
/// would treat entries whose claim lapsed while it ran as still invisible. The clock is
/// the database's, so the schema's <c>inserted_at</c> default and the claim predicate
/// agree on a single source of time.
///
/// The message metadata (the publication stamp set on deposit) is local to the process
/// and is not persisted: a message loaded from the store carries no
/// <see cref="MetadataName.Publication"/> metadata, so the outbox publisher marks it
/// published inline instead of waiting for a producer confirmation.
/// </remarks>
public class AmanhecerPostgresOutbox(AmanhecerPostgresOutboxConfiguration configuration)
    : AmanhecerRdsOutbox(configuration), IProvisionableStore
{
    /// <inheritdoc cref="IProvisionableStore.ProvisionAsync"/>
    /// <remarks>
    /// The strategy the configuration declares decides what runs:
    /// <see cref="StoreProvisionerStrategy.AssumeExists"/> performs no action (the store
    /// is created outside the application), <see cref="StoreProvisionerStrategy.ValidateIfExists"/>
    /// fails with an <see cref="InvalidOperationException"/> when the table is missing,
    /// and <see cref="StoreProvisionerStrategy.CreateIfNotExists"/> creates the schema
    /// (when configured), table and indexes through the
    /// <see cref="AmanhecerPostgresOutboxProvisioner"/>.
    /// </remarks>
    public async ValueTask ProvisionAsync(CancellationToken cancellationToken = default)
    {
        var provisioner = new AmanhecerPostgresOutboxProvisioner(Configuration);

        switch (Configuration.ProvisionerStrategy)
        {
            case StoreProvisionerStrategy.AssumeExists:
                break;
            case StoreProvisionerStrategy.ValidateIfExists:
                if (!await provisioner.ExistsAsync(cancellationToken))
                {
                    throw new InvalidOperationException(
                        $"The outbox table '{GetSchema()}'.'{GetTable()}' does not exist. Create it " +
                        $"with the '{nameof(AmanhecerPostgresOutboxProvisioner)}' or configure the " +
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

    /// <inheritdoc cref="AmanhecerRdsOutbox.TransactionManager"/>
    public override ITransactionManager TransactionManager
    {
        get => field ??= new AmanhecerPostgresTransactionManager(
            configuration.ConnectionString,
            configuration.CreateTransaction,
            configuration.IsolationLevel,
            configuration.UseTransactionScope);
        set;
    }

    /// <inheritdoc cref="AmanhecerRdsOutbox.CreateDepositCommand(DbConnection,Amanhecer.Abstractions.Messaging.Message,Amanhecer.Abstractions.Messaging.IPublication)"/>
    protected override DbCommand CreateDepositCommand(DbConnection connection, Message message, IPublication publication)
    {
        if (connection is not NpgsqlConnection npgsqlConnection)
        {
            throw new InvalidOperationException(
                $"The connection must be an '{nameof(NpgsqlConnection)}', but got " +
                $"'{connection.GetType().Name}'. Ensure the outbox is used with a transaction " +
                "begun by its transaction manager.");
        }

        var command = npgsqlConnection.CreateCommand();
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@MessageId", Value = message.Id });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@PublicationName", Value = publication.Name });
        command.Parameters.Add(new NpgsqlParameter
        {
            ParameterName = "@Payload",
            Value = JsonSerializer.SerializeToUtf8Bytes(new StoreMessage(message), AmanhecerSerializerContext.Default.StoreMessage),
            NpgsqlDbType = NpgsqlDbType.Jsonb
        });
        command.CommandText = string.Format(Deposit, GetSchema(), GetTable());

        return command;
    }

    /// <inheritdoc cref="AmanhecerRdsOutbox.CreateClaimCommand(IRdsTransaction,System.DateTimeOffset,int)"/>
    protected override DbCommand CreateClaimCommand(IRdsTransaction transaction,
        DateTimeOffset invisibleUntil, int batchSize)
    {
        var command = CreateNpgsqlCommand(transaction);
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@InvisibleUntil", Value = invisibleUntil });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@BatchSize", Value = batchSize });
        command.CommandText = string.Format(Claim, GetSchema(), GetTable());

        return command;
    }

    /// <inheritdoc cref="AmanhecerRdsOutbox.CreateMarkPublishedCommand(IRdsTransaction,string)"/>
    protected override DbCommand CreateMarkPublishedCommand(IRdsTransaction transaction, string messageId)
    {
        var command = CreateNpgsqlCommand(transaction);
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@MessageId", Value = messageId });
        command.CommandText = string.Format(MarkPublished, GetSchema(), GetTable());

        return command;
    }

    /// <inheritdoc cref="AmanhecerRdsOutbox.CreateCleanupCommand(IRdsTransaction,System.DateTimeOffset,int)"/>
    protected override DbCommand CreateCleanupCommand(IRdsTransaction transaction,
        DateTimeOffset before, int batchSize)
    {
        var command = CreateNpgsqlCommand(transaction);
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@Before", Value = before });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@BatchSize", Value = batchSize });
        command.CommandText = string.Format(Cleanup, GetSchema(), GetTable());

        return command;
    }

    /// <inheritdoc cref="AmanhecerRdsOutbox.IsDuplicated"/>
    /// <remarks>
    /// A PostgreSQL unique_violation (SQLSTATE 23505) on the outbox table's primary key.
    /// Reached only as a safety net — the insert is <c>ON CONFLICT DO NOTHING</c>.
    /// </remarks>
    protected override bool IsDuplicated(Exception ex)
    {
        return ex is PostgresException
        {
            SqlState: PostgresErrorCodes.UniqueViolation,
            ConstraintName: var constraintName
        } && string.Equals(constraintName, $"{GetTable()}_pkey", StringComparison.Ordinal);
    }

    // Creates a command on the transaction's connection and validates the connection is
    // a PostgreSQL one, so the error surfaces as the outbox's own instead of a provider
    // cast failure deep inside ADO.NET.
    private static DbCommand CreateNpgsqlCommand(IRdsTransaction transaction)
    {
        if (transaction.Connection is not NpgsqlConnection npgsqlConnection)
        {
            throw new InvalidOperationException(
                $"The connection must be an '{nameof(NpgsqlConnection)}', but got " +
                $"'{transaction.Connection.GetType().Name}'. Ensure the outbox is used with a transaction " +
                "begun by its transaction manager.");
        }

        return npgsqlConnection.CreateCommand();
    }

    private string GetSchema() => Configuration.Schema ?? "public";

    private string GetTable() => Configuration.Table ?? "amanhecer_outbox";

    private const string Deposit =
        """
        INSERT INTO "{0}"."{1}"("message_id", "publication_name", "payload") VALUES (@MessageId, @PublicationName, @Payload)
            ON CONFLICT ("publication_name", "message_id") DO NOTHING;
        """;

    private const string Claim =
        """
        UPDATE "{0}"."{1}" SET "visible_timeout" = @InvisibleUntil, "attempts" = "attempts" + 1
            WHERE ctid IN (
                SELECT ctid FROM "{0}"."{1}"
                    WHERE "visible_timeout" IS NULL OR "visible_timeout" <= clock_timestamp()
                    ORDER BY "inserted_at"
                    LIMIT @BatchSize
                    FOR UPDATE SKIP LOCKED
            )
            RETURNING "message_id", "payload";
        """;

    private const string MarkPublished =
        """
        DELETE FROM "{0}"."{1}" WHERE "message_id" = @MessageId;
        """;

    private const string Cleanup =
        """
        DELETE FROM "{0}"."{1}"
            WHERE ctid IN (
                SELECT ctid FROM "{0}"."{1}"
                    WHERE "inserted_at" < @Before
                    LIMIT @BatchSize
            );
        """;
}
