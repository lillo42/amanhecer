using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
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
/// <c>ON CONFLICT DO NOTHING</c> with a unique index on
/// <c>(publication_name, message_id)</c> entries, so a message deposited twice before its
/// previous entry is cleaned up is stored once and reported as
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
/// primary key <c>id</c>, a unique index on <c>(publication_name, message_id)</c>
/// entries, and application-supplied timestamps for deposit, claim expiry and publication.
/// Published entries remain in the table until retention cleanup removes them by
/// <c>published_at</c>. Pending and terminally failed entries are not removed by that cleanup.
///
/// The publication object remains process-local. Each entry retains its publication name,
/// routing key, stable id and claim token, so the publisher can resolve the current producer
/// and route confirmations to the correct claim.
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
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@Id", Value = Uuid.NewGuid() });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@MessageId", Value = message.Id });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@PublicationName", Value = publication.Name });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@RoutingKey", Value = publication.RoutingKey });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@InsertedAt", Value = DateTimeOffset.UtcNow });
        command.Parameters.Add(new NpgsqlParameter
        {
            ParameterName = "@Payload",
            Value = JsonSerializer.SerializeToUtf8Bytes(new StoreMessage(message), AmanhecerSerializerContext.Default.StoreMessage),
            NpgsqlDbType = NpgsqlDbType.Jsonb
        });
        command.CommandText = string.Format(Deposit, GetSchema(), GetTable());

        return command;
    }

    /// <inheritdoc cref="AmanhecerRdsOutbox.CreateClaimCommand"/>
    protected override DbCommand CreateClaimCommand(IRdsTransaction transaction,
        Guid claimToken, DateTimeOffset now, DateTimeOffset invisibleUntil, int batchSize)
    {
        var command = CreateNpgsqlCommand(transaction);
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@ClaimToken", Value = claimToken });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@Now", Value = now });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@InvisibleUntil", Value = invisibleUntil });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@BatchSize", Value = batchSize });
        command.CommandText = string.Format(Claim, GetSchema(), GetTable());

        return command;
    }

    /// <inheritdoc cref="AmanhecerRdsOutbox.CreateMarkPublishedCommand"/>
    protected override DbCommand CreateMarkPublishedCommand(
        IRdsTransaction transaction, Guid id, Guid claimToken, DateTimeOffset publishedAt)
    {
        var command = CreateNpgsqlCommand(transaction);
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@Id", Value = id });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@ClaimToken", Value = claimToken });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@PublishedAt", Value = publishedAt });
        command.CommandText = string.Format(MarkPublished, GetSchema(), GetTable());

        return command;
    }

    /// <inheritdoc cref="AmanhecerRdsOutbox.CreateRenewClaimsCommand"/>
    protected override DbCommand CreateRenewClaimsCommand(
        IRdsTransaction transaction, IReadOnlyCollection<Guid> ids,
        Guid claimToken, DateTimeOffset invisibleUntil)
    {
        var command = CreateNpgsqlCommand(transaction);
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@Ids", Value = ids.ToArray() });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@ClaimToken", Value = claimToken });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@InvisibleUntil", Value = invisibleUntil });
        command.CommandText = string.Format(RenewClaims, GetSchema(), GetTable());
        return command;
    }

    /// <inheritdoc cref="AmanhecerRdsOutbox.CreateMarkFailedCommand"/>
    protected override DbCommand CreateMarkFailedCommand(
        IRdsTransaction transaction, Guid id, Guid claimToken, string error, DateTimeOffset failedAt)
    {
        var command = CreateNpgsqlCommand(transaction);
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@Id", Value = id });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@ClaimToken", Value = claimToken });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@Error", Value = error });
        command.Parameters.Add(new NpgsqlParameter { ParameterName = "@FailedAt", Value = failedAt });
        command.CommandText = string.Format(MarkFailed, GetSchema(), GetTable());

        return command;
    }

    /// <inheritdoc cref="AmanhecerRdsOutbox.CreateStatisticsCommand"/>
    protected override DbCommand CreateStatisticsCommand(IRdsTransaction transaction)
    {
        var command = CreateNpgsqlCommand(transaction);
        command.CommandText = string.Format(Statistics, GetSchema(), GetTable());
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
        } && string.Equals(
            constraintName,
            PostgresStoreNames.Create(GetTable(), "publication_message_key"),
            StringComparison.Ordinal);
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
        INSERT INTO "{0}"."{1}"("id", "message_id", "publication_name", "routing_key", "inserted_at", "payload")
            VALUES (@Id, @MessageId, @PublicationName, @RoutingKey, @InsertedAt, @Payload)
            ON CONFLICT ("publication_name", "message_id") DO NOTHING;
        """;

    private const string Claim =
        """
        UPDATE "{0}"."{1}" SET "visible_timeout" = @InvisibleUntil, "claim_token" = @ClaimToken,
            "attempts" = "attempts" + 1
            WHERE ctid IN (
                SELECT ctid FROM "{0}"."{1}"
                    WHERE "published_at" IS NULL AND "failed_at" IS NULL
                        AND ("visible_timeout" IS NULL OR "visible_timeout" <= @Now)
                    ORDER BY "inserted_at"
                    LIMIT @BatchSize
                    FOR UPDATE SKIP LOCKED
            )
            RETURNING "id", "publication_name", "attempts", "payload", "routing_key", "claim_token";
        """;

    private const string MarkPublished =
        """
        UPDATE "{0}"."{1}"
            SET "published_at" = @PublishedAt, "visible_timeout" = NULL, "claim_token" = NULL
            WHERE "id" = @Id AND "claim_token" = @ClaimToken AND "published_at" IS NULL;
        """;

    private const string RenewClaims =
        """
        UPDATE "{0}"."{1}"
            SET "visible_timeout" = @InvisibleUntil
            WHERE "id" = ANY(@Ids) AND "claim_token" = @ClaimToken
                AND "published_at" IS NULL AND "failed_at" IS NULL;
        """;

    private const string MarkFailed =
        """
        UPDATE "{0}"."{1}"
            SET "failed_at" = @FailedAt, "last_error" = @Error,
                "visible_timeout" = NULL, "claim_token" = NULL
            WHERE "id" = @Id AND "claim_token" = @ClaimToken
                AND "published_at" IS NULL AND "failed_at" IS NULL;
        """;

    private const string Statistics =
        """
        SELECT
            COUNT(*) FILTER (WHERE "failed_at" IS NULL),
            COUNT(*) FILTER (WHERE "failed_at" IS NOT NULL),
            MIN("inserted_at") FILTER (WHERE "failed_at" IS NULL)
        FROM "{0}"."{1}"
        WHERE "published_at" IS NULL;
        """;

    private const string Cleanup =
        """
        DELETE FROM "{0}"."{1}"
            WHERE ctid IN (
                SELECT ctid FROM "{0}"."{1}"
                    WHERE "published_at" IS NOT NULL AND "published_at" < @Before
                    LIMIT @BatchSize
            );
        """;
}
