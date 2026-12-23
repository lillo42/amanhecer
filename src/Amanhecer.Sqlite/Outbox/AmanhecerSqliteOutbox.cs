using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Abstractions.Messaging.Transactions;
using Amanhecer.Messaging.Outboxes;
using Amanhecer.Messaging.Serializer;
using Amanhecer.Sqlite.Transaction;
using Microsoft.Data.Sqlite;
using AmanhecerSerializerContext = Amanhecer.Messaging.Serializer.AmanhecerSerializerContext;

namespace Amanhecer.Sqlite.Outbox;

/// <summary>A fenced, retryable outbox backed by SQLite.</summary>
public class AmanhecerSqliteOutbox(AmanhecerSqliteOutboxConfiguration configuration)
    : AmanhecerRdsOutbox(configuration), IProvisionableStore
{
    /// <inheritdoc/>
    public override ITransactionManager TransactionManager
    {
        get => field ??= new AmanhecerSqliteTransactionManager(
            configuration.ConnectionString,
            configuration.CreateTransaction,
            configuration.IsolationLevel,
            configuration.UseTransactionScope);
        set;
    }

    /// <inheritdoc/>
    public async ValueTask ProvisionAsync(CancellationToken cancellationToken = default)
    {
        var provisioner = new AmanhecerSqliteOutboxProvisioner(Configuration);
        switch (Configuration.ProvisionerStrategy)
        {
            case StoreProvisionerStrategy.AssumeExists:
                return;
            case StoreProvisionerStrategy.ValidateIfExists:
                if (!await provisioner.ExistsAsync(cancellationToken))
                {
                    throw new InvalidOperationException(
                        $"The SQLite outbox table '{GetTable()}' does not exist.");
                }
                return;
            case StoreProvisionerStrategy.CreateIfNotExists:
                await provisioner.ProvisionAsync(cancellationToken);
                return;
            default:
                throw new ArgumentOutOfRangeException(nameof(Configuration.ProvisionerStrategy));
        }
    }

    /// <inheritdoc/>
    protected override DbCommand CreateDepositCommand(
        DbConnection connection, Message message, IPublication publication)
    {
        var command = CreateSqliteCommand(connection);
        command.Parameters.Add(new SqliteParameter("$Id", Uuid.NewGuid().ToString()));
        command.Parameters.Add(new SqliteParameter("$MessageId", message.Id));
        command.Parameters.Add(new SqliteParameter("$PublicationName", publication.Name));
        command.Parameters.Add(new SqliteParameter("$RoutingKey", publication.RoutingKey));
        command.Parameters.Add(new SqliteParameter("$InsertedAt", SqliteStoreNames.Timestamp(DateTimeOffset.UtcNow)));
        command.Parameters.Add(new SqliteParameter("$Payload", JsonSerializer.Serialize(
            new StoreMessage(message), AmanhecerSerializerContext.Default.StoreMessage)));
        command.CommandText = string.Format(Deposit, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateClaimCommand(
        IRdsTransaction transaction, Guid claimToken,
        DateTimeOffset now, DateTimeOffset invisibleUntil, int batchSize)
    {
        var command = CreateSqliteCommand(transaction);
        command.Parameters.Add(new SqliteParameter("$ClaimToken", claimToken.ToString()));
        command.Parameters.Add(new SqliteParameter("$Now", SqliteStoreNames.Timestamp(now)));
        command.Parameters.Add(new SqliteParameter("$InvisibleUntil", SqliteStoreNames.Timestamp(invisibleUntil)));
        command.Parameters.Add(new SqliteParameter("$BatchSize", batchSize));
        command.CommandText = string.Format(Claim, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateMarkPublishedCommand(
        IRdsTransaction transaction, Guid id, Guid claimToken, DateTimeOffset publishedAt)
    {
        var command = CreateSqliteCommand(transaction);
        command.Parameters.Add(new SqliteParameter("$Id", id.ToString()));
        command.Parameters.Add(new SqliteParameter("$ClaimToken", claimToken.ToString()));
        command.Parameters.Add(new SqliteParameter("$PublishedAt", SqliteStoreNames.Timestamp(publishedAt)));
        command.CommandText = string.Format(MarkPublished, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateRenewClaimsCommand(
        IRdsTransaction transaction, IReadOnlyCollection<Guid> ids,
        Guid claimToken, DateTimeOffset invisibleUntil)
    {
        var command = CreateSqliteCommand(transaction);
        var names = new List<string>(ids.Count);
        var index = 0;
        foreach (var id in ids)
        {
            var name = "$Id" + index++;
            names.Add(name);
            command.Parameters.Add(new SqliteParameter(name, id.ToString()));
        }
        command.Parameters.Add(new SqliteParameter("$ClaimToken", claimToken.ToString()));
        command.Parameters.Add(new SqliteParameter("$InvisibleUntil", SqliteStoreNames.Timestamp(invisibleUntil)));
        command.CommandText = string.Format(RenewClaims, GetTable(), string.Join(",", names));
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateMarkFailedCommand(
        IRdsTransaction transaction, Guid id, Guid claimToken, string error, DateTimeOffset failedAt)
    {
        var command = CreateSqliteCommand(transaction);
        command.Parameters.Add(new SqliteParameter("$Id", id.ToString()));
        command.Parameters.Add(new SqliteParameter("$ClaimToken", claimToken.ToString()));
        command.Parameters.Add(new SqliteParameter("$Error", error));
        command.Parameters.Add(new SqliteParameter("$FailedAt", SqliteStoreNames.Timestamp(failedAt)));
        command.CommandText = string.Format(MarkFailed, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateStatisticsCommand(IRdsTransaction transaction)
    {
        var command = CreateSqliteCommand(transaction);
        command.CommandText = string.Format(Statistics, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateCleanupCommand(
        IRdsTransaction transaction, DateTimeOffset before, int batchSize)
    {
        var command = CreateSqliteCommand(transaction);
        command.Parameters.Add(new SqliteParameter("$Before", SqliteStoreNames.Timestamp(before)));
        command.Parameters.Add(new SqliteParameter("$BatchSize", batchSize));
        command.CommandText = string.Format(Cleanup, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override bool IsDuplicated(Exception ex) => false;

    /// <inheritdoc/>
    protected override ValueTask<ITransaction> BeginClaimTransactionAsync(CancellationToken cancellationToken)
    {
        if (configuration.CreateTransaction)
        {
            return base.BeginClaimTransactionAsync(cancellationToken);
        }

        return new AmanhecerSqliteTransactionManager(
            configuration.ConnectionString, true, configuration.IsolationLevel, false).BeginAsync(cancellationToken);
    }

    private static SqliteCommand CreateSqliteCommand(DbConnection connection)
    {
        if (connection is not SqliteConnection sqliteConnection)
        {
            throw new InvalidOperationException("The outbox transaction must use a SQLite connection.");
        }
        return sqliteConnection.CreateCommand();
    }

    private static SqliteCommand CreateSqliteCommand(IRdsTransaction transaction) =>
        CreateSqliteCommand(transaction.Connection);

    private string GetTable() => SqliteStoreNames.Table(
        Configuration.Schema, Configuration.Table ?? "amanhecer_outbox");

    private const string Deposit =
        """
        INSERT INTO {0} (id, message_id, publication_name, routing_key, inserted_at, payload)
        VALUES ($Id, $MessageId, $PublicationName, $RoutingKey, $InsertedAt, $Payload)
        ON CONFLICT (publication_name, message_id) DO NOTHING;
        """;

    private const string Claim =
        """
        UPDATE {0}
        SET visible_timeout = $InvisibleUntil, claim_token = $ClaimToken, attempts = attempts + 1
        WHERE id IN (
            SELECT id FROM {0}
            WHERE published_at IS NULL AND failed_at IS NULL
                AND (visible_timeout IS NULL OR visible_timeout <= $Now)
            ORDER BY inserted_at, id LIMIT $BatchSize)
        RETURNING id, publication_name, attempts, payload, routing_key, claim_token;
        """;

    private const string MarkPublished =
        """
        UPDATE {0}
        SET published_at = $PublishedAt, visible_timeout = NULL, claim_token = NULL
        WHERE id = $Id AND claim_token = $ClaimToken AND published_at IS NULL;
        """;

    private const string RenewClaims =
        """
        UPDATE {0} SET visible_timeout = $InvisibleUntil
        WHERE id IN ({1}) AND claim_token = $ClaimToken
            AND published_at IS NULL AND failed_at IS NULL;
        """;

    private const string MarkFailed =
        """
        UPDATE {0}
        SET failed_at = $FailedAt, last_error = $Error, visible_timeout = NULL, claim_token = NULL
        WHERE id = $Id AND claim_token = $ClaimToken
            AND published_at IS NULL AND failed_at IS NULL;
        """;

    private const string Statistics =
        """
        SELECT
            COALESCE(SUM(CASE WHEN failed_at IS NULL THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN failed_at IS NOT NULL THEN 1 ELSE 0 END), 0),
            MIN(CASE WHEN failed_at IS NULL THEN inserted_at END)
        FROM {0} WHERE published_at IS NULL;
        """;

    private const string Cleanup =
        """
        DELETE FROM {0} WHERE rowid IN (
            SELECT rowid FROM {0}
            WHERE published_at IS NOT NULL AND published_at < $Before
            ORDER BY published_at LIMIT $BatchSize);
        """;
}
