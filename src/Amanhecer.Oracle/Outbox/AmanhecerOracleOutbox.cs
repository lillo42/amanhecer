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
using Amanhecer.Oracle.Transaction;
using Oracle.ManagedDataAccess.Client;
using AmanhecerSerializerContext = Amanhecer.Messaging.Serializer.AmanhecerSerializerContext;

namespace Amanhecer.Oracle.Outbox;

/// <summary>A fenced, retryable outbox backed by Oracle.</summary>
public class AmanhecerOracleOutbox(AmanhecerOracleOutboxConfiguration configuration)
    : AmanhecerRdsOutbox(configuration), IProvisionableStore
{
    /// <inheritdoc/>
    public override ITransactionManager TransactionManager
    {
        get => field ??= new AmanhecerOracleTransactionManager(configuration.ConnectionString,
            configuration.CreateTransaction, configuration.IsolationLevel, configuration.UseTransactionScope);
        set;
    }

    /// <inheritdoc/>
    public async ValueTask ProvisionAsync(CancellationToken cancellationToken = default)
    {
        var provisioner = new AmanhecerOracleOutboxProvisioner(Configuration);
        switch (Configuration.ProvisionerStrategy)
        {
            case StoreProvisionerStrategy.AssumeExists: return;
            case StoreProvisionerStrategy.ValidateIfExists:
                if (!await provisioner.ExistsAsync(cancellationToken))
                {
                    throw new InvalidOperationException("The configured Oracle outbox table does not exist.");
                }
                return;
            case StoreProvisionerStrategy.CreateIfNotExists:
                await provisioner.ProvisionAsync(cancellationToken);
                return;
            default: throw new ArgumentOutOfRangeException(nameof(Configuration.ProvisionerStrategy));
        }
    }

    /// <inheritdoc/>
    protected override DbCommand CreateDepositCommand(DbConnection connection, Message message, IPublication publication)
    {
        var command = CreateOracleCommand(connection);
        AddId(command, "Id", Uuid.NewGuid());
        command.Parameters.Add(Text("MessageId", message.Id));
        command.Parameters.Add(Text("PublicationName", publication.Name));
        command.Parameters.Add(new OracleParameter("RoutingKey", OracleDbType.NVarchar2, 512) { Value = publication.RoutingKey });
        command.Parameters.Add(new OracleParameter("InsertedAt", OracleDbType.TimeStampTZ) { Value = DateTimeOffset.UtcNow });
        command.Parameters.Add(new OracleParameter("Payload", OracleDbType.Clob)
        {
            Value = JsonSerializer.Serialize(new StoreMessage(message), AmanhecerSerializerContext.Default.StoreMessage)
        });
        command.CommandText = string.Format(Deposit, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateClaimCommand(IRdsTransaction transaction, Guid claimToken,
        DateTimeOffset now, DateTimeOffset invisibleUntil, int batchSize)
    {
        var command = CreateOracleCommand(transaction);
        AddId(command, "ClaimToken", claimToken);
        command.Parameters.Add(new OracleParameter("Now", OracleDbType.TimeStampTZ) { Value = now });
        command.CommandText = string.Format(SelectCandidates, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override async ValueTask<IReadOnlyCollection<OutboxEntry>> ClaimAsync(
        IRdsTransaction transaction, Guid claimToken, DateTimeOffset now,
        DateTimeOffset invisibleUntil, int batchSize, CancellationToken cancellationToken)
    {
        IReadOnlyCollection<OutboxEntry> entries;
#if NETFRAMEWORK
        using (var command = CreateClaimCommand(transaction, claimToken, now, invisibleUntil, batchSize))
#else
        await using (var command = CreateClaimCommand(transaction, claimToken, now, invisibleUntil, batchSize))
#endif
        {
            command.CommandTimeout = Configuration.CommandTimeout;
            command.Transaction = (OracleTransaction?)transaction.Transaction;
            var claimed = new List<OutboxEntry>();
#if NETFRAMEWORK
            using var reader = await command.ExecuteReaderAsync(cancellationToken);
#else
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
#endif
            while (claimed.Count < batchSize && await reader.ReadAsync(cancellationToken))
            {
                claimed.Add(ReadOutboxEntry(reader));
            }
            entries = claimed;
        }
        if (entries.Count == 0)
        {
            return entries;
        }
#if NETFRAMEWORK
        using var update = CreateOracleCommand(transaction);
#else
        await using var update = CreateOracleCommand(transaction);
#endif
        update.Transaction = (OracleTransaction?)transaction.Transaction;
        update.CommandTimeout = Configuration.CommandTimeout;
        var names = new List<string>(entries.Count);
        var index = 0;
        foreach (var entry in entries)
        {
            var name = "Id" + index++;
            names.Add(":" + name);
            AddId(update, name, entry.Id);
        }
        AddId(update, "ClaimToken", claimToken);
        update.Parameters.Add(new OracleParameter("InvisibleUntil", OracleDbType.TimeStampTZ) { Value = invisibleUntil });
        update.CommandText = string.Format(UpdateClaims, GetTable(), string.Join(",", names));
        await update.ExecuteNonQueryAsync(cancellationToken);
        return entries;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateMarkPublishedCommand(
        IRdsTransaction transaction, Guid id, Guid claimToken, DateTimeOffset publishedAt)
    {
        var command = CreateOracleCommand(transaction);
        AddId(command, "Id", id);
        AddId(command, "ClaimToken", claimToken);
        command.Parameters.Add(new OracleParameter("PublishedAt", OracleDbType.TimeStampTZ) { Value = publishedAt });
        command.CommandText = string.Format(MarkPublished, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateRenewClaimsCommand(IRdsTransaction transaction,
        IReadOnlyCollection<Guid> ids, Guid claimToken, DateTimeOffset invisibleUntil)
    {
        var command = CreateOracleCommand(transaction);
        var names = new List<string>(ids.Count);
        var index = 0;
        foreach (var id in ids)
        {
            var name = "Id" + index++;
            names.Add(":" + name);
            AddId(command, name, id);
        }
        AddId(command, "ClaimToken", claimToken);
        command.Parameters.Add(new OracleParameter("InvisibleUntil", OracleDbType.TimeStampTZ) { Value = invisibleUntil });
        command.CommandText = string.Format(RenewClaims, GetTable(), string.Join(",", names));
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateMarkFailedCommand(IRdsTransaction transaction,
        Guid id, Guid claimToken, string error, DateTimeOffset failedAt)
    {
        var command = CreateOracleCommand(transaction);
        AddId(command, "Id", id);
        AddId(command, "ClaimToken", claimToken);
        command.Parameters.Add(new OracleParameter("Error", OracleDbType.Clob) { Value = error });
        command.Parameters.Add(new OracleParameter("FailedAt", OracleDbType.TimeStampTZ) { Value = failedAt });
        command.CommandText = string.Format(MarkFailed, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateStatisticsCommand(IRdsTransaction transaction)
    {
        var command = CreateOracleCommand(transaction);
        command.CommandText = string.Format(Statistics, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateCleanupCommand(IRdsTransaction transaction, DateTimeOffset before, int batchSize)
    {
        var command = CreateOracleCommand(transaction);
        command.Parameters.Add(new OracleParameter("Before", OracleDbType.TimeStampTZ) { Value = before });
        command.Parameters.Add(new OracleParameter("BatchSize", OracleDbType.Int32) { Value = batchSize });
        command.CommandText = string.Format(Cleanup, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override bool IsDuplicated(Exception ex) =>
        ex is OracleException { Number: 1 } oracleException && oracleException.Message.Contains(
            OracleStoreNames.Create(Configuration.Table ?? "amanhecer_outbox", "publication_message_key"),
            StringComparison.OrdinalIgnoreCase);

    /// <inheritdoc/>
    protected override ValueTask<ITransaction> BeginClaimTransactionAsync(CancellationToken cancellationToken)
    {
        if (configuration.CreateTransaction)
        {
            return base.BeginClaimTransactionAsync(cancellationToken);
        }
        return new AmanhecerOracleTransactionManager(configuration.ConnectionString,
            true, configuration.IsolationLevel, false).BeginAsync(cancellationToken);
    }

    private static void AddId(OracleCommand command, string name, Guid id) =>
        command.Parameters.Add(new OracleParameter(name, OracleDbType.Raw, 16) { Value = id.ToByteArray() });

    private static OracleParameter Text(string name, string value) =>
        new(name, OracleDbType.NVarchar2, 200) { Value = value };

    private static OracleCommand CreateOracleCommand(DbConnection connection)
    {
        if (connection is not OracleConnection oracleConnection)
        {
            throw new InvalidOperationException("The outbox transaction must use an Oracle connection.");
        }
        var command = oracleConnection.CreateCommand();
        command.BindByName = true;
        return command;
    }

    private static OracleCommand CreateOracleCommand(IRdsTransaction transaction) => CreateOracleCommand(transaction.Connection);
    private string GetTable() => OracleStoreNames.Table(Configuration.Schema, Configuration.Table ?? "amanhecer_outbox");

    private const string Deposit =
        """
        MERGE INTO {0} target
        USING (SELECT :Id AS id, :MessageId AS message_id, :PublicationName AS publication_name,
            :RoutingKey AS routing_key, :InsertedAt AS inserted_at, :Payload AS payload FROM dual) src
        ON (target.publication_name = src.publication_name AND target.message_id = src.message_id)
        WHEN NOT MATCHED THEN INSERT (id, message_id, publication_name, routing_key, inserted_at, payload)
            VALUES (src.id, src.message_id, src.publication_name, src.routing_key, src.inserted_at, src.payload)
        """;

    private const string SelectCandidates =
        """
        SELECT id, publication_name, attempts + 1 AS attempts, payload, routing_key,
            :ClaimToken AS claim_token FROM {0}
        WHERE published_at IS NULL AND failed_at IS NULL
            AND (visible_timeout IS NULL OR visible_timeout <= :Now)
        ORDER BY inserted_at, id
        FOR UPDATE SKIP LOCKED
        """;

    private const string UpdateClaims =
        """
        UPDATE {0} SET visible_timeout = :InvisibleUntil, claim_token = :ClaimToken,
            attempts = attempts + 1 WHERE id IN ({1})
        """;

    private const string MarkPublished =
        """
        UPDATE {0} SET published_at = :PublishedAt, visible_timeout = NULL, claim_token = NULL
        WHERE id = :Id AND claim_token = :ClaimToken AND published_at IS NULL
        """;

    private const string RenewClaims =
        """
        UPDATE {0} SET visible_timeout = :InvisibleUntil
        WHERE id IN ({1}) AND claim_token = :ClaimToken
            AND published_at IS NULL AND failed_at IS NULL
        """;

    private const string MarkFailed =
        """
        UPDATE {0} SET failed_at = :FailedAt, last_error = :Error,
            visible_timeout = NULL, claim_token = NULL
        WHERE id = :Id AND claim_token = :ClaimToken
            AND published_at IS NULL AND failed_at IS NULL
        """;

    private const string Statistics =
        """
        SELECT
            COALESCE(SUM(CASE WHEN failed_at IS NULL THEN 1 ELSE 0 END), 0),
            COALESCE(SUM(CASE WHEN failed_at IS NOT NULL THEN 1 ELSE 0 END), 0),
            MIN(CASE WHEN failed_at IS NULL THEN inserted_at END)
        FROM {0} WHERE published_at IS NULL
        """;

    private const string Cleanup =
        """
        DELETE FROM {0} WHERE ROWID IN (SELECT ROWID FROM {0}
            WHERE published_at IS NOT NULL AND published_at < :Before AND ROWNUM <= :BatchSize)
        """;
}
