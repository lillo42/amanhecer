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
using Amanhecer.Db2.Transaction;
using Amanhecer.Messaging.Outboxes;
using Amanhecer.Messaging.Serializer;
using IBM.Data.Db2;
using AmanhecerSerializerContext = Amanhecer.Messaging.Serializer.AmanhecerSerializerContext;

namespace Amanhecer.Db2.Outbox;

/// <summary>A fenced, retryable outbox backed by Db2 LUW.</summary>
public class AmanhecerDb2Outbox(AmanhecerDb2OutboxConfiguration configuration)
    : AmanhecerRdsOutbox(configuration), IProvisionableStore
{
    /// <inheritdoc/>
    public override ITransactionManager TransactionManager
    {
        get => field ??= new AmanhecerDb2TransactionManager(configuration.ConnectionString,
            configuration.CreateTransaction, configuration.IsolationLevel, configuration.UseTransactionScope);
        set;
    }

    /// <inheritdoc/>
    public async ValueTask ProvisionAsync(CancellationToken cancellationToken = default)
    {
        var provisioner = new AmanhecerDb2OutboxProvisioner(Configuration);
        switch (Configuration.ProvisionerStrategy)
        {
            case StoreProvisionerStrategy.AssumeExists: return;
            case StoreProvisionerStrategy.ValidateIfExists:
                if (!await provisioner.ExistsAsync(cancellationToken))
                {
                    throw new InvalidOperationException("The configured Db2 outbox table does not exist.");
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
        var command = CreateDb2Command(connection);
        AddId(command, "@Id", Uuid.NewGuid());
        command.Parameters.Add(Text("@MessageId", message.Id));
        command.Parameters.Add(Text("@PublicationName", publication.Name));
        command.Parameters.Add(new DB2Parameter("@RoutingKey", DB2Type.VarChar, 512) { Value = publication.RoutingKey });
        command.Parameters.Add(new DB2Parameter("@InsertedAt", DB2Type.Timestamp) { Value = DateTimeOffset.UtcNow.UtcDateTime });
        command.Parameters.Add(new DB2Parameter("@Payload", DB2Type.Clob)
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
        var command = CreateDb2Command(transaction);
        AddId(command, "@ClaimToken", claimToken);
        command.Parameters.Add(new DB2Parameter("@Now", DB2Type.Timestamp) { Value = now.UtcDateTime });
        command.Parameters.Add(new DB2Parameter("@BatchSize", DB2Type.Integer) { Value = batchSize });
        command.CommandText = string.Format(SelectCandidates, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override async ValueTask<IReadOnlyCollection<OutboxEntry>> ClaimAsync(
        IRdsTransaction transaction, Guid claimToken, DateTimeOffset now,
        DateTimeOffset invisibleUntil, int batchSize, CancellationToken cancellationToken)
    {
        IReadOnlyCollection<OutboxEntry> entries;
        await using (var command = CreateClaimCommand(transaction, claimToken, now, invisibleUntil, batchSize))
        {
            command.CommandTimeout = Configuration.CommandTimeout;
            command.Transaction = (DB2Transaction?)transaction.Transaction;
            entries = await ExecuteClaimCommandAsync(command, cancellationToken);
        }
        if (entries.Count == 0)
        {
            return entries;
        }
        await using var update = CreateDb2Command(transaction);
        update.Transaction = (DB2Transaction?)transaction.Transaction;
        update.CommandTimeout = Configuration.CommandTimeout;
        var names = new List<string>(entries.Count);
        var index = 0;
        foreach (var entry in entries)
        {
            var name = "@Id" + index++;
            names.Add(name);
            AddId(update, name, entry.Id);
        }
        AddId(update, "@ClaimToken", claimToken);
        update.Parameters.Add(new DB2Parameter("@InvisibleUntil", DB2Type.Timestamp) { Value = invisibleUntil.UtcDateTime });
        update.CommandText = string.Format(UpdateClaims, GetTable(), string.Join(",", names));
        await update.ExecuteNonQueryAsync(cancellationToken);
        return entries;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateMarkPublishedCommand(
        IRdsTransaction transaction, Guid id, Guid claimToken, DateTimeOffset publishedAt)
    {
        var command = CreateDb2Command(transaction);
        AddId(command, "@Id", id);
        AddId(command, "@ClaimToken", claimToken);
        command.Parameters.Add(new DB2Parameter("@PublishedAt", DB2Type.Timestamp) { Value = publishedAt.UtcDateTime });
        command.CommandText = string.Format(MarkPublished, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateRenewClaimsCommand(IRdsTransaction transaction,
        IReadOnlyCollection<Guid> ids, Guid claimToken, DateTimeOffset invisibleUntil)
    {
        var command = CreateDb2Command(transaction);
        var names = new List<string>(ids.Count);
        var index = 0;
        foreach (var id in ids)
        {
            var name = "@Id" + index++;
            names.Add(name);
            AddId(command, name, id);
        }
        AddId(command, "@ClaimToken", claimToken);
        command.Parameters.Add(new DB2Parameter("@InvisibleUntil", DB2Type.Timestamp) { Value = invisibleUntil.UtcDateTime });
        command.CommandText = string.Format(RenewClaims, GetTable(), string.Join(",", names));
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateMarkFailedCommand(IRdsTransaction transaction,
        Guid id, Guid claimToken, string error, DateTimeOffset failedAt)
    {
        var command = CreateDb2Command(transaction);
        AddId(command, "@Id", id);
        AddId(command, "@ClaimToken", claimToken);
        command.Parameters.Add(new DB2Parameter("@Error", DB2Type.Clob) { Value = error });
        command.Parameters.Add(new DB2Parameter("@FailedAt", DB2Type.Timestamp) { Value = failedAt.UtcDateTime });
        command.CommandText = string.Format(MarkFailed, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateStatisticsCommand(IRdsTransaction transaction)
    {
        var command = CreateDb2Command(transaction);
        command.CommandText = string.Format(Statistics, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateCleanupCommand(IRdsTransaction transaction, DateTimeOffset before, int batchSize)
    {
        var command = CreateDb2Command(transaction);
        command.Parameters.Add(new DB2Parameter("@Before", DB2Type.Timestamp) { Value = before.UtcDateTime });
        command.Parameters.Add(new DB2Parameter("@BatchSize", DB2Type.Integer) { Value = batchSize });
        command.CommandText = string.Format(Cleanup, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override bool IsDuplicated(Exception ex) =>
        ex is DB2Exception { SqlState: "23505" } db2Exception && db2Exception.Message.Contains(
            Db2StoreNames.Create(Configuration.Table ?? "amanhecer_outbox", "publication_message_key"),
            StringComparison.OrdinalIgnoreCase);

    /// <inheritdoc/>
    protected override ValueTask<ITransaction> BeginClaimTransactionAsync(CancellationToken cancellationToken)
    {
        if (configuration.CreateTransaction)
        {
            return base.BeginClaimTransactionAsync(cancellationToken);
        }
        return new AmanhecerDb2TransactionManager(configuration.ConnectionString,
            true, configuration.IsolationLevel, false).BeginAsync(cancellationToken);
    }

    private static void AddId(DB2Command command, string name, Guid id) =>
        command.Parameters.Add(new DB2Parameter(name, DB2Type.Char, 36) { Value = id.ToString() });

    private static DB2Parameter Text(string name, string value) =>
        new(name, DB2Type.VarChar, 200) { Value = value };

    private static DB2Command CreateDb2Command(DbConnection connection)
    {
        if (connection is not DB2Connection db2Connection)
        {
            throw new InvalidOperationException("The outbox transaction must use a Db2 connection.");
        }
        return db2Connection.CreateCommand();
    }

    private static DB2Command CreateDb2Command(IRdsTransaction transaction) => CreateDb2Command(transaction.Connection);
    private string GetTable() => Db2StoreNames.Table(Configuration.Schema, Configuration.Table ?? "amanhecer_outbox");

    private const string Deposit =
        """
        MERGE INTO {0} AS target
        USING (VALUES (@Id, @MessageId, @PublicationName, @RoutingKey, @InsertedAt, @Payload))
            AS src(id, message_id, publication_name, routing_key, inserted_at, payload)
        ON target.publication_name = src.publication_name AND target.message_id = src.message_id
        WHEN NOT MATCHED THEN INSERT (id, message_id, publication_name, routing_key, inserted_at, payload)
            VALUES (src.id, src.message_id, src.publication_name, src.routing_key, src.inserted_at, src.payload)
        """;

    private const string SelectCandidates =
        """
        SELECT id, publication_name, attempts + 1 AS attempts, payload, routing_key,
            CAST(@ClaimToken AS CHAR(36)) AS claim_token FROM {0}
        WHERE published_at IS NULL AND failed_at IS NULL
            AND (visible_timeout IS NULL OR visible_timeout <= @Now)
        ORDER BY inserted_at, id FETCH FIRST CAST(@BatchSize AS INTEGER) ROWS ONLY
        WITH RS USE AND KEEP UPDATE LOCKS SKIP LOCKED DATA
        """;

    private const string UpdateClaims =
        """
        UPDATE {0} SET visible_timeout = @InvisibleUntil, claim_token = @ClaimToken,
            attempts = attempts + 1 WHERE id IN ({1})
        """;

    private const string MarkPublished =
        """
        UPDATE {0} SET published_at = @PublishedAt, visible_timeout = NULL, claim_token = NULL
        WHERE id = @Id AND claim_token = @ClaimToken AND published_at IS NULL
        """;

    private const string RenewClaims =
        """
        UPDATE {0} SET visible_timeout = @InvisibleUntil
        WHERE id IN ({1}) AND claim_token = @ClaimToken
            AND published_at IS NULL AND failed_at IS NULL
        """;

    private const string MarkFailed =
        """
        UPDATE {0} SET failed_at = @FailedAt, last_error = @Error,
            visible_timeout = NULL, claim_token = NULL
        WHERE id = @Id AND claim_token = @ClaimToken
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
        DELETE FROM {0} WHERE id IN (SELECT id FROM {0}
            WHERE published_at IS NOT NULL AND published_at < @Before
            FETCH FIRST CAST(@BatchSize AS INTEGER) ROWS ONLY)
        """;
}
