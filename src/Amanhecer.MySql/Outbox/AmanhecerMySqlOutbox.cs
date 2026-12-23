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
using Amanhecer.MySql.Transaction;
using MySqlConnector;
using AmanhecerSerializerContext = Amanhecer.Messaging.Serializer.AmanhecerSerializerContext;

namespace Amanhecer.MySql.Outbox;

/// <summary>A fenced, retryable outbox backed by MySQL.</summary>
public class AmanhecerMySqlOutbox(AmanhecerMySqlOutboxConfiguration configuration)
    : AmanhecerRdsOutbox(configuration), IProvisionableStore
{
    /// <inheritdoc/>
    public override ITransactionManager TransactionManager
    {
        get => field ??= new AmanhecerMySqlTransactionManager(configuration.ConnectionString,
            configuration.CreateTransaction, configuration.IsolationLevel, configuration.UseTransactionScope);
        set;
    }

    /// <inheritdoc/>
    public async ValueTask ProvisionAsync(CancellationToken cancellationToken = default)
    {
        var provisioner = new AmanhecerMySqlOutboxProvisioner(Configuration);
        switch (Configuration.ProvisionerStrategy)
        {
            case StoreProvisionerStrategy.AssumeExists: return;
            case StoreProvisionerStrategy.ValidateIfExists:
                if (!await provisioner.ExistsAsync(cancellationToken))
                {
                    throw new InvalidOperationException("The configured MySQL outbox table does not exist.");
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
        var command = CreateMySqlCommand(connection);
        command.Parameters.Add(new MySqlParameter("@Id", MySqlDbType.VarChar, 36) { Value = Uuid.NewGuid().ToString() });
        command.Parameters.Add(Text("@MessageId", message.Id));
        command.Parameters.Add(Text("@PublicationName", publication.Name));
        command.Parameters.Add(new MySqlParameter("@RoutingKey", MySqlDbType.VarChar, 512) { Value = publication.RoutingKey });
        command.Parameters.Add(new MySqlParameter("@InsertedAt", MySqlDbType.DateTime) { Value = DateTimeOffset.UtcNow.UtcDateTime });
        command.Parameters.Add(new MySqlParameter("@Payload", MySqlDbType.JSON)
        {
            Value = JsonSerializer.Serialize(new StoreMessage(message), AmanhecerSerializerContext.Default.StoreMessage)
        });
        command.CommandText = string.Format(Deposit, GetTable(connection));
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateClaimCommand(IRdsTransaction transaction, Guid claimToken,
        DateTimeOffset now, DateTimeOffset invisibleUntil, int batchSize)
    {
        var command = CreateMySqlCommand(transaction);
        command.Parameters.Add(new MySqlParameter("@ClaimToken", MySqlDbType.VarChar, 36) { Value = claimToken.ToString() });
        command.Parameters.Add(new MySqlParameter("@Now", MySqlDbType.DateTime) { Value = now.UtcDateTime });
        command.Parameters.Add(new MySqlParameter("@BatchSize", MySqlDbType.Int32) { Value = batchSize });
        command.Parameters.Add(new MySqlParameter("@InvisibleUntil", MySqlDbType.DateTime) { Value = invisibleUntil.UtcDateTime });
        command.CommandText = string.Format(ClaimCandidates, GetTable(transaction.Connection));
        return command;
    }

    /// <inheritdoc/>
    protected override async ValueTask<IReadOnlyCollection<OutboxEntry>> ClaimAsync(
        IRdsTransaction transaction, Guid claimToken, DateTimeOffset now,
        DateTimeOffset invisibleUntil, int batchSize, CancellationToken cancellationToken)
    {
#if NETFRAMEWORK || NETSTANDARD
        using (var command = CreateClaimCommand(transaction, claimToken, now, invisibleUntil, batchSize))
#else
        await using (var command = CreateClaimCommand(transaction, claimToken, now, invisibleUntil, batchSize))
#endif
        {
            command.CommandTimeout = Configuration.CommandTimeout;
            command.Transaction = (MySqlTransaction?)transaction.Transaction;
            await command.ExecuteNonQueryAsync(cancellationToken);
        }

#if NETFRAMEWORK || NETSTANDARD
        using var select = CreateMySqlCommand(transaction);
#else
        await using var select = CreateMySqlCommand(transaction);
#endif
        select.CommandTimeout = Configuration.CommandTimeout;
        select.Transaction = (MySqlTransaction?)transaction.Transaction;
        AddId(select, "@ClaimToken", claimToken);
        select.CommandText = string.Format(SelectClaimed, GetTable(transaction.Connection));
        return await ExecuteClaimCommandAsync(select, cancellationToken);
    }

    /// <inheritdoc/>
    protected override DbCommand CreateMarkPublishedCommand(
        IRdsTransaction transaction, Guid id, Guid claimToken, DateTimeOffset publishedAt)
    {
        var command = CreateMySqlCommand(transaction);
        AddId(command, "@Id", id);
        AddId(command, "@ClaimToken", claimToken);
        command.Parameters.Add(new MySqlParameter("@PublishedAt", MySqlDbType.DateTime) { Value = publishedAt.UtcDateTime });
        command.CommandText = string.Format(MarkPublished, GetTable(transaction.Connection));
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateRenewClaimsCommand(IRdsTransaction transaction,
        IReadOnlyCollection<Guid> ids, Guid claimToken, DateTimeOffset invisibleUntil)
    {
        var command = CreateMySqlCommand(transaction);
        var names = new List<string>(ids.Count);
        var index = 0;
        foreach (var id in ids)
        {
            var name = "@Id" + index++;
            names.Add(name);
            AddId(command, name, id);
        }
        AddId(command, "@ClaimToken", claimToken);
        command.Parameters.Add(new MySqlParameter("@InvisibleUntil", MySqlDbType.DateTime) { Value = invisibleUntil.UtcDateTime });
        command.CommandText = string.Format(RenewClaims, GetTable(transaction.Connection), string.Join(",", names));
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateMarkFailedCommand(IRdsTransaction transaction,
        Guid id, Guid claimToken, string error, DateTimeOffset failedAt)
    {
        var command = CreateMySqlCommand(transaction);
        AddId(command, "@Id", id);
        AddId(command, "@ClaimToken", claimToken);
        command.Parameters.Add(new MySqlParameter("@Error", MySqlDbType.Text) { Value = error });
        command.Parameters.Add(new MySqlParameter("@FailedAt", MySqlDbType.DateTime) { Value = failedAt.UtcDateTime });
        command.CommandText = string.Format(MarkFailed, GetTable(transaction.Connection));
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateStatisticsCommand(IRdsTransaction transaction)
    {
        var command = CreateMySqlCommand(transaction);
        command.CommandText = string.Format(Statistics, GetTable(transaction.Connection));
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateCleanupCommand(IRdsTransaction transaction, DateTimeOffset before, int batchSize)
    {
        var command = CreateMySqlCommand(transaction);
        command.Parameters.Add(new MySqlParameter("@Before", MySqlDbType.DateTime) { Value = before.UtcDateTime });
        command.Parameters.Add(new MySqlParameter("@BatchSize", MySqlDbType.Int32) { Value = batchSize });
        command.CommandText = string.Format(Cleanup, GetTable(transaction.Connection));
        return command;
    }

    /// <inheritdoc/>
    protected override bool IsDuplicated(Exception ex) =>
        ex is MySqlException { Number: 1062 } mysqlException && mysqlException.Message.Contains(
            MySqlStoreNames.Create(Configuration.Table ?? "amanhecer_outbox", "publication_message_key"),
            StringComparison.OrdinalIgnoreCase);

    /// <inheritdoc/>
    protected override ValueTask<ITransaction> BeginClaimTransactionAsync(CancellationToken cancellationToken)
    {
        if (configuration.CreateTransaction)
        {
            return base.BeginClaimTransactionAsync(cancellationToken);
        }
        return new AmanhecerMySqlTransactionManager(configuration.ConnectionString,
            true, configuration.IsolationLevel, false).BeginAsync(cancellationToken);
    }

    private static void AddId(MySqlCommand command, string name, Guid id) =>
        command.Parameters.Add(new MySqlParameter(name, MySqlDbType.VarChar, 36) { Value = id.ToString() });

    private static MySqlParameter Text(string name, string value) =>
        new(name, MySqlDbType.VarChar, 200) { Value = value };

    private static MySqlCommand CreateMySqlCommand(DbConnection connection)
    {
        if (connection is not MySqlConnection mysqlConnection)
        {
            throw new InvalidOperationException("The outbox transaction must use a MySQL connection.");
        }
        return mysqlConnection.CreateCommand();
    }

    private static MySqlCommand CreateMySqlCommand(IRdsTransaction transaction) => CreateMySqlCommand(transaction.Connection);

    private string GetTable(DbConnection connection) => MySqlStoreNames.Table(
        Configuration.Schema ?? ((MySqlConnection)connection).Database, Configuration.Table ?? "amanhecer_outbox");

    private const string Deposit =
        """
        INSERT INTO {0} (id, message_id, publication_name, routing_key, inserted_at, payload)
        VALUES (@Id, @MessageId, @PublicationName, @RoutingKey, @InsertedAt, @Payload);
        """;

    private const string ClaimCandidates =
        """
        UPDATE {0} SET visible_timeout = @InvisibleUntil, claim_token = @ClaimToken,
            attempts = attempts + 1
        WHERE published_at IS NULL AND failed_at IS NULL
            AND (visible_timeout IS NULL OR visible_timeout <= @Now)
        ORDER BY inserted_at, id LIMIT @BatchSize;
        """;

    private const string SelectClaimed =
        """
        SELECT id, publication_name, attempts, payload, routing_key, claim_token
        FROM {0} WHERE claim_token = @ClaimToken ORDER BY inserted_at, id;
        """;

    private const string MarkPublished =
        """
        UPDATE {0} SET published_at = @PublishedAt, visible_timeout = NULL, claim_token = NULL
        WHERE id = @Id AND claim_token = @ClaimToken AND published_at IS NULL;
        """;

    private const string RenewClaims =
        """
        UPDATE {0} SET visible_timeout = @InvisibleUntil
        WHERE id IN ({1}) AND claim_token = @ClaimToken
            AND published_at IS NULL AND failed_at IS NULL;
        """;

    private const string MarkFailed =
        """
        UPDATE {0} SET failed_at = @FailedAt, last_error = @Error,
            visible_timeout = NULL, claim_token = NULL
        WHERE id = @Id AND claim_token = @ClaimToken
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
        DELETE FROM {0} WHERE published_at IS NOT NULL AND published_at < @Before
        ORDER BY published_at LIMIT @BatchSize;
        """;
}
