using System;
using System.Collections.Generic;
using System.Data;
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
using Amanhecer.SqlServer.Transaction;
using Microsoft.Data.SqlClient;
using AmanhecerSerializerContext = Amanhecer.Messaging.Serializer.AmanhecerSerializerContext;

namespace Amanhecer.SqlServer.Outbox;

/// <summary>A fenced, retryable outbox backed by SQL Server.</summary>
public class AmanhecerSqlServerOutbox(AmanhecerSqlServerOutboxConfiguration configuration)
    : AmanhecerRdsOutbox(configuration), IProvisionableStore
{
    /// <inheritdoc/>
    public override ITransactionManager TransactionManager
    {
        get => field ??= new AmanhecerSqlServerTransactionManager(configuration.ConnectionString,
            configuration.CreateTransaction, configuration.IsolationLevel, configuration.UseTransactionScope);
        set;
    }

    /// <inheritdoc/>
    public async ValueTask ProvisionAsync(CancellationToken cancellationToken = default)
    {
        var provisioner = new AmanhecerSqlServerOutboxProvisioner(Configuration);
        switch (Configuration.ProvisionerStrategy)
        {
            case StoreProvisionerStrategy.AssumeExists: return;
            case StoreProvisionerStrategy.ValidateIfExists:
                if (!await provisioner.ExistsAsync(cancellationToken))
                {
                    throw new InvalidOperationException($"The SQL Server outbox table '{GetTable()}' does not exist.");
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
        var command = CreateSqlCommand(connection);
        command.Parameters.Add(new SqlParameter("@Id", SqlDbType.UniqueIdentifier) { Value = Uuid.NewGuid() });
        command.Parameters.Add(Text("@MessageId", message.Id));
        command.Parameters.Add(Text("@PublicationName", publication.Name));
        command.Parameters.Add(new SqlParameter("@RoutingKey", SqlDbType.NVarChar, 512) { Value = publication.RoutingKey });
        command.Parameters.Add(new SqlParameter("@InsertedAt", SqlDbType.DateTimeOffset) { Value = DateTimeOffset.UtcNow });
        command.Parameters.Add(new SqlParameter("@Payload", SqlDbType.NVarChar, -1)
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
        var command = CreateSqlCommand(transaction);
        command.Parameters.Add(new SqlParameter("@ClaimToken", SqlDbType.UniqueIdentifier) { Value = claimToken });
        command.Parameters.Add(new SqlParameter("@Now", SqlDbType.DateTimeOffset) { Value = now });
        command.Parameters.Add(new SqlParameter("@InvisibleUntil", SqlDbType.DateTimeOffset) { Value = invisibleUntil });
        command.Parameters.Add(new SqlParameter("@BatchSize", SqlDbType.Int) { Value = batchSize });
        command.CommandText = string.Format(Claim, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateMarkPublishedCommand(
        IRdsTransaction transaction, Guid id, Guid claimToken, DateTimeOffset publishedAt)
    {
        var command = CreateSqlCommand(transaction);
        command.Parameters.Add(new SqlParameter("@Id", SqlDbType.UniqueIdentifier) { Value = id });
        command.Parameters.Add(new SqlParameter("@ClaimToken", SqlDbType.UniqueIdentifier) { Value = claimToken });
        command.Parameters.Add(new SqlParameter("@PublishedAt", SqlDbType.DateTimeOffset) { Value = publishedAt });
        command.CommandText = string.Format(MarkPublished, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateRenewClaimsCommand(IRdsTransaction transaction,
        IReadOnlyCollection<Guid> ids, Guid claimToken, DateTimeOffset invisibleUntil)
    {
        var command = CreateSqlCommand(transaction);
        var names = new List<string>(ids.Count);
        var index = 0;
        foreach (var id in ids)
        {
            var name = "@Id" + index++;
            names.Add(name);
            command.Parameters.Add(new SqlParameter(name, SqlDbType.UniqueIdentifier) { Value = id });
        }
        command.Parameters.Add(new SqlParameter("@ClaimToken", SqlDbType.UniqueIdentifier) { Value = claimToken });
        command.Parameters.Add(new SqlParameter("@InvisibleUntil", SqlDbType.DateTimeOffset) { Value = invisibleUntil });
        command.CommandText = string.Format(RenewClaims, GetTable(), string.Join(",", names));
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateMarkFailedCommand(IRdsTransaction transaction,
        Guid id, Guid claimToken, string error, DateTimeOffset failedAt)
    {
        var command = CreateSqlCommand(transaction);
        command.Parameters.Add(new SqlParameter("@Id", SqlDbType.UniqueIdentifier) { Value = id });
        command.Parameters.Add(new SqlParameter("@ClaimToken", SqlDbType.UniqueIdentifier) { Value = claimToken });
        command.Parameters.Add(new SqlParameter("@Error", SqlDbType.NVarChar, -1) { Value = error });
        command.Parameters.Add(new SqlParameter("@FailedAt", SqlDbType.DateTimeOffset) { Value = failedAt });
        command.CommandText = string.Format(MarkFailed, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateStatisticsCommand(IRdsTransaction transaction)
    {
        var command = CreateSqlCommand(transaction);
        command.CommandText = string.Format(Statistics, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateCleanupCommand(IRdsTransaction transaction, DateTimeOffset before, int batchSize)
    {
        var command = CreateSqlCommand(transaction);
        command.Parameters.Add(new SqlParameter("@Before", SqlDbType.DateTimeOffset) { Value = before });
        command.Parameters.Add(new SqlParameter("@BatchSize", SqlDbType.Int) { Value = batchSize });
        command.CommandText = string.Format(Cleanup, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override bool IsDuplicated(Exception ex) =>
        ex is SqlException { Number: 2601 or 2627 } sqlException &&
        sqlException.Message.Contains(SqlServerStoreNames.Create(
            Configuration.Table ?? "amanhecer_outbox", "publication_message_key"), StringComparison.OrdinalIgnoreCase);

    private static SqlParameter Text(string name, string value) =>
        new(name, SqlDbType.NVarChar, 200) { Value = value };

    private static SqlCommand CreateSqlCommand(DbConnection connection)
    {
        if (connection is not SqlConnection sqlConnection)
        {
            throw new InvalidOperationException("The outbox transaction must use a SQL Server connection.");
        }
        return sqlConnection.CreateCommand();
    }

    private static SqlCommand CreateSqlCommand(IRdsTransaction transaction) => CreateSqlCommand(transaction.Connection);

    private string GetTable() => SqlServerStoreNames.Table(Configuration.Schema, Configuration.Table ?? "amanhecer_outbox");

    private const string Deposit =
        """
        INSERT INTO {0} (id, message_id, publication_name, routing_key, inserted_at, payload)
        SELECT @Id, @MessageId, @PublicationName, @RoutingKey, @InsertedAt, @Payload
        WHERE NOT EXISTS (SELECT 1 FROM {0} WITH (UPDLOCK, HOLDLOCK)
            WHERE publication_name = @PublicationName AND message_id = @MessageId);
        """;

    private const string Claim =
        """
        ;WITH candidates AS (
            SELECT TOP (@BatchSize) id, publication_name, attempts, payload, routing_key,
                claim_token, visible_timeout
            FROM {0} WITH (UPDLOCK, ROWLOCK)
            WHERE published_at IS NULL AND failed_at IS NULL
                AND (visible_timeout IS NULL OR visible_timeout <= @Now)
            ORDER BY inserted_at, id)
        UPDATE candidates SET visible_timeout = @InvisibleUntil, claim_token = @ClaimToken,
            attempts = attempts + 1
        OUTPUT inserted.id, inserted.publication_name, inserted.attempts, inserted.payload,
            inserted.routing_key, inserted.claim_token;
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
        "DELETE TOP (@BatchSize) FROM {0} WHERE published_at IS NOT NULL AND published_at < @Before;";
}
