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
using Amanhecer.Db2.Transaction;
using Amanhecer.Messaging.Inboxes;
using Amanhecer.Messaging.Serializer;
using IBM.Data.Db2;
using AmanhecerSerializerContext = Amanhecer.Messaging.Serializer.AmanhecerSerializerContext;

namespace Amanhecer.Db2.Inbox;

/// <summary>An inbox backed by a Db2 LUW table.</summary>
public class AmanhecerDb2Inbox(AmanhecerDb2InboxConfiguration configuration)
    : AmanhecerRdsInbox(configuration), IProvisionableStore
{
    /// <inheritdoc/>
    public override ITransactionManager TransactionManager { get; set; } =
        new AmanhecerDb2TransactionManager(configuration.ConnectionString,
            configuration.CreateTransaction, configuration.IsolationLevel, configuration.UseTransactionScope);

    /// <inheritdoc/>
    public async ValueTask ProvisionAsync(CancellationToken cancellationToken = default)
    {
        var provisioner = new AmanhecerDb2InboxProvisioner(Configuration);
        switch (Configuration.ProvisionerStrategy)
        {
            case StoreProvisionerStrategy.AssumeExists: return;
            case StoreProvisionerStrategy.ValidateIfExists:
                if (!await provisioner.ExistsAsync(cancellationToken))
                {
                    throw new InvalidOperationException("The configured Db2 inbox table does not exist.");
                }
                return;
            case StoreProvisionerStrategy.CreateIfNotExists:
                await provisioner.ProvisionAsync(cancellationToken);
                return;
            default: throw new ArgumentOutOfRangeException(nameof(Configuration.ProvisionerStrategy));
        }
    }

    /// <inheritdoc/>
    protected override DbCommand CreateInsertCommand(DbConnection connection, Message message)
    {
        var command = CreateDb2Command(connection);
        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);
        command.Parameters.Add(Text("@MessageId", message.Id));
        command.Parameters.Add(Text("@SubscriptionName", subscription.Name));
        command.Parameters.Add(new DB2Parameter("@At", DB2Type.Timestamp) { Value = DateTimeOffset.UtcNow.UtcDateTime });
        if (Configuration.Mode == InboxMode.Full)
        {
            command.Parameters.Add(new DB2Parameter("@Payload", DB2Type.Clob)
            {
                Value = JsonSerializer.Serialize(new StoreMessage(message), AmanhecerSerializerContext.Default.StoreMessage)
            });
            command.CommandText = string.Format(FullInsert, GetTable());
        }
        else
        {
            command.CommandText = string.Format(SimpleInsert, GetTable());
        }
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateExistsCommand(DbConnection connection, Message message)
    {
        var command = CreateDb2Command(connection);
        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);
        command.Parameters.Add(Text("@MessageId", message.Id));
        command.Parameters.Add(Text("@SubscriptionName", subscription.Name));
        command.CommandText = string.Format(Exists, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateDeleteCommand(DbConnection connection, DateTimeOffset before, int batchSize)
    {
        var command = CreateDb2Command(connection);
        command.Parameters.Add(new DB2Parameter("@Before", DB2Type.Timestamp) { Value = before.UtcDateTime });
        command.Parameters.Add(new DB2Parameter("@BatchSize", DB2Type.Integer) { Value = batchSize });
        command.CommandText = string.Format(Delete, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override bool IsDuplicated(Exception ex) =>
        ex is DB2Exception { SqlState: "23505" } db2Exception && db2Exception.Message.Contains(
            Db2StoreNames.Create(Configuration.Table ?? "amanhecer_inbox", "pkey"), StringComparison.OrdinalIgnoreCase);

    private static DB2Parameter Text(string name, string value) =>
        new(name, DB2Type.VarChar, 200) { Value = value };

    private static DB2Command CreateDb2Command(DbConnection connection)
    {
        if (connection is not DB2Connection db2Connection)
        {
            throw new InvalidOperationException("The inbox transaction must use a Db2 connection.");
        }
        return db2Connection.CreateCommand();
    }

    private string GetTable() => Db2StoreNames.Table(Configuration.Schema, Configuration.Table ?? "amanhecer_inbox");

    private const string SimpleInsert =
        """
        MERGE INTO {0} AS target
        USING (VALUES (@MessageId, @SubscriptionName, @At))
            AS src(message_id, subscription_name, at)
        ON target.subscription_name = src.subscription_name AND target.message_id = src.message_id
        WHEN NOT MATCHED THEN INSERT (message_id, subscription_name, at)
            VALUES (src.message_id, src.subscription_name, src.at)
        """;

    private const string FullInsert =
        """
        MERGE INTO {0} AS target
        USING (VALUES (@MessageId, @SubscriptionName, @At, @Payload))
            AS src(message_id, subscription_name, at, payload)
        ON target.subscription_name = src.subscription_name AND target.message_id = src.message_id
        WHEN NOT MATCHED THEN INSERT (message_id, subscription_name, at, payload)
            VALUES (src.message_id, src.subscription_name, src.at, src.payload)
        """;

    private const string Exists =
        """
        SELECT COUNT(*) FROM SYSIBM.SYSDUMMY1 WHERE EXISTS (SELECT 1 FROM {0}
            WHERE message_id = @MessageId AND subscription_name = @SubscriptionName)
        """;

    private const string Delete =
        """
        DELETE FROM {0} WHERE (subscription_name, message_id) IN (
            SELECT subscription_name, message_id FROM {0}
            WHERE at < @Before FETCH FIRST @BatchSize ROWS ONLY)
        """;
}
