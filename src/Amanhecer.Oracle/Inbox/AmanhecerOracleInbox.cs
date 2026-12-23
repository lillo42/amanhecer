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
using Amanhecer.Oracle.Transaction;
using Oracle.ManagedDataAccess.Client;
using AmanhecerSerializerContext = Amanhecer.Messaging.Serializer.AmanhecerSerializerContext;

namespace Amanhecer.Oracle.Inbox;

/// <summary>An inbox backed by an Oracle table.</summary>
public class AmanhecerOracleInbox(AmanhecerOracleInboxConfiguration configuration)
    : AmanhecerRdsInbox(configuration), IProvisionableStore
{
    /// <inheritdoc/>
    public override ITransactionManager TransactionManager { get; set; } =
        new AmanhecerOracleTransactionManager(configuration.ConnectionString,
            configuration.CreateTransaction, configuration.IsolationLevel, configuration.UseTransactionScope);

    /// <inheritdoc/>
    public async ValueTask ProvisionAsync(CancellationToken cancellationToken = default)
    {
        var provisioner = new AmanhecerOracleInboxProvisioner(Configuration);
        switch (Configuration.ProvisionerStrategy)
        {
            case StoreProvisionerStrategy.AssumeExists: return;
            case StoreProvisionerStrategy.ValidateIfExists:
                if (!await provisioner.ExistsAsync(cancellationToken))
                {
                    throw new InvalidOperationException("The configured Oracle inbox table does not exist.");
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
        var command = CreateOracleCommand(connection);
        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);
        command.Parameters.Add(Text("MessageId", message.Id));
        command.Parameters.Add(Text("SubscriptionName", subscription.Name));
        command.Parameters.Add(new OracleParameter("At", OracleDbType.TimeStampTZ) { Value = DateTimeOffset.UtcNow });
        if (Configuration.Mode == InboxMode.Full)
        {
            command.Parameters.Add(new OracleParameter("Payload", OracleDbType.Clob)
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
        var command = CreateOracleCommand(connection);
        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);
        command.Parameters.Add(Text("MessageId", message.Id));
        command.Parameters.Add(Text("SubscriptionName", subscription.Name));
        command.CommandText = string.Format(Exists, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateDeleteCommand(DbConnection connection, DateTimeOffset before, int batchSize)
    {
        var command = CreateOracleCommand(connection);
        command.Parameters.Add(new OracleParameter("Before", OracleDbType.TimeStampTZ) { Value = before });
        command.Parameters.Add(new OracleParameter("BatchSize", OracleDbType.Int32) { Value = batchSize });
        command.CommandText = string.Format(Delete, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override bool IsDuplicated(Exception ex) =>
        ex is OracleException { Number: 1 } oracleException && oracleException.Message.Contains(
            OracleStoreNames.Create(Configuration.Table ?? "amanhecer_inbox", "pkey"), StringComparison.OrdinalIgnoreCase);

    private static OracleParameter Text(string name, string value) =>
        new(name, OracleDbType.NVarchar2, 200) { Value = value };

    private static OracleCommand CreateOracleCommand(DbConnection connection)
    {
        if (connection is not OracleConnection oracleConnection)
        {
            throw new InvalidOperationException("The inbox transaction must use an Oracle connection.");
        }
        var command = oracleConnection.CreateCommand();
        command.BindByName = true;
        return command;
    }

    private string GetTable() => OracleStoreNames.Table(Configuration.Schema, Configuration.Table ?? "amanhecer_inbox");

    private const string SimpleInsert =
        """
        MERGE INTO {0} target
        USING (SELECT :MessageId AS message_id, :SubscriptionName AS subscription_name, :At AS at FROM dual) src
        ON (target.subscription_name = src.subscription_name AND target.message_id = src.message_id)
        WHEN NOT MATCHED THEN INSERT (message_id, subscription_name, at)
            VALUES (src.message_id, src.subscription_name, src.at)
        """;

    private const string FullInsert =
        """
        MERGE INTO {0} target
        USING (SELECT :MessageId AS message_id, :SubscriptionName AS subscription_name,
            :At AS at, :Payload AS payload FROM dual) src
        ON (target.subscription_name = src.subscription_name AND target.message_id = src.message_id)
        WHEN NOT MATCHED THEN INSERT (message_id, subscription_name, at, payload)
            VALUES (src.message_id, src.subscription_name, src.at, src.payload)
        """;

    private const string Exists =
        """
        SELECT COUNT(*) FROM dual WHERE EXISTS (SELECT 1 FROM {0}
            WHERE message_id = :MessageId AND subscription_name = :SubscriptionName)
        """;

    private const string Delete =
        """
        DELETE FROM {0} WHERE ROWID IN (SELECT ROWID FROM {0}
            WHERE at < :Before AND ROWNUM <= :BatchSize)
        """;
}
