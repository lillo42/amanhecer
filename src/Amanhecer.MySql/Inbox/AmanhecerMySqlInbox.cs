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
using Amanhecer.MySql.Transaction;
using MySqlConnector;
using AmanhecerSerializerContext = Amanhecer.Messaging.Serializer.AmanhecerSerializerContext;

namespace Amanhecer.MySql.Inbox;

/// <summary>An inbox backed by a MySQL table.</summary>
public class AmanhecerMySqlInbox(AmanhecerMySqlInboxConfiguration configuration)
    : AmanhecerRdsInbox(configuration), IProvisionableStore
{
    /// <inheritdoc/>
    public override ITransactionManager TransactionManager { get; set; } =
        new AmanhecerMySqlTransactionManager(configuration.ConnectionString,
            configuration.CreateTransaction, configuration.IsolationLevel, configuration.UseTransactionScope);

    /// <inheritdoc/>
    public async ValueTask ProvisionAsync(CancellationToken cancellationToken = default)
    {
        var provisioner = new AmanhecerMySqlInboxProvisioner(Configuration);
        switch (Configuration.ProvisionerStrategy)
        {
            case StoreProvisionerStrategy.AssumeExists: return;
            case StoreProvisionerStrategy.ValidateIfExists:
                if (!await provisioner.ExistsAsync(cancellationToken))
                {
                    throw new InvalidOperationException("The configured MySQL inbox table does not exist.");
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
        var command = CreateMySqlCommand(connection);
        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);
        command.Parameters.Add(Text("@MessageId", message.Id));
        command.Parameters.Add(Text("@SubscriptionName", subscription.Name));
        command.Parameters.Add(new MySqlParameter("@At", MySqlDbType.DateTime) { Value = DateTimeOffset.UtcNow.UtcDateTime });
        if (Configuration.Mode == InboxMode.Full)
        {
            command.Parameters.Add(new MySqlParameter("@Payload", MySqlDbType.JSON)
            {
                Value = JsonSerializer.Serialize(new StoreMessage(message), AmanhecerSerializerContext.Default.StoreMessage)
            });
            command.CommandText = string.Format(FullInsert, GetTable(connection));
        }
        else
        {
            command.CommandText = string.Format(SimpleInsert, GetTable(connection));
        }
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateExistsCommand(DbConnection connection, Message message)
    {
        var command = CreateMySqlCommand(connection);
        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);
        command.Parameters.Add(Text("@MessageId", message.Id));
        command.Parameters.Add(Text("@SubscriptionName", subscription.Name));
        command.CommandText = string.Format(Exists, GetTable(connection));
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateDeleteCommand(DbConnection connection, DateTimeOffset before, int batchSize)
    {
        var command = CreateMySqlCommand(connection);
        command.Parameters.Add(new MySqlParameter("@Before", MySqlDbType.DateTime) { Value = before.UtcDateTime });
        command.Parameters.Add(new MySqlParameter("@BatchSize", MySqlDbType.Int32) { Value = batchSize });
        command.CommandText = string.Format(Delete, GetTable(connection));
        return command;
    }

    /// <inheritdoc/>
    protected override bool IsDuplicated(Exception ex) =>
        ex is MySqlException { Number: 1062 } mysqlException &&
        (mysqlException.Message.Contains(".PRIMARY", StringComparison.OrdinalIgnoreCase) ||
         mysqlException.Message.Contains("'PRIMARY'", StringComparison.OrdinalIgnoreCase));

    private static MySqlParameter Text(string name, string value) =>
        new(name, MySqlDbType.VarChar, 200) { Value = value };

    private static MySqlCommand CreateMySqlCommand(DbConnection connection)
    {
        if (connection is not MySqlConnection mysqlConnection)
        {
            throw new InvalidOperationException("The inbox transaction must use a MySQL connection.");
        }
        return mysqlConnection.CreateCommand();
    }

    private string GetTable(DbConnection connection) => MySqlStoreNames.Table(
        Configuration.Schema ?? ((MySqlConnection)connection).Database, Configuration.Table ?? "amanhecer_inbox");

    private const string SimpleInsert =
        "INSERT INTO {0} (message_id, subscription_name, at) VALUES (@MessageId, @SubscriptionName, @At);";

    private const string FullInsert =
        "INSERT INTO {0} (message_id, subscription_name, at, payload) VALUES (@MessageId, @SubscriptionName, @At, @Payload);";

    private const string Exists =
        """
        SELECT EXISTS (SELECT 1 FROM {0}
            WHERE message_id = @MessageId AND subscription_name = @SubscriptionName);
        """;

    private const string Delete =
        "DELETE FROM {0} WHERE at < @Before ORDER BY at LIMIT @BatchSize;";
}
