using System;
using System.Data;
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
using Amanhecer.SqlServer.Transaction;
using Microsoft.Data.SqlClient;
using AmanhecerSerializerContext = Amanhecer.Messaging.Serializer.AmanhecerSerializerContext;

namespace Amanhecer.SqlServer.Inbox;

/// <summary>An inbox backed by a SQL Server table.</summary>
public class AmanhecerSqlServerInbox(AmanhecerSqlServerInboxConfiguration configuration)
    : AmanhecerRdsInbox(configuration), IProvisionableStore
{
    /// <inheritdoc/>
    public override ITransactionManager TransactionManager { get; set; } =
        new AmanhecerSqlServerTransactionManager(configuration.ConnectionString,
            configuration.CreateTransaction, configuration.IsolationLevel, configuration.UseTransactionScope);

    /// <inheritdoc/>
    public async ValueTask ProvisionAsync(CancellationToken cancellationToken = default)
    {
        var provisioner = new AmanhecerSqlServerInboxProvisioner(Configuration);
        switch (Configuration.ProvisionerStrategy)
        {
            case StoreProvisionerStrategy.AssumeExists: return;
            case StoreProvisionerStrategy.ValidateIfExists:
                if (!await provisioner.ExistsAsync(cancellationToken))
                {
                    throw new InvalidOperationException($"The SQL Server inbox table '{GetTable()}' does not exist.");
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
        var command = CreateSqlCommand(connection);
        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);
        command.Parameters.Add(Text("@MessageId", message.Id));
        command.Parameters.Add(Text("@SubscriptionName", subscription.Name));
        command.Parameters.Add(new SqlParameter("@At", SqlDbType.DateTimeOffset) { Value = DateTimeOffset.UtcNow });
        if (Configuration.Mode == InboxMode.Full)
        {
            command.Parameters.Add(new SqlParameter("@Payload", SqlDbType.NVarChar, -1)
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
        var command = CreateSqlCommand(connection);
        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);
        command.Parameters.Add(Text("@MessageId", message.Id));
        command.Parameters.Add(Text("@SubscriptionName", subscription.Name));
        command.CommandText = string.Format(Exists, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateDeleteCommand(DbConnection connection, DateTimeOffset before, int batchSize)
    {
        var command = CreateSqlCommand(connection);
        command.Parameters.Add(new SqlParameter("@Before", SqlDbType.DateTimeOffset) { Value = before });
        command.Parameters.Add(new SqlParameter("@BatchSize", SqlDbType.Int) { Value = batchSize });
        command.CommandText = string.Format(Delete, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override bool IsDuplicated(Exception ex) =>
        ex is SqlException { Number: 2601 or 2627 } sqlException &&
        sqlException.Message.Contains(SqlServerStoreNames.Create(
            Configuration.Table ?? "amanhecer_inbox", "pkey"), StringComparison.OrdinalIgnoreCase);

    private static SqlParameter Text(string name, string value) =>
        new(name, SqlDbType.NVarChar, 200) { Value = value };

    private static SqlCommand CreateSqlCommand(DbConnection connection)
    {
        if (connection is not SqlConnection sqlConnection)
        {
            throw new InvalidOperationException("The inbox transaction must use a SQL Server connection.");
        }
        return sqlConnection.CreateCommand();
    }

    private string GetTable() => SqlServerStoreNames.Table(Configuration.Schema, Configuration.Table ?? "amanhecer_inbox");

    private const string SimpleInsert =
        """
        INSERT INTO {0} (message_id, subscription_name, at)
        SELECT @MessageId, @SubscriptionName, @At
        WHERE NOT EXISTS (SELECT 1 FROM {0} WITH (UPDLOCK, HOLDLOCK)
            WHERE subscription_name = @SubscriptionName AND message_id = @MessageId);
        """;

    private const string FullInsert =
        """
        INSERT INTO {0} (message_id, subscription_name, at, payload)
        SELECT @MessageId, @SubscriptionName, @At, @Payload
        WHERE NOT EXISTS (SELECT 1 FROM {0} WITH (UPDLOCK, HOLDLOCK)
            WHERE subscription_name = @SubscriptionName AND message_id = @MessageId);
        """;

    private const string Exists =
        """
        SELECT CASE WHEN EXISTS (SELECT 1 FROM {0}
            WHERE message_id = @MessageId AND subscription_name = @SubscriptionName)
            THEN CAST(1 AS bit) ELSE CAST(0 AS bit) END;
        """;

    private const string Delete = "DELETE TOP (@BatchSize) FROM {0} WHERE at < @Before;";
}
