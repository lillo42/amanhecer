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
using Amanhecer.Sqlite.Transaction;
using Microsoft.Data.Sqlite;
using AmanhecerSerializerContext = Amanhecer.Messaging.Serializer.AmanhecerSerializerContext;

namespace Amanhecer.Sqlite.Inbox;

/// <summary>An inbox backed by a SQLite table.</summary>
public class AmanhecerSqliteInbox(AmanhecerSqliteInboxConfiguration configuration)
    : AmanhecerRdsInbox(configuration), IProvisionableStore
{
    /// <inheritdoc/>
    public override ITransactionManager TransactionManager { get; set; } =
        new AmanhecerSqliteTransactionManager(
            configuration.ConnectionString,
            configuration.CreateTransaction,
            configuration.IsolationLevel,
            configuration.UseTransactionScope);

    /// <inheritdoc/>
    public async ValueTask ProvisionAsync(CancellationToken cancellationToken = default)
    {
        var provisioner = new AmanhecerSqliteInboxProvisioner(Configuration);
        switch (Configuration.ProvisionerStrategy)
        {
            case StoreProvisionerStrategy.AssumeExists:
                return;
            case StoreProvisionerStrategy.ValidateIfExists:
                if (!await provisioner.ExistsAsync(cancellationToken))
                {
                    throw new InvalidOperationException(
                        $"The SQLite inbox table '{GetTable()}' does not exist.");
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
    protected override DbCommand CreateInsertCommand(DbConnection connection, Message message)
    {
        var command = CreateSqliteCommand(connection);
        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);
        command.Parameters.Add(new SqliteParameter("$MessageId", message.Id));
        command.Parameters.Add(new SqliteParameter("$SubscriptionName", subscription.Name));
        command.Parameters.Add(new SqliteParameter("$At", SqliteStoreNames.Timestamp(DateTimeOffset.UtcNow)));
        if (Configuration.Mode == InboxMode.Full)
        {
            command.Parameters.Add(new SqliteParameter("$Payload", JsonSerializer.Serialize(
                new StoreMessage(message), AmanhecerSerializerContext.Default.StoreMessage)));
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
        var command = CreateSqliteCommand(connection);
        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);
        command.Parameters.Add(new SqliteParameter("$MessageId", message.Id));
        command.Parameters.Add(new SqliteParameter("$SubscriptionName", subscription.Name));
        command.CommandText = string.Format(Exists, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override DbCommand CreateDeleteCommand(
        DbConnection connection, DateTimeOffset before, int batchSize)
    {
        var command = CreateSqliteCommand(connection);
        command.Parameters.Add(new SqliteParameter("$Before", SqliteStoreNames.Timestamp(before)));
        command.Parameters.Add(new SqliteParameter("$BatchSize", batchSize));
        command.CommandText = string.Format(Delete, GetTable());
        return command;
    }

    /// <inheritdoc/>
    protected override bool IsDuplicated(Exception ex) => false;

    private static SqliteCommand CreateSqliteCommand(DbConnection connection)
    {
        if (connection is not SqliteConnection sqliteConnection)
        {
            throw new InvalidOperationException("The inbox transaction must use a SQLite connection.");
        }
        return sqliteConnection.CreateCommand();
    }

    private string GetTable() => SqliteStoreNames.Table(
        Configuration.Schema, Configuration.Table ?? "amanhecer_inbox");

    private const string SimpleInsert =
        """
        INSERT INTO {0} (message_id, subscription_name, at)
        VALUES ($MessageId, $SubscriptionName, $At)
        ON CONFLICT (subscription_name, message_id) DO NOTHING;
        """;

    private const string FullInsert =
        """
        INSERT INTO {0} (message_id, subscription_name, at, payload)
        VALUES ($MessageId, $SubscriptionName, $At, $Payload)
        ON CONFLICT (subscription_name, message_id) DO NOTHING;
        """;

    private const string Exists =
        """
        SELECT EXISTS (
            SELECT 1 FROM {0}
            WHERE message_id = $MessageId AND subscription_name = $SubscriptionName);
        """;

    private const string Delete =
        """
        DELETE FROM {0} WHERE rowid IN (
            SELECT rowid FROM {0} WHERE at < $Before ORDER BY at LIMIT $BatchSize);
        """;
}
