using System;
using System.Data.Common;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Abstractions.Messaging.Transactions;
using Amanhecer.Messaging.Transactions;

namespace Amanhecer.Messaging.Inboxes;

/// <summary>
/// Base class for an inbox stored in a relational database (RDS). Inserts the consumed
/// message id through a database command and treats unique-constraint violations as the
/// <see cref="InboxStoreResponse.AlreadyProcess"/> signal, providing at-most-once
/// processing on top of any ADO.NET provider.
/// </summary>
public abstract class AmanhecerRdsInbox(AmanhecerRdsInboxConfiguration configuration) : IInbox
{
    /// <inheritdoc cref="IInbox.TransactionManager"/>
    public abstract ITransactionManager TransactionManager { get; set; }

    /// <inheritdoc cref="IInbox.Configuration"/>
    public AmanhecerRdsInboxConfiguration Configuration { get; } = configuration;

    InboxConfiguration IInbox.Configuration => Configuration;


    /// <inheritdoc cref="IInbox.StoreAsync"/>
    public async ValueTask<InboxStoreResponse> StoreAsync(
        Message message,
        ITransaction transaction,
        CancellationToken cancellationToken = default)
    {
        if (transaction is not IRdsTransaction rdsTransaction)
        {
            throw new ArgumentException(
                $"The transaction must be an '{nameof(IRdsTransaction)}', but got " +
                $"'{transaction.GetType().Name}'. Ensure the inbox is used with a transaction " +
                "begun by its transaction manager.",
                nameof(transaction));
        }

        try
        {
#if NETFRAMEWORK || NETSTANDARD
            using var command = CreateInsertCommand(rdsTransaction.Connection, message);
#else
            await using var command = CreateInsertCommand(rdsTransaction.Connection, message);
#endif
            command.CommandTimeout = Configuration.CommandTimeout;
            command.Transaction = rdsTransaction.Transaction;

            var affected = await command.ExecuteNonQueryAsync(cancellationToken);

            return affected == 0 ? InboxStoreResponse.AlreadyProcess : InboxStoreResponse.Inserted;
        }
        catch (Exception e) when (IsDuplicated(e))
        {
            return InboxStoreResponse.AlreadyProcess;
        }
    }

    /// <inheritdoc cref="IInbox.ExistsAsync"/>
    public async ValueTask<bool> ExistsAsync(
        Message message,
        ITransaction transaction,
        CancellationToken cancellationToken = default)
    {
        if (transaction is not IRdsTransaction rdsTransaction)
        {
            throw new ArgumentException(
                $"The transaction must be an '{nameof(IRdsTransaction)}', but got " +
                $"'{transaction.GetType().Name}'. Ensure the inbox is used with a transaction " +
                "begun by its transaction manager.",
                nameof(transaction));
        }

#if NETFRAMEWORK || NETSTANDARD
        using var command = CreateExistsCommand(rdsTransaction.Connection, message);
#else
        await using var command = CreateExistsCommand(rdsTransaction.Connection, message);
#endif
        command.CommandTimeout = Configuration.CommandTimeout;
        command.Transaction = rdsTransaction.Transaction;

        var result = await command.ExecuteScalarAsync(cancellationToken);

        return result switch
        {
            null or DBNull => false,
            bool exists => exists,
            _ => Convert.ToBoolean(result, CultureInfo.InvariantCulture)
        };
    }

    /// <inheritdoc cref="IInbox.CleanupAsync"/>
    public async ValueTask CleanupAsync(
        DateTimeOffset before,
        int batchSize,
        ITransaction transaction,
        CancellationToken cancellationToken = default)
    {
        if (transaction is not IRdsTransaction rdsTransaction)
        {
            throw new ArgumentException(
                $"The transaction must be an '{nameof(IRdsTransaction)}', but got " +
                $"'{transaction.GetType().Name}'. Ensure the inbox is used with a transaction " +
                "begun by its transaction manager.",
                nameof(transaction));
        }

#if NETFRAMEWORK || NETSTANDARD
        using var command = CreateDeleteCommand(rdsTransaction.Connection, before, batchSize);
#else
        await using var command = CreateDeleteCommand(rdsTransaction.Connection, before, batchSize);
#endif
        command.CommandTimeout = Configuration.CommandTimeout;
        command.Transaction = rdsTransaction.Transaction;

        var affected = await command.ExecuteNonQueryAsync(cancellationToken);
        if (affected == 0)
        {
            // TODO: add debug log
        }
    }

    /// <summary>
    /// Creates the command that inserts the message id into the inbox table, bound to the
    /// given connection.
    /// </summary>
    /// <param name="connection">The connection the command is executed on.</param>
    /// <param name="message">The consumed message being recorded.</param>
    /// <returns>The command that inserts the inbox entry.</returns>
    protected abstract DbCommand CreateInsertCommand(DbConnection connection, Message message);

    /// <summary>
    /// Creates the command that checks whether the message id is already recorded in the
    /// inbox table, bound to the given connection. The command must return a Boolean
    /// scalar.
    /// </summary>
    /// <param name="connection">The connection the command is executed on.</param>
    /// <param name="message">The message being looked up.</param>
    /// <returns>The command that checks for the inbox entry.</returns>
    protected abstract DbCommand CreateExistsCommand(DbConnection connection, Message message);

    /// <summary>
    /// Creates the command that deletes processed inbox entries older than
    /// <paramref name="before"/>, limited to <paramref name="batchSize"/> entries, bound
    /// to the given connection.
    /// </summary>
    /// <param name="connection">The connection the command is executed on.</param>
    /// <param name="before">The instant before which entries become eligible for deletion.</param>
    /// <param name="batchSize">The maximum number of entries to remove in this command.</param>
    /// <returns>The command that deletes the inbox entries.</returns>
    protected abstract DbCommand CreateDeleteCommand(DbConnection connection, DateTimeOffset before, int batchSize);

    /// <summary>
    /// Determines whether the exception thrown by the insert represents a duplicate inbox
    /// entry (for example a unique-constraint violation on the message id).
    /// </summary>
    /// <param name="ex">The exception thrown while inserting the inbox entry.</param>
    /// <returns><c>true</c> when the exception means the message was already processed.</returns>
    protected abstract bool IsDuplicated(Exception ex);
}