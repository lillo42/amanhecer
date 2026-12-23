using System;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging.Transactions;

namespace Amanhecer.Abstractions.Messaging.Inboxes;

/// <summary>
/// An inbox: a store used to record the identifiers of consumed messages, providing
/// idempotent (at-most-once) processing by detecting messages that were already handled.
/// </summary>
public interface IInbox
{
    /// <summary>
    /// Gets the transaction manager used to begin a transaction when none is ambient,
    /// so the inbox entry and the message handling share the same commit.
    /// </summary>
    ITransactionManager TransactionManager { get; set; }

    /// <summary>
    /// Gets the configuration of the inbox, such as the transaction commit behaviour and
    /// the deduplication mode.
    /// </summary>
    InboxConfiguration Configuration { get; }

    /// <summary>
    /// Records the message in the inbox within the given transaction.
    /// </summary>
    /// <param name="message">The consumed message being recorded.</param>
    /// <param name="transaction">The transaction the entry is stored under.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns><see cref="InboxStoreResponse.Inserted"/> when the message was not seen
    /// before; otherwise <see cref="InboxStoreResponse.AlreadyProcess"/>.</returns>
    /// <exception cref="ArgumentException">Thrown when the transaction is not one begun
    /// by the inbox's own <see cref="IInbox.TransactionManager"/>.</exception>
    ValueTask<InboxStoreResponse> StoreAsync(
        Message message, 
        ITransaction transaction,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Checks whether the message has already been recorded for the subscription it
    /// carries.
    /// </summary>
    /// <param name="message">The message to look up.</param>
    /// <param name="transaction">The transaction the lookup runs under.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns><c>true</c> when the message is recorded in the inbox; otherwise <c>false</c>.</returns>
    ValueTask<bool> ExistsAsync(
        Message message,
        ITransaction transaction,
        CancellationToken cancellationToken = default);
    
    /// <summary>
    /// Deletes processed inbox entries older than <paramref name="before"/>, removing at
    /// most <paramref name="batchSize"/> entries per call.
    /// </summary>
    /// <param name="before">The instant before which entries become eligible for deletion.</param>
    /// <param name="batchSize">The maximum number of entries to remove in this call.</param>
    /// <param name="transaction">The transaction the deletion runs under.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    ValueTask CleanupAsync(
        DateTimeOffset before, 
        int batchSize, 
        ITransaction transaction,
        CancellationToken cancellationToken = default);
}