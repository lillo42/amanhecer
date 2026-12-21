using System;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging.Transactions;

namespace Amanhecer.Abstractions.Messaging.Outboxes;

/// <summary>
/// Marker abstraction for an outbox: a store used to record messages that were published
/// within a transaction, so outgoing effects only become visible when that transaction
/// commits.
/// </summary>
public interface IOutbox
{
    /// <summary>
    /// Gets or sets the transaction manager used to begin a transaction when none is
    /// ambient, so the outbox entry and the outgoing effects share the same commit.
    /// </summary>
    ITransactionManager TransactionManager { get; set; }
    
    /// <summary>
    /// Gets or sets the configuration of the outbox, such as the cleanup behaviour for
    /// processed outbox entries.
    /// </summary>
    OutboxConfiguration Configuration { get; set; }

    /// <summary>
    /// Records the message in the outbox within the given transaction.
    /// </summary>
    /// <param name="message">The outgoing message being recorded.</param>
    /// <param name="transaction">The transaction the entry is stored under.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns><see cref="OutboxStoreResponse.Inserted"/> when the message was not seen
    /// before; otherwise <see cref="OutboxStoreResponse.AlreadyInserted"/>.</returns>
    ValueTask<OutboxStoreResponse> DepositAsync(Message message, ITransaction transaction, CancellationToken cancellationToken = default);
    
    /// <summary>
    /// Deletes outbox entries older than <paramref name="before"/>, removing at most
    /// <paramref name="batchSize"/> entries per call.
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