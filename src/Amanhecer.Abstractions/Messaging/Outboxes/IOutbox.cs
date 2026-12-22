using System;
using System.Collections.Generic;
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
    /// Gets or sets the configuration of the outbox, such as the publish polling behaviour
    /// and the cleanup of published outbox entries.
    /// </summary>
    OutboxConfiguration Configuration { get; set; }

    /// <summary>
    /// Loads the recorded messages that are still waiting to be published, at most
    /// <paramref name="batchSize"/> per call, so a publisher can drain the outbox to
    /// the transport and only then remove the entries.
    /// </summary>
    /// <param name="invisibleUntil">The instant until the loaded entries become invisible
    /// to other publishers, so concurrent publish loops do not load and post the same
    /// message twice. Past that instant an entry that was never confirmed published
    /// becomes eligible again.</param>
    /// <param name="batchSize">The maximum number of messages to load in this call.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The messages recorded in the outbox that have not been published yet.</returns>
    ValueTask<IEnumerable<Message>> GetMessagesToBePublishAsync(DateTimeOffset invisibleUntil, int batchSize, CancellationToken cancellationToken = default);
    
    /// <summary>
    /// Confirms the message was published, so its entry is no longer loaded by
    /// <see cref="GetMessagesToBePublishAsync"/> and is left to the retention cleanup.
    /// </summary>
    /// <param name="messageId">The id of the message that was published.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    ValueTask MarkAsPublishedAsync(string messageId, CancellationToken cancellationToken = default);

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