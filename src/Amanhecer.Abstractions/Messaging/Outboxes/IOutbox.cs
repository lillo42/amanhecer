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
    /// the transport and then mark the entries published.
    /// </summary>
    /// <param name="now">The current application time used to find expired claims.</param>
    /// <param name="invisibleUntil">The instant until the loaded entries become invisible
    /// to other publishers, so concurrent publish loops do not load and post the same
    /// message twice. Past that instant an entry that was never confirmed published
    /// becomes eligible again.</param>
    /// <param name="batchSize">The maximum number of messages to load in this call.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The unpublished entries claimed by this call.</returns>
    ValueTask<IEnumerable<OutboxEntry>> GetMessagesToBePublishAsync(
        DateTimeOffset now,
        DateTimeOffset invisibleUntil,
        int batchSize,
        CancellationToken cancellationToken = default);
    
    /// <summary>
    /// Confirms the entry was published, so it is no longer loaded by
    /// <see cref="GetMessagesToBePublishAsync"/> and is left to the retention cleanup.
    /// </summary>
    /// <param name="id">The stable identifier of the claimed outbox entry.</param>
    /// <param name="claimToken">The token fencing the current claim.</param>
    /// <param name="publishedAt">The application timestamp to record for publication.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    ValueTask MarkAsPublishedAsync(
        Guid id,
        Guid claimToken,
        DateTimeOffset publishedAt,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Extends the visibility deadline of entries held by the current claim token.
    /// </summary>
    /// <param name="ids">The entries being actively published.</param>
    /// <param name="claimToken">The token returned with their claim.</param>
    /// <param name="invisibleUntil">The new visibility deadline.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The number of entries successfully renewed.</returns>
    ValueTask<int> RenewClaimsAsync(
        IReadOnlyCollection<Guid> ids,
        Guid claimToken,
        DateTimeOffset invisibleUntil,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Marks an entry as terminally failed after it exhausts its publish attempts.
    /// </summary>
    /// <param name="id">The stable identifier of the claimed outbox entry.</param>
    /// <param name="claimToken">The token fencing the current claim.</param>
    /// <param name="error">The terminal publish error.</param>
    /// <param name="failedAt">The application timestamp of the failure.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    ValueTask MarkAsFailedAsync(
        Guid id,
        Guid claimToken,
        string error,
        DateTimeOffset failedAt,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Gets a point-in-time summary of unpublished outbox work.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The current outbox statistics.</returns>
    ValueTask<OutboxStatistics> GetStatisticsAsync(CancellationToken cancellationToken = default);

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
    /// Deletes published outbox entries whose publication timestamp is older than
    /// <paramref name="before"/>, removing at most <paramref name="batchSize"/> entries per call.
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