using System;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Abstractions.Messaging.Transactions;
using Amanhecer.Messaging.Transactions;

namespace Amanhecer.Messaging.Inboxes;

/// <summary>
/// A no-op inbox that records nothing and always reports a message as inserted, so the
/// pipeline runs the handler once per delivery without deduplication.
/// </summary>
public class AmanhecerNoInbox : IInbox
{
    /// <summary>
    /// Gets the transaction manager that begins no-op transactions.
    /// </summary>
    public ITransactionManager TransactionManager { get; set; } = new AmanhecerNoTransactionManager();

    /// <summary>
    /// Gets the inbox configuration, left at its defaults since nothing is recorded.
    /// </summary>
    public InboxConfiguration Configuration { get; } = new();

    /// <summary>
    /// Always reports the message as inserted, since nothing is recorded.
    /// </summary>
    /// <param name="message">The consumed message being recorded.</param>
    /// <param name="transaction">The transaction the entry would be stored under.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns><see cref="InboxStoreResponse.Inserted"/> on every call.</returns>
    public ValueTask<InboxStoreResponse> StoreAsync(
        Message message,
        ITransaction transaction,
        CancellationToken cancellationToken = default)
    {
        return new ValueTask<InboxStoreResponse>(InboxStoreResponse.Inserted);
    }

    /// <summary>
    /// Always reports the message as not recorded, since nothing is ever recorded.
    /// </summary>
    /// <param name="message">The message to look up.</param>
    /// <param name="transaction">The transaction the lookup would run under.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns><c>false</c> on every call.</returns>
    public ValueTask<bool> ExistsAsync(
        Message message,
        ITransaction transaction,
        CancellationToken cancellationToken = default)
    {
        return new ValueTask<bool>(false);
    }

    /// <summary>
    /// Does nothing, since no entries are ever recorded.
    /// </summary>
    /// <param name="before">The instant before which entries would be deleted.</param>
    /// <param name="batchSize">The maximum number of entries that would be removed.</param>
    /// <param name="transaction">The transaction the deletion would run under.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    public ValueTask CleanupAsync(
        DateTimeOffset before,
        int batchSize,
        ITransaction transaction,
        CancellationToken cancellationToken = default)
    {
        return new ValueTask();
    }
}