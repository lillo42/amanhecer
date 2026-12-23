using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Abstractions.Messaging.Transactions;
using Amanhecer.Messaging.Transactions;

namespace Amanhecer.Messaging.Outboxes;

/// <summary>
/// An <see cref="IOutbox"/> that records nothing, used when outgoing effects need no
/// at-least-once guarantee.
/// </summary>
public class AmanhecerNoOutbox : IOutbox
{
    /// <inheritdoc cref="IOutbox.TransactionManager"/>
    public ITransactionManager TransactionManager { get; set; } = new AmanhecerNoTransactionManager();

    /// <inheritdoc cref="IOutbox.Configuration"/>
    public OutboxConfiguration Configuration { get; set; } = new();

    /// <inheritdoc cref="IOutbox.GetMessagesToBePublishAsync"/>
    /// <remarks>
    /// Returns nothing, as no entry is ever stored.
    /// </remarks>
    public ValueTask<IEnumerable<OutboxEntry>> GetMessagesToBePublishAsync(
        DateTimeOffset now, DateTimeOffset invisibleUntil, int batchSize,
        CancellationToken cancellationToken = default)
    {
        return new ValueTask<IEnumerable<OutboxEntry>>([]);
    }

    /// <inheritdoc cref="IOutbox.DepositAsync"/>
    /// <remarks>
    /// Records nothing: the response is undefined as no entry is ever stored.
    /// </remarks>
    public ValueTask<OutboxStoreResponse> DepositAsync(Message message, ITransaction transaction, CancellationToken cancellationToken = default)
    {
        return new ValueTask<OutboxStoreResponse>();
    }

    /// <inheritdoc cref="IOutbox.MarkAsPublishedAsync"/>
    /// <remarks>
    /// Does nothing, as no entry is ever stored.
    /// </remarks>
    public ValueTask MarkAsPublishedAsync(
        Guid id, Guid claimToken, DateTimeOffset publishedAt, CancellationToken cancellationToken = default)
    {
        return new ValueTask();
    }

    /// <inheritdoc cref="IOutbox.RenewClaimsAsync"/>
    public ValueTask<int> RenewClaimsAsync(
        IReadOnlyCollection<Guid> ids, Guid claimToken, DateTimeOffset invisibleUntil,
        CancellationToken cancellationToken = default)
    {
        return new ValueTask<int>(0);
    }

    /// <inheritdoc cref="IOutbox.MarkAsFailedAsync"/>
    public ValueTask MarkAsFailedAsync(
        Guid id, Guid claimToken, string error, DateTimeOffset failedAt, CancellationToken cancellationToken = default)
    {
        return new ValueTask();
    }

    /// <inheritdoc cref="IOutbox.GetStatisticsAsync"/>
    public ValueTask<OutboxStatistics> GetStatisticsAsync(CancellationToken cancellationToken = default)
    {
        return new ValueTask<OutboxStatistics>(new OutboxStatistics(0, 0, null));
    }

    /// <inheritdoc cref="IOutbox.CleanupAsync"/>
    /// <remarks>
    /// Deletes nothing, as no entry is ever stored.
    /// </remarks>
    public ValueTask CleanupAsync(DateTimeOffset before, int batchSize, ITransaction transaction,
        CancellationToken cancellationToken = default)
    {
        return new ValueTask();
    }
}
