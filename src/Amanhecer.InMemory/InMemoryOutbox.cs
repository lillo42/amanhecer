using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Abstractions.Messaging.Transactions;

namespace Amanhecer.InMemory;

/// <summary>
/// An in-memory <see cref="IOutbox"/> that records published messages in a concurrent
/// dictionary. Intended for testing and single-process scenarios. Entries are keyed by
/// publication and message id, so a message deposited twice within its retention window
/// is stored once.
/// </summary>
/// <param name="keyPrefix">An optional prefix for the outbox entry keys, typically the
/// name of the gateway the outbox is wired to, so the same publication name on different
/// gateways deduplicates independently. <c>null</c> or empty keys the entries by the
/// publication and message id alone; the default is <c>null</c>.</param>
/// <param name="entryLimit">The maximum number of entries kept in the outbox, as a safety
/// net for when no retention cleanup is configured. <c>-1</c> disables the limit; the
/// default is <c>-1</c>.</param>
/// <param name="timeProvider">The time provider used to stamp the outbox entries. Pass a
/// fake to make the retention behaviour deterministic in tests; the default is
/// <see cref="TimeProvider.System"/>.</param>
public class InMemoryOutbox(string? keyPrefix = null, int entryLimit = -1, TimeProvider? timeProvider = null) : IOutbox
{
    /// <summary>
    /// The fraction of the entry limit removed per compaction, so the compaction buys
    /// headroom instead of running on every insert once the limit is reached.
    /// </summary>
    private const int CompactionBatchFraction = 8;

    /// <summary>
    /// A recorded outbox entry: the message waiting to be published, the instant it was
    /// deposited at, and — once claimed by a publisher — the instant until it stays
    /// invisible to other publishers.
    /// </summary>
    /// <param name="Message">The message waiting to be published.</param>
    /// <param name="DepositedAt">The instant the entry was deposited at, used by the
    /// retention cleanup.</param>
    /// <param name="InvisibleUntil">The instant until the entry is claimed by a
    /// publisher; <c>null</c> while the entry has never been claimed.</param>
    private sealed record OutboxEntry(Message Message, DateTimeOffset DepositedAt, DateTimeOffset? InvisibleUntil = null);

    private readonly string? _keyPrefix = string.IsNullOrEmpty(keyPrefix) ? null : keyPrefix;
    private readonly TimeProvider _timeProvider = timeProvider ?? TimeProvider.System;
    private readonly ConcurrentDictionary<string, OutboxEntry> _messages = [];

    private readonly int _entryLimit = entryLimit >= -1
        ? entryLimit
        : throw new ArgumentOutOfRangeException(nameof(entryLimit),
            "The entry limit must be -1 (disabled) or a positive number.");

    /// <inheritdoc cref="IOutbox.TransactionManager"/>
    public ITransactionManager TransactionManager
    {
        get => field ??= new InMemoryTransactionManager(outbox: this);
        set;
    }

    /// <inheritdoc cref="IOutbox.Configuration"/>
    public OutboxConfiguration Configuration { get; set; } = new();

    /// <inheritdoc cref="IOutbox.GetMessagesToBePublishAsync"/>
    /// <remarks>
    /// Each loaded entry is claimed until <paramref name="invisibleUntil"/>, so
    /// concurrent publish loops skip it. The claims live in memory only: a message whose
    /// publish failed becomes eligible again once the claim lapses.
    /// </remarks>
    public ValueTask<IEnumerable<Message>> GetMessagesToBePublishAsync(DateTimeOffset invisibleUntil, int batchSize,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var now = _timeProvider.GetUtcNow();
        var messages = new List<Message>();

        foreach (var keyValuePair in _messages.ToArray())
        {
            if (messages.Count >= batchSize)
            {
                break;
            }

            var entry = keyValuePair.Value;
            if (entry.InvisibleUntil > now)
            {
                continue;
            }

            // Claim the entry for this publisher: a concurrent loop sees the claim and
            // skips the entry until it lapses, so the message is not posted twice.
            if (_messages.TryUpdate(keyValuePair.Key, entry with { InvisibleUntil = invisibleUntil }, entry))
            {
                messages.Add(entry.Message);
            }
        }

        return new ValueTask<IEnumerable<Message>>(messages);
    }

    /// <inheritdoc cref="IOutbox.DepositAsync"/>
    /// <remarks>
    /// The inserted entry is tracked by the given <see cref="InMemoryTransaction"/>, so a
    /// rolled-back publish releases the dedup claim and the message is deposited again on
    /// the next attempt. A message already recorded stays recorded — the first writer
    /// wins, as with the relational outboxes.
    /// </remarks>
    public ValueTask<OutboxStoreResponse> DepositAsync(Message message, ITransaction transaction,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var inMemoryTransaction = ValidateTransaction(transaction);

        var publication = message.GetRequiredMetadata<IPublication>(MetadataName.Publication);

        var id = _keyPrefix == null
            ? $"outbox:{publication.Name}:{message.Id}"
            : $"outbox:{_keyPrefix}:{publication.Name}:{message.Id}";

        if (_messages.TryAdd(id, new OutboxEntry(message, _timeProvider.GetUtcNow())))
        {
            inMemoryTransaction.TrackInsert(id);
            CompactToLimit();

            return new ValueTask<OutboxStoreResponse>(OutboxStoreResponse.Inserted);
        }

        return new ValueTask<OutboxStoreResponse>(OutboxStoreResponse.AlreadyInserted);
    }

    /// <inheritdoc cref="IOutbox.MarkAsPublishedAsync"/>
    /// <remarks>
    /// Removes the entries of the message, so it is not loaded again. The removal is
    /// applied to memory immediately and participates in no transaction.
    /// </remarks>
    public ValueTask MarkAsPublishedAsync(string messageId, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        foreach (var keyValuePair in _messages.ToArray())
        {
            if (string.Equals(keyValuePair.Value.Message.Id, messageId, StringComparison.Ordinal))
            {
                _messages.TryRemove(keyValuePair.Key, out _);
            }
        }

        return new ValueTask();
    }

    /// <inheritdoc cref="IOutbox.CleanupAsync"/>
    /// <remarks>
    /// The transaction is validated but otherwise ignored: the deletion is applied to
    /// memory immediately, so it participates in no commit or rollback. Removing an entry
    /// a later rollback would release is harmless — the removal is idempotent.
    /// </remarks>
    public ValueTask CleanupAsync(DateTimeOffset before, int batchSize, ITransaction transaction,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ValidateTransaction(transaction);

        foreach (var keyValuePair in _messages.ToArray())
        {
            if (batchSize <= 0)
            {
                break;
            }

            if (keyValuePair.Value.DepositedAt < before
                && keyValuePair.Key.StartsWith("outbox")
                && _messages.TryRemove(keyValuePair.Key, out _))
            {
                batchSize--;
            }
        }

        return new ValueTask();
    }

    /// <summary>
    /// Removes an outbox entry directly, bypassing the retention rules. Used by
    /// <see cref="InMemoryTransaction.RollbackAsync"/> to release the entries inserted
    /// under the rolled-back transaction.
    /// </summary>
    /// <param name="key">The key of the entry to remove.</param>
    /// <returns><c>true</c> when the entry was removed by this call.</returns>
    internal bool TryRemoveEntry(string key)
    {
        return _messages.TryRemove(key, out _);
    }

    /// <summary>
    /// Gets the number of entries currently held by the outbox.
    /// </summary>
    public int EntryCount => _messages.Count;

    // Removes the oldest entries, by their deposit time, once the entry limit is exceeded.
    // Removal failures are ignored: another flow — a rollback, a mark-as-published or a
    // concurrent compaction — may have removed an entry first.
    private void CompactToLimit()
    {
        if (_entryLimit <= 0)
        {
            return;
        }

        var excess = _messages.Count - _entryLimit;
        if (excess <= 0)
        {
            return;
        }

        var removalCount = Math.Max(excess, _entryLimit / CompactionBatchFraction);
        var keys = _messages
            .OrderBy(keyValuePair => keyValuePair.Value.DepositedAt)
            .Take(removalCount)
            .Select(keyValuePair => keyValuePair.Key);

        foreach (var key in keys)
        {
            _messages.TryRemove(key, out _);
        }
    }

    private static InMemoryTransaction ValidateTransaction(ITransaction transaction)
    {
        if (transaction is not InMemoryTransaction inMemoryTransaction)
        {
            throw new ArgumentException(
                $"The transaction must be an '{nameof(InMemoryTransaction)}', but got " +
                $"'{transaction.GetType().Name}'. Ensure the inbox is used with a transaction " +
                "begun by its transaction manager.",
                nameof(transaction));
        }

        return inMemoryTransaction;
    }
}