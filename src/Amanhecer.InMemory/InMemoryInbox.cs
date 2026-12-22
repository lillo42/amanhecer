using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Abstractions.Messaging.Transactions;

namespace Amanhecer.InMemory;

/// <summary>
/// An in-memory <see cref="IInbox"/> that records consumed message ids in a concurrent
/// dictionary. Intended for testing and single-process scenarios. The inbox entries are
/// grouped with the message handling through the <see cref="InMemoryTransaction"/> begun
/// by its <see cref="TransactionManager"/>, so a rolled-back handling releases the dedup
/// claim and the message can be redelivered.
/// </summary>
/// <remarks>
/// Memory is bounded two ways: the retention cleanup driven by the inbox cleanup hosted
/// service, and — as a safety net for when no cleanup is configured — the optional
/// <paramref name="entryLimit"/>, which compacts the oldest entries once the limit is
/// exceeded. Compaction erases deduplication records just like the retention cleanup
/// does, so a message whose entry is compacted away is processed again on redelivery.
/// </remarks>
/// <param name="keyPrefix">An optional prefix for the inbox entry keys, typically the
/// name of the gateway the inbox is wired to, so the same subscription name on different
/// gateways deduplicates independently. <c>null</c> or empty keys the entries by the
/// subscription and message id alone; the default is <c>null</c>.</param>
/// <param name="entryLimit">The maximum number of entries kept in the inbox. When the
/// limit is exceeded, the oldest entries are removed in batches. <c>-1</c> disables the
/// limit; the default is <c>-1</c>.</param>
/// <param name="timeProvider">The time provider used to stamp the inbox entries. Pass a
/// fake to make the retention behaviour deterministic in tests; the default is
/// <see cref="TimeProvider.System"/>.</param>
public class InMemoryInbox(string? keyPrefix = null, int entryLimit = -1, TimeProvider? timeProvider = null) : IInbox
{
    /// <summary>
    /// The fraction of the entry limit removed per compaction, so the compaction buys
    /// headroom instead of running on every insert once the limit is reached.
    /// </summary>
    private const int CompactionBatchFraction = 8;

    private readonly string? _keyPrefix = string.IsNullOrEmpty(keyPrefix) ? null : keyPrefix;
    private readonly TimeProvider _timeProvider = timeProvider ?? TimeProvider.System;
    private readonly ConcurrentDictionary<string, DateTimeOffset> _messages = [];

    private readonly int _entryLimit = entryLimit >= -1
        ? entryLimit
        : throw new ArgumentOutOfRangeException(nameof(entryLimit),
            "The entry limit must be -1 (disabled) or a positive number.");


    /// <inheritdoc cref="IInbox.TransactionManager"/>
    public ITransactionManager TransactionManager
    {
        get => field ??= new InMemoryTransactionManager(this);
        set;
    }

    /// <inheritdoc cref="IInbox.Configuration"/>
    public InboxConfiguration Configuration { get; } = new();

    /// <inheritdoc cref="IInbox.StoreAsync"/>
    /// <remarks>
    /// The inserted entry is tracked by the given <see cref="InMemoryTransaction"/>: it
    /// becomes permanent on commit and is removed on rollback. A message recorded before
    /// stays recorded — the first writer wins, as with the relational inboxes.
    /// </remarks>
    public ValueTask<InboxStoreResponse> StoreAsync(Message message, ITransaction transaction,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var inMemoryTransaction = ValidateTransaction(transaction);

        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);

        if (_messages.TryAdd(CreateEntryKey(subscription, message.Id), _timeProvider.GetUtcNow()))
        {
            inMemoryTransaction.TrackInsert(CreateEntryKey(subscription, message.Id));
            CompactToLimit();

            return new ValueTask<InboxStoreResponse>(InboxStoreResponse.Inserted);
        }

        return new ValueTask<InboxStoreResponse>(InboxStoreResponse.AlreadyProcess);
    }

    /// <inheritdoc cref="IInbox.ExistsAsync"/>
    public ValueTask<bool> ExistsAsync(Message message, ITransaction transaction,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ValidateTransaction(transaction);

        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);

        return new ValueTask<bool>(_messages.ContainsKey(CreateEntryKey(subscription, message.Id)));
    }

    /// <inheritdoc cref="IInbox.CleanupAsync"/>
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

            if (keyValuePair.Value < before 
                && keyValuePair.Key.StartsWith("inbox")
                && _messages.TryRemove(keyValuePair.Key, out _))
            {
                batchSize--;
            }
        }

        return new ValueTask();
    }

    /// <summary>
    /// Removes an inbox entry directly, bypassing the retention rules. Used by
    /// <see cref="InMemoryTransaction.RollbackAsync"/> to release the dedup claims of the
    /// entries inserted under the rolled-back transaction.
    /// </summary>
    /// <param name="key">The key of the entry to remove.</param>
    /// <returns><c>true</c> when the entry was removed by this call.</returns>
    internal bool TryRemoveEntry(string key)
    {
        return _messages.TryRemove(key, out _);
    }

    /// <summary>
    /// Gets the number of entries currently held by the inbox.
    /// </summary>
    public int EntryCount => _messages.Count;

    // Builds the key an inbox entry is stored, looked up and cleaned up by: the inbox
    // prefix, the optional gateway key prefix, the subscription name and the message id.
    // Every entry of this dictionary is an inbox entry, so the cleanup's filter on the
    // prefix matches them all.
    private string CreateEntryKey(ISubscription subscription, string messageId)
    {
        return _keyPrefix == null
            ? $"inbox:{subscription.Name}:{messageId}"
            : $"inbox:{_keyPrefix}:{subscription.Name}:{messageId}";
    }

    // Removes the oldest entries, by their insertion time, once the entry limit is
    // exceeded. Removal failures are ignored: another flow — a rollback or a concurrent
    // compaction — may have removed an entry first.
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
            .OrderBy(keyValuePair => keyValuePair.Value)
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