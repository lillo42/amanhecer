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
/// An in-memory <see cref="IOutbox"/> that records outgoing messages. Intended for testing
/// and single-process scenarios. Each entry has a stable identifier, and deduplication
/// applies until the publication and message id's previous entry is cleaned up.
/// </summary>
/// <param name="keyPrefix">An optional prefix for the outbox deduplication keys, typically the
/// name of the gateway the outbox is wired to, so the same publication name on different
/// gateways deduplicates independently. <c>null</c> or empty keys the entries by the
/// publication and message id alone; the default is <c>null</c>.</param>
/// <param name="entryLimit">The maximum number of entries kept in the outbox, as a safety net
/// for when no retention cleanup is configured. <c>-1</c> disables the limit; the default is
/// <c>-1</c>.</param>
/// <param name="timeProvider">The time provider used to stamp deposited entries. Pass a fake to
/// make retention behaviour deterministic in tests; the default is
/// <see cref="TimeProvider.System"/>.</param>
public class InMemoryOutbox(string? keyPrefix = null, int entryLimit = -1, TimeProvider? timeProvider = null) : IOutbox
{
    private const int CompactionBatchFraction = 8;

    private sealed record StoredEntry(
        Guid Id,
        string DeduplicationKey,
        string PublicationName,
        Message Message,
        DateTimeOffset DepositedAt,
        DateTimeOffset? InvisibleUntil = null,
        DateTimeOffset? PublishedAt = null,
        int Attempts = 0);

    private readonly string? _keyPrefix = string.IsNullOrEmpty(keyPrefix) ? null : keyPrefix;
    private readonly TimeProvider _timeProvider = timeProvider ?? TimeProvider.System;
    private readonly ConcurrentDictionary<string, StoredEntry> _messages = [];
    private readonly object _sync = new();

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
    public ValueTask<IEnumerable<OutboxEntry>> GetMessagesToBePublishAsync(
        DateTimeOffset now, DateTimeOffset invisibleUntil, int batchSize,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var entries = new List<OutboxEntry>();

        lock (_sync)
        {
            foreach (var keyValuePair in _messages.OrderBy(item => item.Value.DepositedAt))
            {
                if (entries.Count >= batchSize)
                {
                    break;
                }

                var entry = keyValuePair.Value;
                if (entry.PublishedAt != null || entry.InvisibleUntil > now)
                {
                    continue;
                }

                var claimed = entry with
                {
                    InvisibleUntil = invisibleUntil,
                    Attempts = entry.Attempts + 1
                };
                _messages[keyValuePair.Key] = claimed;
                entries.Add(new OutboxEntry(
                    claimed.Id, claimed.PublicationName, claimed.Attempts, claimed.Message));
            }
        }

        return new ValueTask<IEnumerable<OutboxEntry>>(entries);
    }

    /// <inheritdoc cref="IOutbox.DepositAsync"/>
    public ValueTask<OutboxStoreResponse> DepositAsync(Message message, ITransaction transaction,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var inMemoryTransaction = ValidateTransaction(transaction);
        var publication = message.GetRequiredMetadata<IPublication>(MetadataName.Publication);
        var deduplicationKey = _keyPrefix == null
            ? $"outbox:{publication.Name}:{message.Id}"
            : $"outbox:{_keyPrefix}:{publication.Name}:{message.Id}";

        lock (_sync)
        {
            if (_messages.Values.Any(entry => entry.DeduplicationKey == deduplicationKey))
            {
                return new ValueTask<OutboxStoreResponse>(OutboxStoreResponse.AlreadyInserted);
            }

            var id = Guid.NewGuid();
            var storageKey = $"outbox:{id:N}";
            _messages[storageKey] = new StoredEntry(
                id,
                deduplicationKey,
                publication.Name,
                message,
                _timeProvider.GetUtcNow());
            inMemoryTransaction.TrackInsert(storageKey);
            CompactToLimit();
        }

        return new ValueTask<OutboxStoreResponse>(OutboxStoreResponse.Inserted);
    }

    /// <inheritdoc cref="IOutbox.MarkAsPublishedAsync"/>
    public ValueTask MarkAsPublishedAsync(
        Guid id, DateTimeOffset publishedAt, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var key = $"outbox:{id:N}";

        lock (_sync)
        {
            if (_messages.TryGetValue(key, out var entry) && entry.PublishedAt == null)
            {
                _messages[key] = entry with { PublishedAt = publishedAt, InvisibleUntil = null };
            }
        }

        return new ValueTask();
    }

    /// <inheritdoc cref="IOutbox.CleanupAsync"/>
    /// <remarks>
    /// The transaction is validated but otherwise ignored: deletion is applied immediately.
    /// Only entries published before the cutoff are removed; pending entries are retained.
    /// </remarks>
    public ValueTask CleanupAsync(DateTimeOffset before, int batchSize, ITransaction transaction,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ValidateTransaction(transaction);

        lock (_sync)
        {
            foreach (var keyValuePair in _messages
                         .Where(item => item.Value.PublishedAt < before)
                         .OrderBy(item => item.Value.PublishedAt))
            {
                if (batchSize <= 0)
                {
                    break;
                }

                if (_messages.TryRemove(keyValuePair.Key, out _))
                {
                    batchSize--;
                }
            }
        }

        return new ValueTask();
    }

    /// <summary>
    /// Removes an inserted entry during transaction rollback.
    /// </summary>
    internal bool TryRemoveEntry(string key)
    {
        lock (_sync)
        {
            return _messages.TryRemove(key, out _);
        }
    }

    /// <summary>
    /// Gets the number of pending and published entries currently held by the outbox.
    /// </summary>
    public int EntryCount => _messages.Count;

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
                $"'{transaction.GetType().Name}'. Ensure the outbox is used with a transaction " +
                "begun by its transaction manager.",
                nameof(transaction));
        }

        return inMemoryTransaction;
    }
}
