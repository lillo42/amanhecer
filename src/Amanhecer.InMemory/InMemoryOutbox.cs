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
/// An in-memory <see cref="IOutbox"/> intended for testing and single-process scenarios. Deposits
/// are staged until their transaction commits, and only committed entries can be claimed. Deduplication
/// applies for the publication and message ID while the committed entry remains in the store.
/// </summary>
/// <param name="keyPrefix">An optional gateway prefix used to isolate otherwise identical keys.</param>
/// <param name="entryLimit">The maximum committed entries retained; -1 disables the limit.</param>
/// <param name="timeProvider">The clock used to stamp deposited entries.</param>
public class InMemoryOutbox(string? keyPrefix = null, int entryLimit = -1, TimeProvider? timeProvider = null)
    : IOutbox
{
    private const int CompactionBatchFraction = 8;

    private sealed record StoredEntry(
        Guid Id,
        string DeduplicationKey,
        string PublicationName,
        string RoutingKey,
        Message Message,
        DateTimeOffset DepositedAt,
        DateTimeOffset? InvisibleUntil = null,
        Guid? ClaimToken = null,
        DateTimeOffset? PublishedAt = null,
        DateTimeOffset? FailedAt = null,
        string? LastError = null,
        int Attempts = 0);

    private sealed record PendingInsert(
        InMemoryTransaction Owner,
        string StorageKey,
        StoredEntry Entry,
        TaskCompletionSource<bool> Completion);

    private readonly string? _keyPrefix = string.IsNullOrEmpty(keyPrefix) ? null : keyPrefix;
    private readonly TimeProvider _timeProvider = timeProvider ?? TimeProvider.System;
    private readonly ConcurrentDictionary<string, StoredEntry> _messages = [];
    private readonly ConcurrentDictionary<string, PendingInsert> _pending = [];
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
        var claimToken = Guid.NewGuid();

        lock (_sync)
        {
            foreach (var keyValuePair in _messages.OrderBy(item => item.Value.DepositedAt))
            {
                if (entries.Count >= batchSize)
                {
                    break;
                }

                var entry = keyValuePair.Value;
                if (entry.PublishedAt != null || entry.FailedAt != null || entry.InvisibleUntil > now)
                {
                    continue;
                }

                var claimed = entry with
                {
                    InvisibleUntil = invisibleUntil,
                    ClaimToken = claimToken,
                    Attempts = entry.Attempts + 1
                };
                _messages[keyValuePair.Key] = claimed;
                entries.Add(new OutboxEntry(
                    claimed.Id, claimed.PublicationName, claimed.RoutingKey,
                    claimed.ClaimToken!.Value, claimed.Attempts, claimed.Message));
            }
        }

        return new ValueTask<IEnumerable<OutboxEntry>>(entries);
    }

    /// <inheritdoc cref="IOutbox.DepositAsync"/>
    public async ValueTask<OutboxStoreResponse> DepositAsync(Message message, ITransaction transaction,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var inMemoryTransaction = ValidateTransaction(transaction);
        var publication = message.GetRequiredMetadata<IPublication>(MetadataName.Publication);
        var deduplicationKey = _keyPrefix == null
            ? $"outbox:{publication.Name}:{message.Id}"
            : $"outbox:{_keyPrefix}:{publication.Name}:{message.Id}";

        while (true)
        {
            Task wait;
            lock (_sync)
            {
                if (_messages.Values.Any(entry => entry.DeduplicationKey == deduplicationKey))
                {
                    return OutboxStoreResponse.AlreadyInserted;
                }

                if (_pending.TryGetValue(deduplicationKey, out var pending))
                {
                    if (ReferenceEquals(pending.Owner, inMemoryTransaction))
                    {
                        return OutboxStoreResponse.AlreadyInserted;
                    }

                    wait = pending.Completion.Task;
                }
                else
                {
                    var id = Guid.NewGuid();
                    var entry = new StoredEntry(
                        id,
                        deduplicationKey,
                        publication.Name,
                        publication.RoutingKey,
                        message,
                        _timeProvider.GetUtcNow());
                    _pending[deduplicationKey] = new PendingInsert(
                        inMemoryTransaction,
                        $"outbox:{id:N}",
                        entry,
                        new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously));
                    inMemoryTransaction.TrackInsert(deduplicationKey);
                    return OutboxStoreResponse.Inserted;
                }
            }

            await InMemoryTransaction.WaitAsync(wait, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc cref="IOutbox.MarkAsPublishedAsync"/>
    public ValueTask MarkAsPublishedAsync(
        Guid id, Guid claimToken, DateTimeOffset publishedAt, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var key = $"outbox:{id:N}";

        lock (_sync)
        {
            if (_messages.TryGetValue(key, out var entry) && entry.PublishedAt == null &&
                entry.ClaimToken == claimToken)
            {
                _messages[key] = entry with
                {
                    PublishedAt = publishedAt,
                    InvisibleUntil = null,
                    ClaimToken = null
                };
            }
        }

        return new ValueTask();
    }

    /// <inheritdoc cref="IOutbox.RenewClaimsAsync"/>
    public ValueTask<int> RenewClaimsAsync(
        IReadOnlyCollection<Guid> ids, Guid claimToken, DateTimeOffset invisibleUntil,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var renewed = 0;
        lock (_sync)
        {
            foreach (var id in ids)
            {
                var key = $"outbox:{id:N}";
                if (!_messages.TryGetValue(key, out var entry) || entry.ClaimToken != claimToken ||
                    entry.PublishedAt != null || entry.FailedAt != null)
                {
                    continue;
                }

                _messages[key] = entry with { InvisibleUntil = invisibleUntil };
                renewed++;
            }
        }

        return new ValueTask<int>(renewed);
    }

    /// <inheritdoc cref="IOutbox.MarkAsFailedAsync"/>
    public ValueTask MarkAsFailedAsync(
        Guid id, Guid claimToken, string error, DateTimeOffset failedAt, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var key = $"outbox:{id:N}";

        lock (_sync)
        {
            if (_messages.TryGetValue(key, out var entry) && entry.PublishedAt == null &&
                entry.FailedAt == null && entry.ClaimToken == claimToken)
            {
                _messages[key] = entry with
                {
                    FailedAt = failedAt,
                    LastError = error,
                    InvisibleUntil = null,
                    ClaimToken = null
                };
            }
        }

        return new ValueTask();
    }

    /// <inheritdoc cref="IOutbox.GetStatisticsAsync"/>
    public ValueTask<OutboxStatistics> GetStatisticsAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_sync)
        {
            var unpublished = _messages.Values.Where(entry => entry.PublishedAt == null).ToArray();
            var pending = unpublished.Where(entry => entry.FailedAt == null).ToArray();
            return new ValueTask<OutboxStatistics>(new OutboxStatistics(
                pending.Length,
                unpublished.LongCount(entry => entry.FailedAt != null),
                pending.Length == 0 ? null : pending.Min(entry => entry.DepositedAt)));
        }
    }

    /// <inheritdoc cref="IOutbox.CleanupAsync"/>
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
    /// Gets the number of committed pending and published entries currently held by the outbox.
    /// </summary>
    public int EntryCount => _messages.Count;

    internal void CommitInserts(IReadOnlyCollection<string> keys)
    {
        var completions = new List<TaskCompletionSource<bool>>();
        lock (_sync)
        {
            foreach (var key in keys)
            {
                if (!_pending.TryRemove(key, out var pending))
                {
                    continue;
                }

                _messages[pending.StorageKey] = pending.Entry;
                completions.Add(pending.Completion);
            }

            CompactToLimit();
        }

        foreach (var completion in completions)
        {
            completion.TrySetResult(true);
        }
    }

    internal void RollbackInserts(IReadOnlyCollection<string> keys)
    {
        var completions = new List<TaskCompletionSource<bool>>();
        lock (_sync)
        {
            foreach (var key in keys)
            {
                if (_pending.TryRemove(key, out var pending))
                {
                    completions.Add(pending.Completion);
                }
            }
        }

        foreach (var completion in completions)
        {
            completion.TrySetResult(true);
        }
    }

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
