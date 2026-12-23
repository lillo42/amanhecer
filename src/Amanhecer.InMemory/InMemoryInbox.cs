using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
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
/// An in-memory <see cref="IInbox"/> intended for testing and single-process scenarios. Entries
/// are staged in an <see cref="InMemoryTransaction"/> and become visible only on commit. Competing
/// transactions wait for the reservation owner, then observe its committed entry or acquire the
/// key after rollback.
/// </summary>
/// <remarks>
/// Retention cleanup and the optional entry limit remove committed entries. Removing an entry ends
/// its deduplication window, so a later redelivery can be processed again.
/// </remarks>
/// <param name="keyPrefix">An optional gateway prefix used to isolate otherwise identical keys.</param>
/// <param name="entryLimit">The maximum committed entries retained; -1 disables the limit.</param>
/// <param name="timeProvider">The clock used to stamp entries.</param>
public class InMemoryInbox(string? keyPrefix = null, int entryLimit = -1, TimeProvider? timeProvider = null) : IInbox
{
    private const int CompactionBatchFraction = 8;

    private sealed record PendingInsert(
        InMemoryTransaction Owner,
        DateTimeOffset StoredAt,
        TaskCompletionSource<bool> Completion);

    private readonly string? _keyPrefix = string.IsNullOrEmpty(keyPrefix) ? null : keyPrefix;
    private readonly TimeProvider _timeProvider = timeProvider ?? TimeProvider.System;
    private readonly ConcurrentDictionary<string, DateTimeOffset> _messages = [];
    private readonly ConcurrentDictionary<string, PendingInsert> _pending = [];
    private readonly object _sync = new();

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
    public async ValueTask<InboxStoreResponse> StoreAsync(Message message, ITransaction transaction,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var inMemoryTransaction = ValidateTransaction(transaction);
        var subscription = message.GetRequiredMetadata<ISubscription>(MetadataName.Subscription);
        var key = CreateEntryKey(subscription, message.Id);

        while (true)
        {
            Task wait;
            lock (_sync)
            {
                if (_messages.ContainsKey(key))
                {
                    return InboxStoreResponse.AlreadyProcess;
                }

                if (_pending.TryGetValue(key, out var pending))
                {
                    if (ReferenceEquals(pending.Owner, inMemoryTransaction))
                    {
                        return InboxStoreResponse.AlreadyProcess;
                    }

                    wait = pending.Completion.Task;
                }
                else
                {
                    _pending[key] = new PendingInsert(
                        inMemoryTransaction,
                        _timeProvider.GetUtcNow(),
                        new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously));
                    inMemoryTransaction.TrackInsert(key);
                    return InboxStoreResponse.Inserted;
                }
            }

            await InMemoryTransaction.WaitAsync(wait, cancellationToken).ConfigureAwait(false);
        }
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

            if (keyValuePair.Value < before && _messages.TryRemove(keyValuePair.Key, out _))
            {
                batchSize--;
            }
        }

        return new ValueTask();
    }

    /// <summary>
    /// Gets the number of committed entries currently held by the inbox.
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

                _messages.TryAdd(key, pending.StoredAt);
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

    private string CreateEntryKey(ISubscription subscription, string messageId)
    {
        return _keyPrefix == null
            ? $"inbox:{subscription.Name}:{messageId}"
            : $"inbox:{_keyPrefix}:{subscription.Name}:{messageId}";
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
