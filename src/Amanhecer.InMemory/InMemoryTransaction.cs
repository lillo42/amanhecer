using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging.Transactions;

namespace Amanhecer.InMemory;

/// <summary>
/// A transaction that groups the inbox and outbox entries inserted while it is open with the
/// message flow they belong to. Commit is a no-op, as entries are already visible in memory,
/// while rollback removes the entries inserted under the transaction, so a failed handler
/// does not leave a message permanently marked as processed and the message can be
/// redelivered — matching the behaviour of the relational inboxes and outboxes, where the
/// insert rolls back with the transaction.
/// </summary>
public class InMemoryTransaction : ITransaction, IAsyncDisposable, IDisposable
{
    private readonly ConcurrentDictionary<string, byte> _insertedKeys = [];
    private readonly InMemoryInbox? _inbox;
    private readonly InMemoryOutbox? _outbox;

    private volatile bool _completed;

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryTransaction"/> class.
    /// </summary>
    /// <param name="inbox">The inbox the transaction tracks inserts for; <c>null</c> when
    /// the transaction belongs to an outbox only.</param>
    /// <param name="outbox">The outbox the transaction tracks inserts for; <c>null</c> when
    /// the transaction belongs to an inbox only.</param>
    internal InMemoryTransaction(InMemoryInbox? inbox, InMemoryOutbox? outbox)
    {
        _inbox = inbox;
        _outbox = outbox;
    }

    /// <summary>
    /// Records that an inbox or outbox entry was inserted under this transaction, so a
    /// later rollback removes it.
    /// </summary>
    /// <param name="key">The key of the inserted entry.</param>
    internal void TrackInsert(string key)
    {
        _insertedKeys.TryAdd(key, 0);
    }

    /// <summary>
    /// Marks the transaction committed; the entries inserted under it stay in their store.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>A completed <see cref="ValueTask"/>.</returns>
    public ValueTask CommitAsync(CancellationToken cancellationToken = default)
    {
        _completed = true;
        _insertedKeys.Clear();
        return new ValueTask();
    }

    /// <summary>
    /// Removes the entries inserted under the transaction, releasing the dedup claim of
    /// messages whose handling or publishing failed.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>A completed <see cref="ValueTask"/>.</returns>
    public ValueTask RollbackAsync(CancellationToken cancellationToken = default)
    {
        _completed = true;

        foreach (var key in _insertedKeys.Keys)
        {
            // The entry may already be gone: a concurrent rollback of the same key, or the
            // retention cleanup, may have removed it first. Either way there is nothing to
            // release. Only the owner the key names — the entry keys are namespaced — has
            // an entry to remove, so both owners are asked.
            _inbox?.TryRemoveEntry(key);
            _outbox?.TryRemoveEntry(key);
        }

        _insertedKeys.Clear();
        return new ValueTask();
    }

    /// <summary>
    /// Rolls the transaction back when it was neither committed nor rolled back, matching
    /// the disposal semantics of a database transaction: an owned transaction that leaves
    /// the pipeline uncommitted releases its entries.
    /// </summary>
    /// <returns>A <see cref="ValueTask"/> that completes when disposal has run.</returns>
    public ValueTask DisposeAsync()
    {
        if (_completed)
        {
            return new ValueTask();
        }

        return RollbackAsync();
    }

    /// <summary>
    /// Synchronously rolls the transaction back when it was neither committed nor rolled
    /// back. The rollback only touches in-memory collections, so it always completes
    /// synchronously.
    /// </summary>
    public void Dispose()
    {
        var dispose = DisposeAsync();

        if (!dispose.IsCompletedSuccessfully)
        {
            dispose.GetAwaiter().GetResult();
        }
    }
}
