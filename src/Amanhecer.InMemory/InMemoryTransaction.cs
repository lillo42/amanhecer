using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging.Transactions;

namespace Amanhecer.InMemory;

/// <summary>
/// A transaction that stages inbox and outbox entries until commit. Commit makes the staged
/// entries visible atomically with respect to each store; rollback releases their reservations
/// without exposing them as processed or publishable.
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
    /// <param name="inbox">The inbox whose staged inserts are tracked.</param>
    /// <param name="outbox">The outbox whose staged inserts are tracked.</param>
    internal InMemoryTransaction(InMemoryInbox? inbox, InMemoryOutbox? outbox)
    {
        _inbox = inbox;
        _outbox = outbox;
    }

    /// <summary>
    /// Records a reservation owned by this transaction so it commits or rolls back exactly once.
    /// </summary>
    internal void TrackInsert(string key)
    {
        _insertedKeys.TryAdd(key, 0);
    }

    /// <summary>
    /// Publishes all staged entries and releases their reservations.
    /// </summary>
    public ValueTask CommitAsync(CancellationToken cancellationToken = default)
    {
        _completed = true;

        var keys = _insertedKeys.Keys.ToArray();
        _inbox?.CommitInserts(keys);
        _outbox?.CommitInserts(keys);

        _insertedKeys.Clear();
        return new ValueTask();
    }

    /// <summary>
    /// Discards all staged entries and wakes competing transactions waiting for their keys.
    /// </summary>
    public ValueTask RollbackAsync(CancellationToken cancellationToken = default)
    {
        _completed = true;

        var keys = _insertedKeys.Keys.ToArray();
        _inbox?.RollbackInserts(keys);
        _outbox?.RollbackInserts(keys);

        _insertedKeys.Clear();
        return new ValueTask();
    }

    /// <summary>
    /// Rolls the transaction back when it was neither committed nor rolled back.
    /// </summary>
    public ValueTask DisposeAsync()
    {
        if (_completed)
        {
            return new ValueTask();
        }

        return RollbackAsync();
    }

    /// <summary>
    /// Synchronously rolls back an incomplete in-memory transaction.
    /// </summary>
    public void Dispose()
    {
        var dispose = DisposeAsync();

        if (!dispose.IsCompleted)
        {
            dispose.GetAwaiter().GetResult();
        }
    }

    internal static async Task WaitAsync(Task task, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var cancellation = Task.Delay(Timeout.Infinite, cancellationToken);
        var completed = await Task.WhenAny(task, cancellation).ConfigureAwait(false);

        if (completed == cancellation)
        {
            cancellationToken.ThrowIfCancellationRequested();
        }

        await task.ConfigureAwait(false);
    }
}
