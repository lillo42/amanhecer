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

namespace Amanhecer.Extensions.Hosting.Tests;

/// <summary>
/// A transaction that records what the code under test did to it, so tests can assert on
/// commits, rollbacks and disposal.
/// </summary>
internal sealed class FakeTransaction : ITransaction, IAsyncDisposable, IDisposable
{
    private readonly string _name;
    private readonly ConcurrentQueue<string>? _log;

    public FakeTransaction(string name = "t", ConcurrentQueue<string>? log = null)
    {
        _name = name;
        _log = log;
        _log?.Enqueue($"begin:{_name}");
    }

    public int CommitCount { get; private set; }
    public int RollbackCount { get; private set; }
    public int DisposeCount { get; private set; }

    public ValueTask CommitAsync(CancellationToken cancellationToken = default)
    {
        CommitCount++;
        _log?.Enqueue($"commit:{_name}");
        return new ValueTask();
    }

    public ValueTask RollbackAsync(CancellationToken cancellationToken = default)
    {
        RollbackCount++;
        _log?.Enqueue($"rollback:{_name}");
        return new ValueTask();
    }

    public ValueTask DisposeAsync()
    {
        DisposeCount++;
        _log?.Enqueue($"dispose:{_name}");
        return new ValueTask();
    }

    public void Dispose()
    {
        DisposeCount++;
        _log?.Enqueue($"disposeSync:{_name}");
    }
}

/// <summary>
/// A transaction manager that hands out <see cref="FakeTransaction"/> instances.
/// </summary>
internal sealed class FakeTransactionManager : ITransactionManager
{
    private readonly ConcurrentQueue<string>? _log;
    private int _sequence;

    public List<FakeTransaction> Begun { get; } = [];

    public ConcurrentQueue<string>? Log => _log;

    public FakeTransactionManager(ConcurrentQueue<string>? log = null)
    {
        _log = log;
    }

    public ValueTask<ITransaction> BeginAsync(CancellationToken cancellationToken = default)
    {
        var transaction = new FakeTransaction($"t{Interlocked.Increment(ref _sequence)}", _log);
        Begun.Add(transaction);
        return new ValueTask<ITransaction>(transaction);
    }
}

/// <summary>
/// An outbox that serves queued batches of pending messages and records every call, so tests
/// can assert on what the publish and cleanup loops did.
/// </summary>
internal sealed class FakeOutbox : IOutbox
{
    private readonly ConcurrentQueue<IEnumerable<Message>> _batches = new();
    private readonly ConcurrentQueue<string>? _log;

    public FakeOutbox(ConcurrentQueue<string>? log = null)
    {
        _log = log;
        TransactionManager = new FakeTransactionManager(_log);
    }

    public ITransactionManager TransactionManager { get; set; } = null!;

    public OutboxConfiguration Configuration { get; set; } = new();

    /// <summary>Gets the batches queued to be served by the next <see cref="GetMessagesToBePublishAsync"/> calls.</summary>
    public ConcurrentQueue<IEnumerable<Message>> PendingBatches => _batches;

    /// <summary>Gets the fetch calls recorded so far.</summary>
    public List<(DateTimeOffset Now, DateTimeOffset InvisibleUntil, int BatchSize)> FetchCalls { get; } = [];

    /// <summary>Gets the deposits recorded so far.</summary>
    public List<(Message Message, ITransaction Transaction)> Deposits { get; } = [];

    /// <summary>Gets the outbox entry ids marked published so far.</summary>
    public List<Guid> MarkedPublished { get; } = [];

    public List<(Guid Id, string Error)> Failed { get; } = [];

    public OutboxStatistics Statistics { get; set; } = new(0, 0, null);

    public List<(IReadOnlyCollection<Guid> Ids, Guid ClaimToken, DateTimeOffset InvisibleUntil)> Renewals { get; } = [];

    /// <summary>Gets the cleanups recorded so far.</summary>
    public List<(DateTimeOffset Before, int BatchSize, ITransaction Transaction)> Cleanups { get; } = [];

    /// <summary>Gets or sets how many cleanup calls fail before one succeeds; zero fails never.</summary>
    public int CleanupFailuresRemaining { get; set; }

    /// <summary>Gets or sets how many fetch calls fail before one succeeds; zero fails never.</summary>
    public int FetchFailuresRemaining { get; set; }

    /// <summary>Gets or sets an exception thrown by every deposit.</summary>
    public Exception? DepositException { get; set; }

    public ValueTask<IEnumerable<OutboxEntry>> GetMessagesToBePublishAsync(
        DateTimeOffset now, DateTimeOffset invisibleUntil, int batchSize,
        CancellationToken cancellationToken = default)
    {
        FetchCalls.Add((now, invisibleUntil, batchSize));

        if (FetchFailuresRemaining > 0)
        {
            FetchFailuresRemaining--;
            throw new InvalidOperationException("Store down.");
        }

        if (!_batches.TryDequeue(out var batch))
        {
            return new ValueTask<IEnumerable<OutboxEntry>>([]);
        }

        return new ValueTask<IEnumerable<OutboxEntry>>(batch.Select(message =>
        {
            var publication = message.GetMetadata<IPublication>(MetadataName.Publication);
            var routingKey = string.IsNullOrEmpty(publication?.RoutingKey) ? "tests" : publication.RoutingKey;
            return new OutboxEntry(
                Guid.NewGuid(), publication?.Name ?? string.Empty, routingKey, Guid.NewGuid(), 1, message);
        }));
    }

    public ValueTask<OutboxStoreResponse> DepositAsync(Message message, ITransaction transaction,
        CancellationToken cancellationToken = default)
    {
        if (DepositException != null)
        {
            throw DepositException;
        }

        Deposits.Add((message, transaction));
        return new ValueTask<OutboxStoreResponse>(OutboxStoreResponse.Inserted);
    }

    public ValueTask MarkAsPublishedAsync(
        Guid id, Guid claimToken, DateTimeOffset publishedAt, CancellationToken cancellationToken = default)
    {
        MarkedPublished.Add(id);
        return new ValueTask();
    }

    public ValueTask<int> RenewClaimsAsync(
        IReadOnlyCollection<Guid> ids, Guid claimToken, DateTimeOffset invisibleUntil,
        CancellationToken cancellationToken = default)
    {
        Renewals.Add((ids, claimToken, invisibleUntil));
        return new ValueTask<int>(ids.Count);
    }

    public ValueTask MarkAsFailedAsync(
        Guid id, Guid claimToken, string error, DateTimeOffset failedAt, CancellationToken cancellationToken = default)
    {
        Failed.Add((id, error));
        return new ValueTask();
    }

    public ValueTask<OutboxStatistics> GetStatisticsAsync(CancellationToken cancellationToken = default)
    {
        return new ValueTask<OutboxStatistics>(Statistics);
    }

    public ValueTask CleanupAsync(DateTimeOffset before, int batchSize, ITransaction transaction,
        CancellationToken cancellationToken = default)
    {
        Cleanups.Add((before, batchSize, transaction));

        if (CleanupFailuresRemaining > 0)
        {
            CleanupFailuresRemaining--;
            throw new InvalidOperationException("Cleanup failed.");
        }

        return new ValueTask();
    }

}

/// <summary>
/// A producer that reports publish confirmations without touching any transport: tests raise
/// the outcome explicitly.
/// </summary>
internal sealed class ConfirmingProducer : IProducer, IPublishConfirmingProducer
{
    public event Func<PublishConfirmation, Task>? OnPublishedAsync;

    public event Func<PublishConfirmation, Exception?, Task>? OnPublishErrorAsync;

    public ValueTask ProduceAsync(Message message, IPublication publication, AmanhecerContext context)
    {
        return new ValueTask();
    }

    /// <summary>Raises <see cref="OnPublishedAsync"/> for the message, as a broker ack would.</summary>
    public Task PublishConfirmed(Message message)
    {
        return OnPublishedAsync.InvokeAllAsync(new PublishConfirmation(message));
    }

    /// <summary>Raises <see cref="OnPublishErrorAsync"/> for the message, as a broker rejection would.</summary>
    public Task PublishRejected(Message message, Exception exception)
    {
        return OnPublishErrorAsync.InvokeAllAsync(new PublishConfirmation(message), exception);
    }
}
