using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Abstractions.Messaging.Transactions;
using Amanhecer.Messaging.Handlers;
using NSubstitute;
using NSubstitute.ExceptionExtensions;

namespace Amanhecer.Tests.Messaging;

public class DepositMessageHandlerTests
{
    private const string RoutingKey = "orders";

    private readonly IPublicationFinder _publicationFinder = Substitute.For<IPublicationFinder>();
    private readonly FakeTransactionAccessor _transactionAccessor = new();
    private readonly DepositMessageHandler _handler;

    public DepositMessageHandlerTests()
    {
        _handler = new DepositMessageHandler(_publicationFinder, _transactionAccessor);
    }

    private static AmanhecerContext CreateContext(string routingKey = RoutingKey)
    {
        var context = new AmanhecerContext();
        context.SetMetadata(routingKey, MetadataName.PublicationRoutingKey);
        return context;
    }

    [Test]
    public async Task HandleAsync_Should_DepositTheMessageIntoThePublicationOutbox()
    {
        var outbox = new FakeOutbox();
        var publication = new TestPublication { RoutingKey = RoutingKey, Outbox = outbox };
        _publicationFinder.Find(RoutingKey).Returns(publication);
        var transaction = await outbox.TransactionManager.BeginAsync();
        _transactionAccessor.Transaction = transaction;
        var message = new Message();
        var context = CreateContext();

        await _handler.HandleAsync(message, context);

        _publicationFinder.Received(1).Find(RoutingKey);
        await Assert.That(outbox.Deposits.Count).IsEqualTo(1);

        var (deposited, depositTransaction) = outbox.Deposits.Single();
        await Assert.That(deposited.Id).IsEqualTo(message.Id);
        await Assert.That(depositTransaction).IsEqualTo(transaction);

        // The outbox keys its entries by publication, so the resolved publication is stamped
        // on the message itself.
        await Assert.That(deposited.GetRequiredMetadata<IPublication>(MetadataName.Publication))
            .IsEqualTo(publication);
    }

    [Test]
    public async Task HandleAsync_When_PublicationRoutingKeyMetadataMissing_Should_ThrowKeyNotFoundException()
    {
        await Assert.That(async () => await _handler.HandleAsync(new Message(), new AmanhecerContext()))
            .Throws<KeyNotFoundException>();

        _publicationFinder.DidNotReceive().Find(Arg.Any<string>());
    }

    [Test]
    public async Task HandleAsync_When_NoPublicationConfigured_Should_ThrowInvalidOperationException()
    {
        _publicationFinder.Find(RoutingKey).Throws(new KeyNotFoundException());
        var context = CreateContext();

        Exception? caught = null;
        try
        {
            await _handler.HandleAsync(new Message(), context);
        }
        catch (Exception exception)
        {
            caught = exception;
        }

        await Assert.That(caught).IsTypeOf<InvalidOperationException>();
        await Assert.That(caught!.Message.Contains(RoutingKey)).IsTrue();
        await Assert.That(caught.InnerException).IsTypeOf<KeyNotFoundException>();
    }

    [Test]
    public async Task HandleAsync_When_ThePublicationDeclaresNoOutbox_Should_ThrowInvalidOperationException()
    {
        _publicationFinder.Find(RoutingKey).Returns(new TestPublication { RoutingKey = RoutingKey });

        await Assert.That(async () =>
                await _handler.HandleAsync(new Message(), CreateContext()))
            .Throws<InvalidOperationException>();
    }

    [Test]
    public async Task HandleAsync_When_There_Is_No_Ambient_Transaction_Should_Begin_And_Commit_Own()
    {
        var outbox = new FakeOutbox();
        _publicationFinder.Find(RoutingKey)
            .Returns(new TestPublication { RoutingKey = RoutingKey, Outbox = outbox });

        await _handler.HandleAsync(new Message(), CreateContext());

        var manager = (FakeTransactionManager)outbox.TransactionManager;
        await Assert.That(manager.Begun.Count).IsEqualTo(1);
        await Assert.That(manager.Begun[0].CommitCount).IsEqualTo(1);
        await Assert.That(manager.Begun[0].RollbackCount).IsEqualTo(0);
        await Assert.That(manager.Begun[0].DisposeCount).IsEqualTo(1);
    }

    [Test]
    public async Task HandleAsync_When_The_Deposit_Fails_Should_Roll_Back_Own_Transaction()
    {
        var outbox = new FakeOutbox { DepositException = new InvalidOperationException("Store down.") };
        _publicationFinder.Find(RoutingKey)
            .Returns(new TestPublication { RoutingKey = RoutingKey, Outbox = outbox });

        await Assert.That(async () =>
                await _handler.HandleAsync(new Message(), CreateContext()))
            .Throws<InvalidOperationException>();

        var transaction = ((FakeTransactionManager)outbox.TransactionManager).Begun.Single();
        await Assert.That(transaction.RollbackCount).IsEqualTo(1);
        await Assert.That(transaction.CommitCount).IsEqualTo(0);
        await Assert.That(transaction.DisposeCount).IsEqualTo(1);
    }

    [Test]
    public async Task HandleAsync_When_The_Ambient_Deposit_Fails_Should_Not_Roll_Back()
    {
        var outbox = new FakeOutbox { DepositException = new InvalidOperationException("Store down.") };
        var publication = new TestPublication { RoutingKey = RoutingKey, Outbox = outbox };
        _publicationFinder.Find(RoutingKey).Returns(publication);

        // The ambient transaction belongs to its owner: the handler joins it but never
        // commits, rolls back or disposes it.
        var ambient = (FakeTransaction)await outbox.TransactionManager.BeginAsync();
        _transactionAccessor.Transaction = ambient;

        await Assert.That(async () =>
                await _handler.HandleAsync(new Message(), CreateContext()))
            .Throws<InvalidOperationException>();

        await Assert.That(ambient.RollbackCount).IsEqualTo(0);
        await Assert.That(ambient.CommitCount).IsEqualTo(0);
        await Assert.That(ambient.DisposeCount).IsEqualTo(0);
    }

    private sealed class FakeTransactionAccessor : ITransactionAccessor
    {
        public ITransaction? Transaction { get; set; }
    }

    private sealed class FakeTransaction : ITransaction, IAsyncDisposable, IDisposable
    {
        public int CommitCount { get; private set; }
        public int RollbackCount { get; private set; }
        public int DisposeCount { get; private set; }

        public ValueTask CommitAsync(CancellationToken cancellationToken = default)
        {
            CommitCount++;
            return new ValueTask();
        }

        public ValueTask RollbackAsync(CancellationToken cancellationToken = default)
        {
            RollbackCount++;
            return new ValueTask();
        }

        public ValueTask DisposeAsync()
        {
            DisposeCount++;
            return new ValueTask();
        }

        public void Dispose()
        {
            DisposeCount++;
        }
    }

    private sealed class FakeTransactionManager : ITransactionManager
    {
        public List<FakeTransaction> Begun { get; } = [];

        public ValueTask<ITransaction> BeginAsync(CancellationToken cancellationToken = default)
        {
            var transaction = new FakeTransaction();
            Begun.Add(transaction);
            return new ValueTask<ITransaction>(transaction);
        }
    }

    private sealed class FakeOutbox : IOutbox
    {
        public FakeTransactionManager TransactionManager { get; } = new();

        ITransactionManager IOutbox.TransactionManager
        {
            get => TransactionManager;
            set => throw new NotSupportedException();
        }

        public OutboxConfiguration Configuration { get; set; } = new();

        public List<(Message Message, ITransaction Transaction)> Deposits { get; } = [];

        public ValueTask<IEnumerable<OutboxEntry>> GetMessagesToBePublishAsync(
            DateTimeOffset now, DateTimeOffset invisibleUntil, int batchSize,
            CancellationToken cancellationToken = default)
        {
            throw new NotSupportedException();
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
            return new ValueTask();
        }

        public ValueTask<int> RenewClaimsAsync(
            IReadOnlyCollection<Guid> ids, Guid claimToken, DateTimeOffset invisibleUntil,
            CancellationToken cancellationToken = default)
        {
            return new ValueTask<int>(ids.Count);
        }

        public ValueTask MarkAsFailedAsync(
            Guid id, Guid claimToken, string error, DateTimeOffset failedAt, CancellationToken cancellationToken = default)
        {
            return new ValueTask();
        }

        public ValueTask<OutboxStatistics> GetStatisticsAsync(CancellationToken cancellationToken = default)
        {
            return new ValueTask<OutboxStatistics>(new OutboxStatistics(0, 0, null));
        }

        public ValueTask CleanupAsync(DateTimeOffset before, int batchSize, ITransaction transaction,
            CancellationToken cancellationToken = default)
        {
            throw new NotSupportedException();
        }

        public Exception? DepositException { get; set; }
    }
}
