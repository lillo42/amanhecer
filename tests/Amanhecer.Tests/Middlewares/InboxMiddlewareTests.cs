using System;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Abstractions.Messaging.Transactions;
using Amanhecer.Messaging;
using Amanhecer.Messaging.Middlewares;
using Amanhecer.Messaging.Transactions;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;

namespace Amanhecer.Tests.Middlewares;

public class InboxMiddlewareTests
{
    private int nextCalls;

    [Test]
    public async Task When_The_Message_Is_New_Should_Invoke_The_Pipeline_And_Commit()
    {
        var inbox = new FakeInbox(InboxStoreResponse.Inserted);
        var (context, next) = CreateContext(inbox);
        var middleware = CreateMiddleware(inbox, out var transaction);

        await middleware.ExecuteAsync(context, next);

        await Assert.That(nextCalls).IsEqualTo(1);
        await Assert.That(transaction.CommitCalls).IsEqualTo(1);
        await Assert.That(transaction.RollbackCalls).IsEqualTo(0);
    }

    [Test]
    public async Task When_The_Message_Is_A_Duplicate_And_The_Action_Is_Skip_Should_Invoke_Neither()
    {
        var inbox = new FakeInbox(InboxStoreResponse.AlreadyProcess);
        var (context, next) = CreateContext(inbox);
        var middleware = CreateMiddleware(inbox, out var transaction);

        await middleware.ExecuteAsync(context, next);

        await Assert.That(nextCalls).IsEqualTo(0);
        await Assert.That(transaction.CommitCalls).IsEqualTo(0);
    }

    [Test]
    public async Task When_The_Message_Is_A_Duplicate_And_The_Action_Is_Throw_Should_Throw_InboxDuplicateException()
    {
        var configuration = new InboxConfiguration { OnDuplicate = InboxDuplicateAction.Throw };
        var inbox = new FakeInbox(InboxStoreResponse.AlreadyProcess, configuration);
        var (context, next) = CreateContext(inbox);
        var middleware = CreateMiddleware(inbox, out var transaction);

        await Assert.That(async () => await middleware.ExecuteAsync(context, next))
            .Throws<InboxDuplicateException>();

        await Assert.That(nextCalls).IsEqualTo(0);
        await Assert.That(transaction.RollbackCalls).IsEqualTo(1);
        await Assert.That(transaction.CommitCalls).IsEqualTo(0);
    }

    [Test]
    public async Task When_The_Pipeline_Fails_Should_Roll_Back_And_Rethrow()
    {
        var inbox = new FakeInbox(InboxStoreResponse.Inserted);
        var (context, _) = CreateContext(inbox);
        var middleware = CreateMiddleware(inbox, out var transaction);
        Func<AmanhecerContext, ValueTask> failingNext = _ => throw new InvalidOperationException("handler failed");

        await Assert.That(async () => await middleware.ExecuteAsync(context, failingNext))
            .Throws<InvalidOperationException>();

        await Assert.That(transaction.RollbackCalls).IsEqualTo(1);
        await Assert.That(transaction.CommitCalls).IsEqualTo(0);
    }

    [Test]
    public async Task When_A_Transaction_Is_Ambient_Should_Borrow_It_And_Never_Commit_It()
    {
        var inbox = new FakeInbox(InboxStoreResponse.Inserted);
        var (context, next) = CreateContext(inbox);
        var transaction = ((FakeTransactionManager)inbox.TransactionManager).Transaction;
        var accessor = new AmanhecerTransactionAccessor();
        accessor.Transaction = transaction;
        var middleware = new InboxMiddleware(accessor, NullLogger<InboxMiddleware>.Instance);

        await middleware.ExecuteAsync(context, next);

        await Assert.That(nextCalls).IsEqualTo(1);
        await Assert.That(transaction.CommitCalls).IsEqualTo(0);
        await Assert.That(transaction.RollbackCalls).IsEqualTo(0);
    }

    private InboxMiddleware CreateMiddleware(FakeInbox inbox, out FakeTransaction transaction)
    {
        transaction = ((FakeTransactionManager)inbox.TransactionManager).Transaction;
        return new InboxMiddleware(new AmanhecerTransactionAccessor(), NullLogger<InboxMiddleware>.Instance);
    }

    private (AmanhecerContext Context, Func<AmanhecerContext, ValueTask> Next) CreateContext(FakeInbox inbox)
    {
        var subscription = Substitute.For<ISubscription>();
        subscription.Name.Returns("tests.subscription");
        subscription.Inbox.Returns(inbox);

        var message = new Message();
        message.Metadata[MetadataName.Subscription] = subscription;

        var context = new AmanhecerContext { Request = message };
        context.Metadata[MetadataName.Subscription] = subscription;

        nextCalls = 0;
        return (context, _ =>
        {
            nextCalls++;
            return new ValueTask();
        });
    }

    private class FakeInbox(InboxStoreResponse response, InboxConfiguration? configuration = null) : IInbox
    {
        public ITransactionManager TransactionManager { get; set; } = new FakeTransactionManager();

        public InboxConfiguration Configuration { get; } = configuration ?? new InboxConfiguration();

        public ValueTask<InboxStoreResponse> StoreAsync(
            Message message,
            ITransaction transaction,
            CancellationToken cancellationToken = default)
        {
            return new ValueTask<InboxStoreResponse>(response);
        }

        public ValueTask<bool> ExistsAsync(
            Message message,
            ITransaction transaction,
            CancellationToken cancellationToken = default)
        {
            return new ValueTask<bool>(response == InboxStoreResponse.AlreadyProcess);
        }

        public ValueTask CleanupAsync(
            DateTimeOffset before,
            int batchSize,
            ITransaction transaction,
            CancellationToken cancellationToken = default)
        {
            return new ValueTask();
        }
    }

    private class FakeTransactionManager : ITransactionManager
    {
        public FakeTransaction Transaction { get; } = new();

        public ValueTask<ITransaction> BeginAsync(CancellationToken cancellationToken = default)
        {
            return new ValueTask<ITransaction>(Transaction);
        }
    }

    private class FakeTransaction : ITransaction
    {
        public int CommitCalls { get; private set; }

        public int RollbackCalls { get; private set; }

        public ValueTask CommitAsync(CancellationToken cancellationToken = default)
        {
            CommitCalls++;
            return new ValueTask();
        }

        public ValueTask RollbackAsync(CancellationToken cancellationToken = default)
        {
            RollbackCalls++;
            return new ValueTask();
        }
    }
}
