using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Abstractions.Messaging.Transactions;

namespace Amanhecer.Messaging.Base.Tests.Stores;

public abstract class InboxTests<TInbox>
    where TInbox : class, IInbox
{
    protected InboxTestFixture<TInbox> Fixture { get; private set; } = null!;

    protected TInbox Inbox => Fixture.Store;

    protected abstract ValueTask<InboxTestFixture<TInbox>> CreateFixtureAsync();

    [Before(HookType.Test)]
    public async Task SetUp()
    {
        Fixture = await CreateFixtureAsync();
    }

    [After(HookType.Test)]
    public async Task TearDown()
    {
        if (Fixture is not null)
        {
            await Fixture.DisposeAsync();
        }

        Fixture = null!;
    }

    [Test]
    public async Task When_Storing_A_Message_For_The_First_Time_Should_Return_Inserted()
    {
        var transaction = await Fixture.BeginTransactionAsync();
        try
        {
            var response = await Inbox.StoreAsync(Fixture.CreateMessage(), transaction);

            await Assert.That(response).IsEqualTo(InboxStoreResponse.Inserted);
        }
        finally
        {
            await Fixture.DisposeTransaction(transaction);
        }
    }

    [Test]
    public async Task When_Storing_A_Message_Twice_In_The_Same_Transaction_Should_Return_AlreadyProcess()
    {
        var transaction = await Fixture.BeginTransactionAsync();
        try
        {
            var message = Fixture.CreateMessage();
            await Inbox.StoreAsync(message, transaction);

            var second = await Inbox.StoreAsync(message, transaction);

            await Assert.That(second).IsEqualTo(InboxStoreResponse.AlreadyProcess);
        }
        finally
        {
            await Fixture.DisposeTransaction(transaction);
        }
    }

    [Test]
    public async Task When_Storing_A_Committed_Message_Again_Should_Return_AlreadyProcess()
    {
        var message = Fixture.CreateMessage();
        await Fixture.StoreCommittedAsync(message);

        var response = await Fixture.StoreCommittedAsync(message);

        await Assert.That(response).IsEqualTo(InboxStoreResponse.AlreadyProcess);
    }

    [Test]
    public async Task When_Storing_The_Same_Message_For_Another_Subscription_Should_Return_Inserted()
    {
        var messageId = Guid.NewGuid().ToString();
        await Fixture.StoreCommittedAsync(Fixture.CreateMessage(messageId, "tests.first"));

        var response = await Fixture.StoreCommittedAsync(Fixture.CreateMessage(messageId, "tests.second"));

        await Assert.That(response).IsEqualTo(InboxStoreResponse.Inserted);
    }

    [Test]
    public async Task When_Two_Stores_Race_The_Same_Message_Exactly_One_Should_Insert()
    {
        var message = Fixture.CreateMessage();
        var responses = await Task.WhenAll(
            Fixture.StoreCommittedAsync(message).AsTask(),
            Fixture.StoreCommittedAsync(message).AsTask());

        await Assert.That(responses.Count(response => response == InboxStoreResponse.Inserted)).IsEqualTo(1);
        await Assert.That(responses.Count(response => response == InboxStoreResponse.AlreadyProcess)).IsEqualTo(1);
    }

    [Test]
    public async Task When_Storing_Without_Subscription_Metadata_Should_Throw()
    {
        var message = Fixture.CreateMessage();
        message.Metadata.Remove(MetadataName.Subscription);
        var transaction = await Fixture.BeginTransactionAsync();

        try
        {
            await Assert.That(async () => await Inbox.StoreAsync(message, transaction))
                .Throws<KeyNotFoundException>();
        }
        finally
        {
            await Fixture.DisposeTransaction(transaction);
        }
    }

    [Test]
    public async Task When_Checking_A_Recorded_Message_Should_Return_True()
    {
        var message = Fixture.CreateMessage();
        await Fixture.StoreCommittedAsync(message);
        var transaction = await Fixture.BeginTransactionAsync();

        try
        {
            var exists = await Inbox.ExistsAsync(message, transaction);

            await Assert.That(exists).IsTrue();
        }
        finally
        {
            await Fixture.DisposeTransaction(transaction);
        }
    }

    [Test]
    public async Task When_Checking_An_Unknown_Message_Should_Return_False()
    {
        var transaction = await Fixture.BeginTransactionAsync();

        try
        {
            var exists = await Inbox.ExistsAsync(Fixture.CreateMessage(), transaction);

            await Assert.That(exists).IsFalse();
        }
        finally
        {
            await Fixture.DisposeTransaction(transaction);
        }
    }

    [Test]
    public async Task When_Checking_A_Message_For_Another_Subscription_Should_Return_False()
    {
        var messageId = Guid.NewGuid().ToString();
        await Fixture.StoreCommittedAsync(Fixture.CreateMessage(messageId, "tests.first"));
        var transaction = await Fixture.BeginTransactionAsync();

        try
        {
            var exists = await Inbox.ExistsAsync(Fixture.CreateMessage(messageId, "tests.second"), transaction);

            await Assert.That(exists).IsFalse();
        }
        finally
        {
            await Fixture.DisposeTransaction(transaction);
        }
    }

    [Test]
    public async Task When_Checking_A_Message_Whose_Transaction_Rolled_Back_Should_Return_False()
    {
        var message = Fixture.CreateMessage();
        var first = await Fixture.BeginTransactionAsync();
        await Inbox.StoreAsync(message, first);
        await Fixture.RollbackAsync(first);
        var transaction = await Fixture.BeginTransactionAsync();

        try
        {
            var exists = await Inbox.ExistsAsync(message, transaction);

            await Assert.That(exists).IsFalse();
        }
        finally
        {
            await Fixture.DisposeTransaction(transaction);
        }
    }

    [Test]
    public async Task When_Rolling_Back_Should_Release_The_Dedup_Claim()
    {
        var message = Fixture.CreateMessage();
        var transaction = await Fixture.BeginTransactionAsync();
        await Inbox.StoreAsync(message, transaction);
        await Fixture.RollbackAsync(transaction);

        var redelivered = await Fixture.StoreCommittedAsync(message);

        await Assert.That(redelivered).IsEqualTo(InboxStoreResponse.Inserted);
    }

    [Test]
    public async Task When_Disposing_Without_Commit_Should_Roll_Back()
    {
        var message = Fixture.CreateMessage();
        var transaction = await Fixture.BeginTransactionAsync();
        await Inbox.StoreAsync(message, transaction);
        await Fixture.DisposeTransaction(transaction);

        var redelivered = await Fixture.StoreCommittedAsync(message);

        await Assert.That(redelivered).IsEqualTo(InboxStoreResponse.Inserted);
    }

    [Test]
    public async Task When_Committing_And_Then_Disposing_Should_Keep_The_Claim()
    {
        var message = Fixture.CreateMessage();
        await Fixture.StoreCommittedAsync(message);

        var redelivered = await Fixture.StoreCommittedAsync(message);

        await Assert.That(redelivered).IsEqualTo(InboxStoreResponse.AlreadyProcess);
    }

    [Test]
    public async Task When_Rolling_Back_A_Transaction_Without_Inserts_Should_Not_Release_Foreign_Claims()
    {
        var message = Fixture.CreateMessage();
        await Fixture.StoreCommittedAsync(message);
        var second = await Fixture.BeginTransactionAsync();
        await Fixture.RollbackAsync(second);

        var redelivered = await Fixture.StoreCommittedAsync(message);

        await Assert.That(redelivered).IsEqualTo(InboxStoreResponse.AlreadyProcess);
    }

    [Test]
    public async Task When_Storing_With_A_Foreign_Transaction_Should_Throw()
    {
        await Assert.That(async () => await Inbox.StoreAsync(Fixture.CreateMessage(), new NoTransaction()))
            .Throws<ArgumentException>();
    }

    [Test]
    public async Task When_Checking_Existence_With_A_Foreign_Transaction_Should_Throw()
    {
        await Assert.That(async () => await Inbox.ExistsAsync(Fixture.CreateMessage(), new NoTransaction()))
            .Throws<ArgumentException>();
    }

    [Test]
    public async Task When_Cleaning_With_A_Foreign_Transaction_Should_Throw()
    {
        await Assert.That(async () => await Inbox.CleanupAsync(DateTimeOffset.UtcNow, 100, new NoTransaction()))
            .Throws<ArgumentException>();
    }

    [Test]
    public async Task When_Storing_Is_Cancelled_Should_Throw_OperationCanceledException()
    {
        var transaction = await Fixture.BeginTransactionAsync();
        try
        {
            await Assert.That(async () => await Inbox.StoreAsync(
                    Fixture.CreateMessage(), transaction, new CancellationToken(true)))
                .Throws<OperationCanceledException>();
        }
        finally
        {
            await Fixture.DisposeTransaction(transaction);
        }
    }

    [Test]
    public async Task When_Checking_Existence_Is_Cancelled_Should_Throw_OperationCanceledException()
    {
        var transaction = await Fixture.BeginTransactionAsync();
        try
        {
            await Assert.That(async () => await Inbox.ExistsAsync(
                    Fixture.CreateMessage(), transaction, new CancellationToken(true)))
                .Throws<OperationCanceledException>();
        }
        finally
        {
            await Fixture.DisposeTransaction(transaction);
        }
    }

    [Test]
    public async Task When_Inbox_Cleanup_Is_Cancelled_Should_Throw_OperationCanceledException()
    {
        var transaction = await Fixture.BeginTransactionAsync();
        try
        {
            await Assert.That(async () => await Inbox.CleanupAsync(
                    DateTimeOffset.UtcNow, 100, transaction, new CancellationToken(true)))
                .Throws<OperationCanceledException>();
        }
        finally
        {
            await Fixture.DisposeTransaction(transaction);
        }
    }

    [Test]
    public async Task When_Entries_Are_Older_Than_The_Cutoff_Cleanup_Should_Remove_Only_Them()
    {
        var now = DateTimeOffset.UtcNow;
        var old = Fixture.CreateMessage();
        var recent = Fixture.CreateMessage();
        await Fixture.StoreAtAsync(old, now.AddDays(-2));
        await Fixture.StoreAtAsync(recent, now);
        var cleanup = await Fixture.BeginTransactionAsync();
        await Inbox.CleanupAsync(now.AddDays(-1), 100, cleanup);
        await Fixture.CommitAsync(cleanup);

        var transaction = await Fixture.BeginTransactionAsync();
        try
        {
            var oldResponse = await Inbox.StoreAsync(old, transaction);
            var recentResponse = await Inbox.StoreAsync(recent, transaction);
            await transaction.CommitAsync();

            await Assert.That(oldResponse).IsEqualTo(InboxStoreResponse.Inserted);
            await Assert.That(recentResponse).IsEqualTo(InboxStoreResponse.AlreadyProcess);
        }
        finally
        {
            await Fixture.DisposeTransaction(transaction);
        }
    }

    [Test]
    public async Task When_Cleanup_Exceeds_The_Batch_Size_Should_Remove_At_Most_That_Many()
    {
        var messages = Enumerable.Range(0, 5).Select(_ => Fixture.CreateMessage()).ToArray();
        foreach (var message in messages)
        {
            await Fixture.StoreCommittedAsync(message);
        }

        var cleanup = await Fixture.BeginTransactionAsync();
        await Inbox.CleanupAsync(DateTimeOffset.UtcNow.AddMinutes(1), 2, cleanup);
        await Fixture.CommitAsync(cleanup);
        var transaction = await Fixture.BeginTransactionAsync();

        try
        {
            var responses = new List<InboxStoreResponse>();
            foreach (var message in messages)
            {
                responses.Add(await Inbox.StoreAsync(message, transaction));
            }

            await transaction.CommitAsync();

            await Assert.That(responses.Count(response => response == InboxStoreResponse.Inserted)).IsEqualTo(2);
            await Assert.That(responses.Count(response => response == InboxStoreResponse.AlreadyProcess)).IsEqualTo(3);
        }
        finally
        {
            await Fixture.DisposeTransaction(transaction);
        }
    }
}
