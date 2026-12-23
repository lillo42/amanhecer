using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Abstractions.Messaging.Transactions;
using Amanhecer.Messaging.Base.Tests.Stores;

namespace Amanhecer.InMemory.Tests;

[InheritsTests]
public class InMemoryInboxTests : InboxTests<InMemoryInbox>
{
    protected override ValueTask<InboxTestFixture<InMemoryInbox>> CreateFixtureAsync()
    {
        return InMemoryInboxFixture.CreateAsync();
    }

    private static Message CreateMessage(string? subscriptionName = null)
    {
        var message = new Message();
        message.Metadata[MetadataName.Subscription] =
            new InMemorySubscription(subscriptionName ?? $"tests.{Guid.NewGuid():N}", $"tests.{Guid.NewGuid():N}");
        return message;
    }

    [Test]
    public async Task When_The_Entry_Limit_Is_Exceeded_Compaction_Should_Remove_The_Oldest()
    {
        var clock = new MutableTimeProvider();
        var inbox = new InMemoryInbox(entryLimit: 4, timeProvider: clock);
        var transaction = await BeginTransactionAsync(inbox);

        var stored = new List<Message>();
        for (var i = 0; i < 5; i++)
        {
            clock.Now = new DateTimeOffset(2026, 1, 1, 0, 0, i, TimeSpan.Zero);
            var message = CreateMessage();
            stored.Add(message);
            await inbox.StoreAsync(message, transaction);
        }

        await transaction.CommitAsync();
        await Assert.That(inbox.EntryCount).IsEqualTo(4);

        var secondTransaction = await BeginTransactionAsync(inbox);
        await Assert.That(await inbox.StoreAsync(stored[0], secondTransaction).AsTask())
            .IsEqualTo(InboxStoreResponse.Inserted);
        await Assert.That(await inbox.StoreAsync(stored[4], secondTransaction).AsTask())
            .IsEqualTo(InboxStoreResponse.AlreadyProcess);
    }

    [Test]
    public async Task When_The_Entry_Limit_Is_Disabled_Should_Never_Compact()
    {
        var inbox = new InMemoryInbox();
        var transaction = await BeginTransactionAsync(inbox);

        for (var i = 0; i < 20; i++)
        {
            await inbox.StoreAsync(CreateMessage(), transaction);
        }

        await transaction.CommitAsync();
        await Assert.That(inbox.EntryCount).IsEqualTo(20);
    }

    [Test]
    public void When_The_Entry_Limit_Is_Invalid_Should_Throw()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new InMemoryInbox(entryLimit: -2));
    }

    [Test]
    public async Task When_A_Staged_Entry_Is_Rolled_Back_Should_Preserve_Committed_Entries()
    {
        var inbox = new InMemoryInbox(entryLimit: 1);
        var first = CreateMessage();
        var second = CreateMessage();
        var firstTransaction = await BeginTransactionAsync(inbox);
        await inbox.StoreAsync(first, firstTransaction);
        await firstTransaction.CommitAsync();
        var secondTransaction = await BeginTransactionAsync(inbox);
        await inbox.StoreAsync(second, secondTransaction);

        await secondTransaction.RollbackAsync();

        await Assert.That(inbox.EntryCount).IsEqualTo(1);
        var thirdTransaction = await BeginTransactionAsync(inbox);
        await Assert.That(await inbox.StoreAsync(second, thirdTransaction).AsTask())
            .IsEqualTo(InboxStoreResponse.Inserted);
    }

    [Test]
    public async Task When_The_Same_Message_Comes_From_Another_Gateway_Should_Return_Inserted()
    {
        var first = new InMemoryInbox("orders-rabbit");
        var second = new InMemoryInbox("orders-kafka");
        var message = new Message();
        message.Metadata[MetadataName.Subscription] = new InMemorySubscription("tests.orders", "tests.orders");

        var firstTransaction = await BeginTransactionAsync(first);
        var secondTransaction = await BeginTransactionAsync(second);

        await Assert.That(await first.StoreAsync(message, firstTransaction).AsTask())
            .IsEqualTo(InboxStoreResponse.Inserted);
        await Assert.That(await second.StoreAsync(message, secondTransaction).AsTask())
            .IsEqualTo(InboxStoreResponse.Inserted);
        await Assert.That(await first.StoreAsync(message, firstTransaction).AsTask())
            .IsEqualTo(InboxStoreResponse.AlreadyProcess);
    }

    [Test]
    public async Task When_A_Competing_Transaction_Waits_For_Commit_Should_Report_A_Duplicate()
    {
        var inbox = new InMemoryInbox();
        var message = CreateMessage("tests.shared");
        var first = await BeginTransactionAsync(inbox);
        await inbox.StoreAsync(message, first);
        var second = await BeginTransactionAsync(inbox);

        await Assert.That(await inbox.ExistsAsync(message, second)).IsFalse();
        var waiting = inbox.StoreAsync(message, second).AsTask();

        await Assert.That(waiting.IsCompleted).IsFalse();
        await first.CommitAsync();
        await Assert.That(await waiting).IsEqualTo(InboxStoreResponse.AlreadyProcess);
        await Assert.That(inbox.EntryCount).IsEqualTo(1);
    }

    [Test]
    public async Task When_A_Competing_Transaction_Waits_For_Rollback_Should_Acquire_The_Key()
    {
        var inbox = new InMemoryInbox();
        var message = CreateMessage("tests.shared");
        var first = await BeginTransactionAsync(inbox);
        await inbox.StoreAsync(message, first);
        var second = await BeginTransactionAsync(inbox);
        var waiting = inbox.StoreAsync(message, second).AsTask();

        await Assert.That(waiting.IsCompleted).IsFalse();
        await first.RollbackAsync();
        await Assert.That(await waiting).IsEqualTo(InboxStoreResponse.Inserted);
        await Assert.That(inbox.EntryCount).IsEqualTo(0);
        await second.CommitAsync();
        await Assert.That(inbox.EntryCount).IsEqualTo(1);
    }

    private static async Task<InMemoryTransaction> BeginTransactionAsync(InMemoryInbox inbox)
    {
        return (InMemoryTransaction)await inbox.TransactionManager.BeginAsync();
    }
}
