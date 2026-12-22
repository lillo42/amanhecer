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

        await Assert.That(inbox.EntryCount).IsEqualTo(20);
    }

    [Test]
    public void When_The_Entry_Limit_Is_Invalid_Should_Throw()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new InMemoryInbox(entryLimit: -2));
    }

    [Test]
    public async Task When_A_Compacted_Entry_Is_Rolled_Back_Should_Not_Throw()
    {
        var clock = new MutableTimeProvider();
        var inbox = new InMemoryInbox(entryLimit: 1, timeProvider: clock);
        var transaction = await BeginTransactionAsync(inbox);

        clock.Now = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var first = CreateMessage();
        await inbox.StoreAsync(first, transaction);

        clock.Now = new DateTimeOffset(2026, 1, 2, 0, 0, 0, TimeSpan.Zero);
        var second = CreateMessage();
        await inbox.StoreAsync(second, transaction);

        await Assert.That(inbox.EntryCount).IsEqualTo(1);

        await transaction.RollbackAsync();

        await Assert.That(inbox.EntryCount).IsEqualTo(0);

        var secondTransaction = await BeginTransactionAsync(inbox);
        await Assert.That(await inbox.StoreAsync(first, secondTransaction).AsTask())
            .IsEqualTo(InboxStoreResponse.Inserted);
        await Assert.That(await inbox.StoreAsync(second, secondTransaction).AsTask())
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

    private static async Task<InMemoryTransaction> BeginTransactionAsync(InMemoryInbox inbox)
    {
        return (InMemoryTransaction)await inbox.TransactionManager.BeginAsync();
    }
}
