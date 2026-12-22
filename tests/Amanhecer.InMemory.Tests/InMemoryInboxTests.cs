using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Abstractions.Messaging.Transactions;

namespace Amanhecer.InMemory.Tests;

public class InMemoryInboxTests
{
    private static Message CreateMessage(string? subscriptionName = null)
    {
        var message = new Message();
        message.Metadata[MetadataName.Subscription] =
            new InMemorySubscription(subscriptionName ?? $"tests.{Guid.NewGuid():N}", $"tests.{Guid.NewGuid():N}");
        return message;
    }

    [Test]
    public async Task When_Storing_A_Message_For_The_First_Time_Should_Return_Inserted()
    {
        var inbox = new InMemoryInbox();
        var transaction = await BeginTransactionAsync(inbox);

        var response = await inbox.StoreAsync(CreateMessage(), transaction).AsTask();

        await Assert.That(response).IsEqualTo(InboxStoreResponse.Inserted);
    }

    [Test]
    public async Task When_Storing_A_Message_Twice_Should_Return_AlreadyProcess()
    {
        var inbox = new InMemoryInbox();
        var transaction = await BeginTransactionAsync(inbox);
        var message = CreateMessage();

        await inbox.StoreAsync(message, transaction);
        var second = await inbox.StoreAsync(message, transaction).AsTask();

        await Assert.That(second).IsEqualTo(InboxStoreResponse.AlreadyProcess);
    }

    [Test]
    public async Task When_Checking_A_Recorded_Message_Should_Return_True()
    {
        var inbox = new InMemoryInbox();
        var transaction = await BeginTransactionAsync(inbox);
        var message = CreateMessage();

        await inbox.StoreAsync(message, transaction);

        var exists = await inbox.ExistsAsync(message, transaction).AsTask();

        await Assert.That(exists).IsTrue();
    }

    [Test]
    public async Task When_Checking_An_Unknown_Message_Should_Return_False()
    {
        var inbox = new InMemoryInbox();
        var transaction = await BeginTransactionAsync(inbox);

        var exists = await inbox.ExistsAsync(CreateMessage(), transaction).AsTask();

        await Assert.That(exists).IsFalse();
    }

    [Test]
    public async Task When_Checking_A_Message_Whose_Transaction_Rolled_Back_Should_Return_False()
    {
        var inbox = new InMemoryInbox();
        var message = CreateMessage();

        var transaction = await BeginTransactionAsync(inbox);
        await inbox.StoreAsync(message, transaction);
        await transaction.RollbackAsync();

        var exists = await inbox.ExistsAsync(message, await BeginTransactionAsync(inbox)).AsTask();

        await Assert.That(exists).IsFalse();
    }

    [Test]
    public async Task When_Checking_A_Message_For_Another_Subscription_Should_Return_False()
    {
        var inbox = new InMemoryInbox();
        var transaction = await BeginTransactionAsync(inbox);
        var message = new Message();
        message.Metadata[MetadataName.Subscription] = new InMemorySubscription("tests.first", "tests.first");
        await inbox.StoreAsync(message, transaction);

        message.Metadata[MetadataName.Subscription] = new InMemorySubscription("tests.second", "tests.second");
        var exists = await inbox.ExistsAsync(message, transaction).AsTask();

        await Assert.That(exists).IsFalse();
    }

    [Test]
    public async Task When_Storing_The_Same_Message_For_Another_Subscription_Should_Return_Inserted()
    {
        var inbox = new InMemoryInbox();
        var transaction = await BeginTransactionAsync(inbox);
        var message = new Message();
        message.Metadata[MetadataName.Subscription] = new InMemorySubscription("tests.first", "tests.first");
        await inbox.StoreAsync(message, transaction);

        message.Metadata[MetadataName.Subscription] = new InMemorySubscription("tests.second", "tests.second");
        var second = await inbox.StoreAsync(message, transaction).AsTask();

        await Assert.That(second).IsEqualTo(InboxStoreResponse.Inserted);
    }

    [Test]
    public async Task When_Rolling_Back_Should_Release_The_Dedup_Claim()
    {
        var inbox = new InMemoryInbox();
        var transaction = await BeginTransactionAsync(inbox);
        var message = CreateMessage();

        await inbox.StoreAsync(message, transaction);
        await transaction.RollbackAsync();

        var redelivered = await inbox.StoreAsync(message, await BeginTransactionAsync(inbox)).AsTask();

        await Assert.That(redelivered).IsEqualTo(InboxStoreResponse.Inserted);
    }

    [Test]
    public async Task When_Committing_Should_Keep_The_Dedup_Claim()
    {
        var inbox = new InMemoryInbox();
        var transaction = await BeginTransactionAsync(inbox);
        var message = CreateMessage();

        await inbox.StoreAsync(message, transaction);
        await transaction.CommitAsync();

        var redelivered = await inbox.StoreAsync(message, await BeginTransactionAsync(inbox)).AsTask();

        await Assert.That(redelivered).IsEqualTo(InboxStoreResponse.AlreadyProcess);
    }

    [Test]
    public async Task When_Disposing_Without_Commit_Should_Roll_Back()
    {
        var inbox = new InMemoryInbox();
        var transaction = await BeginTransactionAsync(inbox);
        var message = CreateMessage();

        await inbox.StoreAsync(message, transaction);
        await transaction.DisposeAsync();

        var redelivered = await inbox.StoreAsync(message, await BeginTransactionAsync(inbox)).AsTask();

        await Assert.That(redelivered).IsEqualTo(InboxStoreResponse.Inserted);
    }

    [Test]
    public async Task When_Committing_And_Then_Disposing_Should_Keep_The_Claim()
    {
        var inbox = new InMemoryInbox();
        var transaction = await BeginTransactionAsync(inbox);
        var message = CreateMessage();

        await inbox.StoreAsync(message, transaction);
        await transaction.CommitAsync();
        await transaction.DisposeAsync();

        var redelivered = await inbox.StoreAsync(message, await BeginTransactionAsync(inbox)).AsTask();

        await Assert.That(redelivered).IsEqualTo(InboxStoreResponse.AlreadyProcess);
    }

    [Test]
    public async Task When_Two_Stores_Race_The_Same_Message_Exactly_One_Should_Insert()
    {
        var inbox = new InMemoryInbox();
        var message = CreateMessage();
        var transactions = new[] { await BeginTransactionAsync(inbox), await BeginTransactionAsync(inbox) };

        var responses = await Task.WhenAll(
            transactions.Select(transaction => inbox.StoreAsync(message, transaction).AsTask()));

        await Assert.That(responses.Count(response => response == InboxStoreResponse.Inserted)).IsEqualTo(1);
        await Assert.That(responses.Count(response => response == InboxStoreResponse.AlreadyProcess)).IsEqualTo(1);
    }

    [Test]
    public async Task When_Rolling_Back_A_Transaction_Without_Inserts_Should_Not_Release_Foreign_Claims()
    {
        var inbox = new InMemoryInbox();
        var message = CreateMessage();

        var first = await BeginTransactionAsync(inbox);
        await inbox.StoreAsync(message, first);

        var second = await BeginTransactionAsync(inbox);
        await second.RollbackAsync();

        var redelivered = await inbox.StoreAsync(message, await BeginTransactionAsync(inbox)).AsTask();

        await Assert.That(redelivered).IsEqualTo(InboxStoreResponse.AlreadyProcess);
    }

    [Test]
    public async Task When_The_Transaction_Is_Not_From_The_Inbox_Manager_Should_Throw()
    {
        var inbox = new InMemoryInbox();

        await Assert.ThrowsAsync<ArgumentException>(
            () => inbox.StoreAsync(CreateMessage(), new NoTransaction()).AsTask());
    }

    [Test]
    public async Task When_Entries_Are_Older_Than_The_Cutoff_Cleanup_Should_Remove_Only_Them()
    {
        var clock = new MutableTimeProvider();
        var inbox = new InMemoryInbox(timeProvider: clock);
        var transaction = await BeginTransactionAsync(inbox);

        clock.Now = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var old = CreateMessage();
        await inbox.StoreAsync(old, transaction);

        clock.Now = new DateTimeOffset(2026, 1, 3, 0, 0, 0, TimeSpan.Zero);
        var recent = CreateMessage();
        await inbox.StoreAsync(recent, transaction);

        await inbox.CleanupAsync(
            new DateTimeOffset(2026, 1, 2, 0, 0, 0, TimeSpan.Zero), 100, transaction);

        var secondTransaction = await BeginTransactionAsync(inbox);
        await Assert.That(await inbox.StoreAsync(old, secondTransaction).AsTask())
            .IsEqualTo(InboxStoreResponse.Inserted);
        await Assert.That(await inbox.StoreAsync(recent, secondTransaction).AsTask())
            .IsEqualTo(InboxStoreResponse.AlreadyProcess);
    }

    [Test]
    public async Task When_Cleanup_Exceeds_The_Batch_Size_Should_Remove_At_Most_That_Many()
    {
        var inbox = new InMemoryInbox();
        var transaction = await BeginTransactionAsync(inbox);
        var messages = Enumerable.Range(0, 5).Select(_ => CreateMessage()).ToArray();

        foreach (var message in messages)
        {
            await inbox.StoreAsync(message, transaction);
        }

        await inbox.CleanupAsync(DateTimeOffset.UtcNow.AddSeconds(1), 2, transaction);

        await Assert.That(inbox.EntryCount).IsEqualTo(3);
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
    public async Task When_The_Entry_Limit_Is_Invalid_Should_Throw()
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

        // The second entry is released by the rollback; the first is not resurrected —
        // compaction had already removed it, and the rollback's removal of it is a no-op.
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

    private sealed class MutableTimeProvider : TimeProvider
    {
        public DateTimeOffset Now { get; set; } = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

        public override DateTimeOffset GetUtcNow() => Now;
    }

    private static async Task<InMemoryTransaction> BeginTransactionAsync(InMemoryInbox inbox)
    {
        return (InMemoryTransaction)await inbox.TransactionManager.BeginAsync();
    }

    private class NoTransaction : ITransaction
    {
        public ValueTask CommitAsync(CancellationToken cancellationToken = default) => new();

        public ValueTask RollbackAsync(CancellationToken cancellationToken = default) => new();
    }
}
