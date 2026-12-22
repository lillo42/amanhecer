using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Abstractions.Messaging.Transactions;

namespace Amanhecer.InMemory.Tests;

public class InMemoryOutboxTests
{
    private static Message CreateMessage(string? publicationName = null)
    {
        var message = new Message();
        message.Metadata[MetadataName.Publication] = new InMemoryPublication
        {
            Name = publicationName ?? $"tests.{Guid.NewGuid():N}",
            RoutingKey = publicationName ?? $"tests.{Guid.NewGuid():N}"
        };
        return message;
    }

    [Test]
    public async Task When_Depositing_A_Message_For_The_First_Time_Should_Return_Inserted()
    {
        var outbox = new InMemoryOutbox();
        var transaction = await BeginTransactionAsync(outbox);

        var response = await outbox.DepositAsync(CreateMessage(), transaction).AsTask();

        await Assert.That(response).IsEqualTo(OutboxStoreResponse.Inserted);
    }

    [Test]
    public async Task When_Depositing_A_Message_Twice_Should_Return_AlreadyInserted()
    {
        var outbox = new InMemoryOutbox();
        var transaction = await BeginTransactionAsync(outbox);
        var message = CreateMessage();

        await outbox.DepositAsync(message, transaction);
        var second = await outbox.DepositAsync(message, transaction).AsTask();

        await Assert.That(second).IsEqualTo(OutboxStoreResponse.AlreadyInserted);
    }

    [Test]
    public async Task When_Depositing_The_Same_Message_For_Another_Publication_Should_Return_Inserted()
    {
        var outbox = new InMemoryOutbox();
        var transaction = await BeginTransactionAsync(outbox);
        var message = new Message();
        message.Metadata[MetadataName.Publication] = new InMemoryPublication { Name = "tests.first", RoutingKey = "tests.first" };
        await outbox.DepositAsync(message, transaction);

        message.Metadata[MetadataName.Publication] = new InMemoryPublication { Name = "tests.second", RoutingKey = "tests.second" };
        var second = await outbox.DepositAsync(message, transaction).AsTask();

        await Assert.That(second).IsEqualTo(OutboxStoreResponse.Inserted);
    }

    [Test]
    public async Task When_The_Same_Message_Comes_From_Another_Gateway_Should_Return_Inserted()
    {
        var first = new InMemoryOutbox("orders-rabbit");
        var second = new InMemoryOutbox("orders-kafka");
        var message = CreateMessage("tests.orders");

        var firstTransaction = await BeginTransactionAsync(first);
        var secondTransaction = await BeginTransactionAsync(second);

        await Assert.That(await first.DepositAsync(message, firstTransaction).AsTask())
            .IsEqualTo(OutboxStoreResponse.Inserted);
        await Assert.That(await second.DepositAsync(message, secondTransaction).AsTask())
            .IsEqualTo(OutboxStoreResponse.Inserted);
        await Assert.That(await first.DepositAsync(message, firstTransaction).AsTask())
            .IsEqualTo(OutboxStoreResponse.AlreadyInserted);
    }

    [Test]
    public async Task When_Rolling_Back_Should_Release_The_Dedup_Claim()
    {
        var outbox = new InMemoryOutbox();
        var transaction = await BeginTransactionAsync(outbox);
        var message = CreateMessage();

        await outbox.DepositAsync(message, transaction);
        await transaction.RollbackAsync();

        var redeposited = await outbox.DepositAsync(message, await BeginTransactionAsync(outbox)).AsTask();

        await Assert.That(redeposited).IsEqualTo(OutboxStoreResponse.Inserted);
    }

    [Test]
    public async Task When_Committing_Should_Keep_The_Dedup_Claim()
    {
        var outbox = new InMemoryOutbox();
        var transaction = await BeginTransactionAsync(outbox);
        var message = CreateMessage();

        await outbox.DepositAsync(message, transaction);
        await transaction.CommitAsync();

        var redeposited = await outbox.DepositAsync(message, await BeginTransactionAsync(outbox)).AsTask();

        await Assert.That(redeposited).IsEqualTo(OutboxStoreResponse.AlreadyInserted);
    }

    [Test]
    public async Task When_Disposing_Without_Commit_Should_Roll_Back()
    {
        var outbox = new InMemoryOutbox();
        var transaction = await BeginTransactionAsync(outbox);
        var message = CreateMessage();

        await outbox.DepositAsync(message, transaction);
        await transaction.DisposeAsync();

        var redeposited = await outbox.DepositAsync(message, await BeginTransactionAsync(outbox)).AsTask();

        await Assert.That(redeposited).IsEqualTo(OutboxStoreResponse.Inserted);
    }

    [Test]
    public async Task When_Committing_And_Then_Disposing_Should_Keep_The_Claim()
    {
        var outbox = new InMemoryOutbox();
        var transaction = await BeginTransactionAsync(outbox);
        var message = CreateMessage();

        await outbox.DepositAsync(message, transaction);
        await transaction.CommitAsync();
        await transaction.DisposeAsync();

        var redeposited = await outbox.DepositAsync(message, await BeginTransactionAsync(outbox)).AsTask();

        await Assert.That(redeposited).IsEqualTo(OutboxStoreResponse.AlreadyInserted);
    }

    [Test]
    public async Task When_Two_Deposits_Race_The_Same_Message_Exactly_One_Should_Insert()
    {
        var outbox = new InMemoryOutbox();
        var message = CreateMessage();
        var transactions = new[] { await BeginTransactionAsync(outbox), await BeginTransactionAsync(outbox) };

        var responses = await Task.WhenAll(
            transactions.Select(transaction => outbox.DepositAsync(message, transaction).AsTask()));

        await Assert.That(responses.Count(response => response == OutboxStoreResponse.Inserted)).IsEqualTo(1);
        await Assert.That(responses.Count(response => response == OutboxStoreResponse.AlreadyInserted)).IsEqualTo(1);
    }

    [Test]
    public async Task When_Rolling_Back_A_Transaction_Without_Inserts_Should_Not_Release_Foreign_Claims()
    {
        var outbox = new InMemoryOutbox();
        var message = CreateMessage();

        var first = await BeginTransactionAsync(outbox);
        await outbox.DepositAsync(message, first);

        var second = await BeginTransactionAsync(outbox);
        await second.RollbackAsync();

        var redeposited = await outbox.DepositAsync(message, await BeginTransactionAsync(outbox)).AsTask();

        await Assert.That(redeposited).IsEqualTo(OutboxStoreResponse.AlreadyInserted);
    }

    [Test]
    public async Task When_The_Transaction_Is_Not_From_The_Outbox_Manager_Should_Throw()
    {
        var outbox = new InMemoryOutbox();

        await Assert.ThrowsAsync<ArgumentException>(
            () => outbox.DepositAsync(CreateMessage(), new NoTransaction()).AsTask());
    }

    [Test]
    public async Task When_Loading_Pending_Messages_Should_Return_The_Deposited_Ones()
    {
        var outbox = new InMemoryOutbox();
        var transaction = await BeginTransactionAsync(outbox);
        var first = CreateMessage();
        var second = CreateMessage();
        await outbox.DepositAsync(first, transaction);
        await outbox.DepositAsync(second, transaction);

        var messages = (await outbox
            .GetMessagesToBePublishAsync(DateTimeOffset.UtcNow.AddMinutes(1), 100)
            .AsTask()).ToList();

        await Assert.That(messages.Count).IsEqualTo(2);
        await Assert.That(messages.Any(message => message.Id == first.Id)).IsTrue();
        await Assert.That(messages.Any(message => message.Id == second.Id)).IsTrue();
    }

    [Test]
    public async Task When_Loading_More_Than_The_Batch_Size_Should_Return_At_Most_That_Many()
    {
        var outbox = new InMemoryOutbox();
        var transaction = await BeginTransactionAsync(outbox);

        for (var i = 0; i < 5; i++)
        {
            await outbox.DepositAsync(CreateMessage(), transaction);
        }

        var messages = (await outbox
            .GetMessagesToBePublishAsync(DateTimeOffset.UtcNow.AddMinutes(1), 2)
            .AsTask()).ToList();

        await Assert.That(messages.Count).IsEqualTo(2);
    }

    [Test]
    public async Task When_Messages_Are_Already_Claimed_Should_Not_Return_Them_Again()
    {
        var outbox = new InMemoryOutbox();
        var transaction = await BeginTransactionAsync(outbox);
        await outbox.DepositAsync(CreateMessage(), transaction);

        var visibleUntil = DateTimeOffset.UtcNow.AddMinutes(1);
        var first = (await outbox.GetMessagesToBePublishAsync(visibleUntil, 100).AsTask()).ToList();
        var second = (await outbox.GetMessagesToBePublishAsync(visibleUntil, 100).AsTask()).ToList();

        await Assert.That(first.Count).IsEqualTo(1);
        await Assert.That(second.Count).IsEqualTo(0);
    }

    [Test]
    public async Task When_The_Claim_Lapses_Should_Return_The_Message_Again()
    {
        var clock = new MutableTimeProvider();
        var outbox = new InMemoryOutbox(timeProvider: clock);
        var transaction = await BeginTransactionAsync(outbox);
        var message = CreateMessage();
        await outbox.DepositAsync(message, transaction);

        var first = (await outbox
            .GetMessagesToBePublishAsync(clock.Now.AddMinutes(1), 100).AsTask()).ToList();
        clock.Now = clock.Now.AddMinutes(2);
        var second = (await outbox
            .GetMessagesToBePublishAsync(clock.Now.AddMinutes(1), 100).AsTask()).ToList();

        await Assert.That(first.Count).IsEqualTo(1);
        await Assert.That(second.Count).IsEqualTo(1);
        await Assert.That(second[0].Id).IsEqualTo(message.Id);
    }

    [Test]
    public async Task When_Marking_A_Message_As_Published_Should_Not_Return_It_Again()
    {
        var outbox = new InMemoryOutbox();
        var transaction = await BeginTransactionAsync(outbox);
        var message = CreateMessage();
        await outbox.DepositAsync(message, transaction);

        await outbox.MarkAsPublishedAsync(message.Id);
        var messages = (await outbox
            .GetMessagesToBePublishAsync(DateTimeOffset.UtcNow.AddMinutes(1), 100)
            .AsTask()).ToList();

        await Assert.That(messages.Count).IsEqualTo(0);
    }

    [Test]
    public async Task When_A_Published_Message_Is_Deposited_Again_Should_Return_Inserted()
    {
        var outbox = new InMemoryOutbox();
        var transaction = await BeginTransactionAsync(outbox);
        var message = CreateMessage();
        await outbox.DepositAsync(message, transaction);

        await outbox.MarkAsPublishedAsync(message.Id);
        var redeposited = await outbox.DepositAsync(message, await BeginTransactionAsync(outbox)).AsTask();

        await Assert.That(redeposited).IsEqualTo(OutboxStoreResponse.Inserted);
    }

    [Test]
    public async Task When_Entries_Are_Older_Than_The_Cutoff_Cleanup_Should_Remove_Only_Them()
    {
        var clock = new MutableTimeProvider();
        var outbox = new InMemoryOutbox(timeProvider: clock);
        var transaction = await BeginTransactionAsync(outbox);

        clock.Now = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var old = CreateMessage();
        await outbox.DepositAsync(old, transaction);

        clock.Now = new DateTimeOffset(2026, 1, 3, 0, 0, 0, TimeSpan.Zero);
        var recent = CreateMessage();
        await outbox.DepositAsync(recent, transaction);

        await outbox.CleanupAsync(
            new DateTimeOffset(2026, 1, 2, 0, 0, 0, TimeSpan.Zero), 100, transaction);

        var secondTransaction = await BeginTransactionAsync(outbox);
        await Assert.That(await outbox.DepositAsync(old, secondTransaction).AsTask())
            .IsEqualTo(OutboxStoreResponse.Inserted);
        await Assert.That(await outbox.DepositAsync(recent, secondTransaction).AsTask())
            .IsEqualTo(OutboxStoreResponse.AlreadyInserted);
    }

    [Test]
    public async Task When_Cleanup_Exceeds_The_Batch_Size_Should_Remove_At_Most_That_Many()
    {
        var outbox = new InMemoryOutbox();
        var transaction = await BeginTransactionAsync(outbox);
        var messages = Enumerable.Range(0, 5).Select(_ => CreateMessage()).ToArray();

        foreach (var message in messages)
        {
            await outbox.DepositAsync(message, transaction);
        }

        await outbox.CleanupAsync(DateTimeOffset.UtcNow.AddSeconds(1), 2, transaction);

        await Assert.That(outbox.EntryCount).IsEqualTo(3);
    }

    [Test]
    public async Task When_The_Entry_Limit_Is_Exceeded_Compaction_Should_Remove_The_Oldest()
    {
        var clock = new MutableTimeProvider();
        var outbox = new InMemoryOutbox(entryLimit: 4, timeProvider: clock);
        var transaction = await BeginTransactionAsync(outbox);

        var deposited = new List<Message>();
        for (var i = 0; i < 5; i++)
        {
            clock.Now = new DateTimeOffset(2026, 1, 1, 0, 0, i, TimeSpan.Zero);
            var message = CreateMessage();
            deposited.Add(message);
            await outbox.DepositAsync(message, transaction);
        }

        await Assert.That(outbox.EntryCount).IsEqualTo(4);

        var secondTransaction = await BeginTransactionAsync(outbox);
        await Assert.That(await outbox.DepositAsync(deposited[0], secondTransaction).AsTask())
            .IsEqualTo(OutboxStoreResponse.Inserted);
        await Assert.That(await outbox.DepositAsync(deposited[4], secondTransaction).AsTask())
            .IsEqualTo(OutboxStoreResponse.AlreadyInserted);
    }

    [Test]
    public async Task When_The_Entry_Limit_Is_Disabled_Should_Never_Compact()
    {
        var outbox = new InMemoryOutbox();
        var transaction = await BeginTransactionAsync(outbox);

        for (var i = 0; i < 20; i++)
        {
            await outbox.DepositAsync(CreateMessage(), transaction);
        }

        await Assert.That(outbox.EntryCount).IsEqualTo(20);
    }

    [Test]
    public async Task When_The_Entry_Limit_Is_Invalid_Should_Throw()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new InMemoryOutbox(entryLimit: -2));
    }

    [Test]
    public async Task When_Cleaning_With_A_Transaction_From_Another_Manager_Should_Throw()
    {
        var outbox = new InMemoryOutbox();

        await Assert.ThrowsAsync<ArgumentException>(
            () => outbox.CleanupAsync(DateTimeOffset.UtcNow.AddSeconds(1), 100, new NoTransaction()).AsTask());
    }

    [Test]
    public async Task When_Marking_An_Unknown_Message_As_Published_Should_Not_Throw()
    {
        var outbox = new InMemoryOutbox();

        await outbox.MarkAsPublishedAsync("unknown-message-id");

        await Assert.That(outbox.EntryCount).IsEqualTo(0);
    }

    [Test]
    public async Task When_A_Compacted_Entry_Is_Rolled_Back_Should_Not_Throw()
    {
        var clock = new MutableTimeProvider();
        var outbox = new InMemoryOutbox(entryLimit: 1, timeProvider: clock);
        var transaction = await BeginTransactionAsync(outbox);

        clock.Now = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var first = CreateMessage();
        await outbox.DepositAsync(first, transaction);

        clock.Now = new DateTimeOffset(2026, 1, 2, 0, 0, 0, TimeSpan.Zero);
        var second = CreateMessage();
        await outbox.DepositAsync(second, transaction);

        await Assert.That(outbox.EntryCount).IsEqualTo(1);

        await transaction.RollbackAsync();

        // The second entry is released by the rollback; the first is not resurrected —
        // compaction had already removed it, and the rollback's removal of it is a no-op.
        await Assert.That(outbox.EntryCount).IsEqualTo(0);

        var secondTransaction = await BeginTransactionAsync(outbox);
        await Assert.That(await outbox.DepositAsync(first, secondTransaction).AsTask())
            .IsEqualTo(OutboxStoreResponse.Inserted);
        await Assert.That(await outbox.DepositAsync(second, secondTransaction).AsTask())
            .IsEqualTo(OutboxStoreResponse.Inserted);
    }

    [Test]
    public async Task When_Loading_A_Message_Deposited_Under_A_Rolled_Back_Transaction_Should_Not_Return_It()
    {
        var outbox = new InMemoryOutbox();
        var message = CreateMessage();

        var transaction = await BeginTransactionAsync(outbox);
        await outbox.DepositAsync(message, transaction);
        await transaction.RollbackAsync();

        var messages = (await outbox
            .GetMessagesToBePublishAsync(DateTimeOffset.UtcNow.AddMinutes(1), 100)
            .AsTask()).ToList();

        await Assert.That(messages.Count).IsEqualTo(0);
    }

    private sealed class MutableTimeProvider : TimeProvider
    {
        public DateTimeOffset Now { get; set; } = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

        public override DateTimeOffset GetUtcNow() => Now;
    }

    private static async Task<InMemoryTransaction> BeginTransactionAsync(InMemoryOutbox outbox)
    {
        return (InMemoryTransaction)await outbox.TransactionManager.BeginAsync();
    }

    private class NoTransaction : ITransaction
    {
        public ValueTask CommitAsync(CancellationToken cancellationToken = default) => new();

        public ValueTask RollbackAsync(CancellationToken cancellationToken = default) => new();
    }
}
