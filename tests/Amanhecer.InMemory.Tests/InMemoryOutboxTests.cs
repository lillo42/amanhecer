using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Messaging.Base.Tests.Stores;

namespace Amanhecer.InMemory.Tests;

[InheritsTests]
public class InMemoryOutboxTests : OutboxTests<InMemoryOutbox>
{
    protected override ValueTask<OutboxTestFixture<InMemoryOutbox>> CreateFixtureAsync()
    {
        return InMemoryOutboxFixture.CreateAsync();
    }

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

        await transaction.CommitAsync();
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

        await transaction.CommitAsync();
        await Assert.That(outbox.EntryCount).IsEqualTo(20);
    }

    [Test]
    public void When_The_Entry_Limit_Is_Invalid_Should_Throw()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new InMemoryOutbox(entryLimit: -2));
    }

    [Test]
    public async Task When_A_Staged_Entry_Is_Rolled_Back_Should_Preserve_Committed_Entries()
    {
        var outbox = new InMemoryOutbox(entryLimit: 1);
        var first = CreateMessage();
        var second = CreateMessage();
        var firstTransaction = await BeginTransactionAsync(outbox);
        await outbox.DepositAsync(first, firstTransaction);
        await firstTransaction.CommitAsync();
        var secondTransaction = await BeginTransactionAsync(outbox);
        await outbox.DepositAsync(second, secondTransaction);

        await secondTransaction.RollbackAsync();

        await Assert.That(outbox.EntryCount).IsEqualTo(1);
        var thirdTransaction = await BeginTransactionAsync(outbox);
        await Assert.That(await outbox.DepositAsync(second, thirdTransaction).AsTask())
            .IsEqualTo(OutboxStoreResponse.Inserted);
    }

    [Test]
    public async Task When_An_Entry_Is_Uncommitted_Should_Not_Be_Claimable()
    {
        var outbox = new InMemoryOutbox();
        var transaction = await BeginTransactionAsync(outbox);
        await outbox.DepositAsync(CreateMessage("tests.orders"), transaction);

        var beforeCommit = await outbox.GetMessagesToBePublishAsync(
            DateTimeOffset.UtcNow, DateTimeOffset.UtcNow.AddMinutes(1), 10);

        await Assert.That(beforeCommit).IsEmpty();
        await Assert.That(outbox.EntryCount).IsEqualTo(0);
        await transaction.CommitAsync();
        var afterCommit = await outbox.GetMessagesToBePublishAsync(
            DateTimeOffset.UtcNow, DateTimeOffset.UtcNow.AddMinutes(1), 10);
        await Assert.That(afterCommit.Single().RoutingKey).IsEqualTo("tests.orders");
    }

    [Test]
    public async Task When_A_Competing_Deposit_Waits_For_Commit_Should_Report_A_Duplicate()
    {
        var outbox = new InMemoryOutbox();
        var message = CreateMessage("tests.orders");
        var first = await BeginTransactionAsync(outbox);
        await outbox.DepositAsync(message, first);
        var second = await BeginTransactionAsync(outbox);
        var waiting = outbox.DepositAsync(message, second).AsTask();

        await Assert.That(waiting.IsCompleted).IsFalse();
        await first.CommitAsync();
        await Assert.That(await waiting).IsEqualTo(OutboxStoreResponse.AlreadyInserted);
        await Assert.That(outbox.EntryCount).IsEqualTo(1);
    }

    [Test]
    public async Task When_A_Competing_Deposit_Waits_For_Rollback_Should_Acquire_The_Key()
    {
        var outbox = new InMemoryOutbox();
        var message = CreateMessage("tests.orders");
        var first = await BeginTransactionAsync(outbox);
        await outbox.DepositAsync(message, first);
        var second = await BeginTransactionAsync(outbox);
        var waiting = outbox.DepositAsync(message, second).AsTask();

        await Assert.That(waiting.IsCompleted).IsFalse();
        await first.RollbackAsync();
        await Assert.That(await waiting).IsEqualTo(OutboxStoreResponse.Inserted);
        await Assert.That(outbox.EntryCount).IsEqualTo(0);
        await second.CommitAsync();
        await Assert.That(outbox.EntryCount).IsEqualTo(1);
    }

    private static async Task<InMemoryTransaction> BeginTransactionAsync(InMemoryOutbox outbox)
    {
        return (InMemoryTransaction)await outbox.TransactionManager.BeginAsync();
    }
}
