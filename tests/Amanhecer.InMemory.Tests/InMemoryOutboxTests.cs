using System;
using System.Collections.Generic;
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
    public void When_The_Entry_Limit_Is_Invalid_Should_Throw()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new InMemoryOutbox(entryLimit: -2));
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

        await Assert.That(outbox.EntryCount).IsEqualTo(0);

        var secondTransaction = await BeginTransactionAsync(outbox);
        await Assert.That(await outbox.DepositAsync(first, secondTransaction).AsTask())
            .IsEqualTo(OutboxStoreResponse.Inserted);
        await Assert.That(await outbox.DepositAsync(second, secondTransaction).AsTask())
            .IsEqualTo(OutboxStoreResponse.Inserted);
    }

    private static async Task<InMemoryTransaction> BeginTransactionAsync(InMemoryOutbox outbox)
    {
        return (InMemoryTransaction)await outbox.TransactionManager.BeginAsync();
    }
}
