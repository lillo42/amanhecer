using System;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Messaging.Base.Tests.Stores;

namespace Amanhecer.InMemory.Tests;

internal sealed class InMemoryOutboxFixture : OutboxTestFixture<InMemoryOutbox>
{
    private readonly MutableTimeProvider _clock;

    private InMemoryOutboxFixture(InMemoryOutbox outbox, MutableTimeProvider clock) : base(outbox)
    {
        _clock = clock;
    }

    public static ValueTask<OutboxTestFixture<InMemoryOutbox>> CreateAsync()
    {
        var clock = new MutableTimeProvider();
        return ValueTask.FromResult<OutboxTestFixture<InMemoryOutbox>>(
            new InMemoryOutboxFixture(new InMemoryOutbox(timeProvider: clock), clock));
    }

    public override async ValueTask DepositAtAsync(Message message, DateTimeOffset depositedAt)
    {
        _clock.Now = depositedAt;
        await DepositCommittedAsync(message);
    }

    public override ValueTask<int> CountEntriesAsync()
    {
        return ValueTask.FromResult(Store.EntryCount);
    }

    public override ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
