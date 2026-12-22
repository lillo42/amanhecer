using System;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Messaging.Base.Tests.Stores;

namespace Amanhecer.InMemory.Tests;

internal sealed class InMemoryInboxFixture : InboxTestFixture<InMemoryInbox>
{
    private readonly MutableTimeProvider _clock;

    private InMemoryInboxFixture(InMemoryInbox inbox, MutableTimeProvider clock) : base(inbox)
    {
        _clock = clock;
    }

    public static ValueTask<InboxTestFixture<InMemoryInbox>> CreateAsync()
    {
        var clock = new MutableTimeProvider();
        return ValueTask.FromResult<InboxTestFixture<InMemoryInbox>>(
            new InMemoryInboxFixture(new InMemoryInbox(timeProvider: clock), clock));
    }

    public override async ValueTask StoreAtAsync(Message message, DateTimeOffset storedAt)
    {
        _clock.Now = storedAt;
        await StoreCommittedAsync(message);
    }

    public override ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
