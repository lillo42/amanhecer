using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Db2.Inbox;
using Amanhecer.Messaging.Base.Tests.Stores;

namespace Amanhecer.Db2.Tests.Inbox;

[InheritsTests]
public sealed class Db2SimpleInboxTests : InboxTests<AmanhecerDb2Inbox>
{
    protected override async ValueTask<InboxTestFixture<AmanhecerDb2Inbox>> CreateFixtureAsync() =>
        await Db2InboxFixture.CreateAsync(InboxMode.Simple);
}

[InheritsTests]
public sealed class Db2FullInboxTests : InboxTests<AmanhecerDb2Inbox>
{
    protected override async ValueTask<InboxTestFixture<AmanhecerDb2Inbox>> CreateFixtureAsync() =>
        await Db2InboxFixture.CreateAsync(InboxMode.Full);
}
