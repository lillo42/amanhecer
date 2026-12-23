using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Messaging.Base.Tests.Stores;
using Amanhecer.MySql.Inbox;

namespace Amanhecer.MySql.Tests.Inbox;

[InheritsTests]
public sealed class MySqlSimpleInboxTests : InboxTests<AmanhecerMySqlInbox>
{
    protected override async ValueTask<InboxTestFixture<AmanhecerMySqlInbox>> CreateFixtureAsync() =>
        await MySqlInboxFixture.CreateAsync(InboxMode.Simple);
}

[InheritsTests]
public sealed class MySqlFullInboxTests : InboxTests<AmanhecerMySqlInbox>
{
    protected override async ValueTask<InboxTestFixture<AmanhecerMySqlInbox>> CreateFixtureAsync() =>
        await MySqlInboxFixture.CreateAsync(InboxMode.Full);
}
