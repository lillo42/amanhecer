using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Messaging.Base.Tests.Stores;
using Amanhecer.SqlServer.Inbox;

namespace Amanhecer.SqlServer.Tests.Inbox;

[InheritsTests]
public sealed class SqlServerSimpleInboxTests : InboxTests<AmanhecerSqlServerInbox>
{
    protected override async ValueTask<InboxTestFixture<AmanhecerSqlServerInbox>> CreateFixtureAsync() =>
        await SqlServerInboxFixture.CreateAsync(InboxMode.Simple);
}

[InheritsTests]
public sealed class SqlServerFullInboxTests : InboxTests<AmanhecerSqlServerInbox>
{
    protected override async ValueTask<InboxTestFixture<AmanhecerSqlServerInbox>> CreateFixtureAsync() =>
        await SqlServerInboxFixture.CreateAsync(InboxMode.Full);
}
