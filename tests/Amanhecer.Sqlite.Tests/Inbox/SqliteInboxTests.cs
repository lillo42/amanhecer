using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Messaging.Base.Tests.Stores;
using Amanhecer.Sqlite.Inbox;

namespace Amanhecer.Sqlite.Tests.Inbox;

[InheritsTests]
public sealed class SqliteSimpleInboxTests : InboxTests<AmanhecerSqliteInbox>
{
    protected override async ValueTask<InboxTestFixture<AmanhecerSqliteInbox>> CreateFixtureAsync() =>
        await SqliteInboxFixture.CreateAsync(InboxMode.Simple);
}

[InheritsTests]
public sealed class SqliteFullInboxTests : InboxTests<AmanhecerSqliteInbox>
{
    protected override async ValueTask<InboxTestFixture<AmanhecerSqliteInbox>> CreateFixtureAsync() =>
        await SqliteInboxFixture.CreateAsync(InboxMode.Full);
}
