using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Messaging.Base.Tests.Stores;
using Amanhecer.Postgres.Inbox;

namespace Amanhecer.Postgres.Tests.Inbox;

[InheritsTests]
public sealed class PostgresSimpleInboxTests : InboxTests<AmanhecerPostgresInbox>
{
    protected override async ValueTask<InboxTestFixture<AmanhecerPostgresInbox>> CreateFixtureAsync()
    {
        return await PostgresInboxFixture.CreateAsync(InboxMode.Simple);
    }
}
