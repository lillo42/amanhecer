using System.Threading.Tasks;
using Amanhecer.Messaging.Base.Tests.Stores;
using Amanhecer.Sqlite.Outbox;

namespace Amanhecer.Sqlite.Tests.Outbox;

[InheritsTests]
public sealed class SqliteOutboxTests : OutboxTests<AmanhecerSqliteOutbox>
{
    protected override async ValueTask<OutboxTestFixture<AmanhecerSqliteOutbox>> CreateFixtureAsync() =>
        await SqliteOutboxFixture.CreateAsync();
}
