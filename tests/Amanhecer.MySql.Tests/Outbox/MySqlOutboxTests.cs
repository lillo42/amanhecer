using System.Threading.Tasks;
using Amanhecer.Messaging.Base.Tests.Stores;
using Amanhecer.MySql.Outbox;

namespace Amanhecer.MySql.Tests.Outbox;

[InheritsTests]
public sealed class MySqlOutboxTests : OutboxTests<AmanhecerMySqlOutbox>
{
    protected override async ValueTask<OutboxTestFixture<AmanhecerMySqlOutbox>> CreateFixtureAsync() =>
        await MySqlOutboxFixture.CreateAsync();
}
