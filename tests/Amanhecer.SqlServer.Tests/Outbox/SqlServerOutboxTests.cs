using System.Threading.Tasks;
using Amanhecer.Messaging.Base.Tests.Stores;
using Amanhecer.SqlServer.Outbox;

namespace Amanhecer.SqlServer.Tests.Outbox;

[InheritsTests]
public sealed class SqlServerOutboxTests : OutboxTests<AmanhecerSqlServerOutbox>
{
    protected override async ValueTask<OutboxTestFixture<AmanhecerSqlServerOutbox>> CreateFixtureAsync() =>
        await SqlServerOutboxFixture.CreateAsync();
}
