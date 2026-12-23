using System.Threading.Tasks;
using Amanhecer.Db2.Outbox;
using Amanhecer.Messaging.Base.Tests.Stores;

namespace Amanhecer.Db2.Tests.Outbox;

[InheritsTests]
public sealed class Db2OutboxTests : OutboxTests<AmanhecerDb2Outbox>
{
    protected override async ValueTask<OutboxTestFixture<AmanhecerDb2Outbox>> CreateFixtureAsync() =>
        await Db2OutboxFixture.CreateAsync();
}
