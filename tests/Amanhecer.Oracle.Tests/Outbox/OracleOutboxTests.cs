using System.Threading.Tasks;
using Amanhecer.Messaging.Base.Tests.Stores;
using Amanhecer.Oracle.Outbox;

namespace Amanhecer.Oracle.Tests.Outbox;

[InheritsTests]
public sealed class OracleOutboxTests : OutboxTests<AmanhecerOracleOutbox>
{
    protected override async ValueTask<OutboxTestFixture<AmanhecerOracleOutbox>> CreateFixtureAsync() =>
        await OracleOutboxFixture.CreateAsync();
}
