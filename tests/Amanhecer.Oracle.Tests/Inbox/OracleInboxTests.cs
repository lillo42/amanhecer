using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Messaging.Base.Tests.Stores;
using Amanhecer.Oracle.Inbox;

namespace Amanhecer.Oracle.Tests.Inbox;

[InheritsTests]
public sealed class OracleSimpleInboxTests : InboxTests<AmanhecerOracleInbox>
{
    protected override async ValueTask<InboxTestFixture<AmanhecerOracleInbox>> CreateFixtureAsync() =>
        await OracleInboxFixture.CreateAsync(InboxMode.Simple);
}

[InheritsTests]
public sealed class OracleFullInboxTests : InboxTests<AmanhecerOracleInbox>
{
    protected override async ValueTask<InboxTestFixture<AmanhecerOracleInbox>> CreateFixtureAsync() =>
        await OracleInboxFixture.CreateAsync(InboxMode.Full);
}
