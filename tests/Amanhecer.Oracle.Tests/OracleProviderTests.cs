using System.Reflection;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Configurator;
using Amanhecer.InMemory.Configurations;
using Amanhecer.Oracle.Inbox;
using Amanhecer.Oracle.Outbox;

namespace Amanhecer.Oracle.Tests;

public class OracleProviderTests
{
    [Test]
    public async Task When_Configuring_Stores_Should_Attach_Them_And_Apply_Options()
    {
        var connectionString = "User Id=amanhecer;Password=oracle;Data Source=localhost/FREEPDB1";
        var subscriptionConfigurator = new InMemorySubscriptionConfigurator().ToRoutingKey("tests.inbox")
            .UseOracleInbox(connectionString, inbox => inbox.Table = "custom_inbox");
        var publicationConfigurator = new InMemoryPublicationConfigurator().RoutingKey("tests.outbox")
            .UseOracleOutbox(connectionString, outbox => outbox.Table = "custom_outbox");
        var subscription = (ISubscription)typeof(InMemorySubscriptionConfigurator)
            .GetMethod("ToSubscription", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(subscriptionConfigurator, null)!;
        var publication = (IPublication)typeof(InMemoryPublicationConfigurator)
            .GetMethod("ToPublication", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(publicationConfigurator, null)!;
        await Assert.That(subscription.Inbox).IsTypeOf<AmanhecerOracleInbox>();
        await Assert.That(publication.Outbox).IsTypeOf<AmanhecerOracleOutbox>();
        await Assert.That(((AmanhecerOracleInbox)subscription.Inbox!).Configuration.Table).IsEqualTo("custom_inbox");
        await Assert.That(((AmanhecerOracleOutbox)publication.Outbox!).Configuration.Table).IsEqualTo("custom_outbox");
    }
}
