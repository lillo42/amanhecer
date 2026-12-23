using System.Reflection;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Configurator;
using Amanhecer.Db2.Inbox;
using Amanhecer.Db2.Outbox;
using Amanhecer.InMemory.Configurations;

namespace Amanhecer.Db2.Tests;

public class Db2ProviderTests
{
    [Test]
    public async Task When_Configuring_Stores_Should_Attach_Them_And_Apply_Options()
    {
        var connectionString = "Server=localhost:50000;Database=AMANHEC;User ID=db2inst1";
        var subscriptionConfigurator = new InMemorySubscriptionConfigurator().ToRoutingKey("tests.inbox")
            .UseDb2Inbox(connectionString, inbox => inbox.Table = "custom_inbox");
        var publicationConfigurator = new InMemoryPublicationConfigurator().RoutingKey("tests.outbox")
            .UseDb2Outbox(connectionString, outbox => outbox.Table = "custom_outbox");
        var subscription = (ISubscription)typeof(InMemorySubscriptionConfigurator)
            .GetMethod("ToSubscription", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(subscriptionConfigurator, null)!;
        var publication = (IPublication)typeof(InMemoryPublicationConfigurator)
            .GetMethod("ToPublication", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(publicationConfigurator, null)!;
        await Assert.That(subscription.Inbox).IsTypeOf<AmanhecerDb2Inbox>();
        await Assert.That(publication.Outbox).IsTypeOf<AmanhecerDb2Outbox>();
        await Assert.That(((AmanhecerDb2Inbox)subscription.Inbox!).Configuration.Table).IsEqualTo("custom_inbox");
        await Assert.That(((AmanhecerDb2Outbox)publication.Outbox!).Configuration.Table).IsEqualTo("custom_outbox");
    }
}
