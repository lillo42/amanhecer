using System.Reflection;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Configurator;
using Amanhecer.InMemory.Configurations;
using Amanhecer.MySql.Inbox;
using Amanhecer.MySql.Outbox;

namespace Amanhecer.MySql.Tests;

public class MySqlProviderTests
{
    [Test]
    public async Task When_Configuring_Stores_Should_Attach_Them_And_Apply_Options()
    {
        var connectionString = "Server=localhost;Database=amanhecer;User ID=root";
        var subscriptionConfigurator = new InMemorySubscriptionConfigurator().ToRoutingKey("tests.inbox")
            .UseMySqlInbox(connectionString, inbox => inbox.Table = "custom_inbox");
        var publicationConfigurator = new InMemoryPublicationConfigurator().RoutingKey("tests.outbox")
            .UseMySqlOutbox(connectionString, outbox => outbox.Table = "custom_outbox");
        var subscription = (ISubscription)typeof(InMemorySubscriptionConfigurator)
            .GetMethod("ToSubscription", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(subscriptionConfigurator, null)!;
        var publication = (IPublication)typeof(InMemoryPublicationConfigurator)
            .GetMethod("ToPublication", BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(publicationConfigurator, null)!;
        await Assert.That(subscription.Inbox).IsTypeOf<AmanhecerMySqlInbox>();
        await Assert.That(publication.Outbox).IsTypeOf<AmanhecerMySqlOutbox>();
        await Assert.That(((AmanhecerMySqlInbox)subscription.Inbox!).Configuration.Table).IsEqualTo("custom_inbox");
        await Assert.That(((AmanhecerMySqlOutbox)publication.Outbox!).Configuration.Table).IsEqualTo("custom_outbox");
    }
}
