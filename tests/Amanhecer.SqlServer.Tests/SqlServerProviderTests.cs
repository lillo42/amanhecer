using System.Reflection;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Configurator;
using Amanhecer.InMemory.Configurations;
using Amanhecer.SqlServer.Inbox;
using Amanhecer.SqlServer.Outbox;

namespace Amanhecer.SqlServer.Tests;

public class SqlServerProviderTests
{
    [Test]
    public async Task When_Configuring_Stores_Should_Attach_Them_And_Apply_Options()
    {
        var connectionString = "Server=localhost;Database=amanhecer;Integrated Security=true";
        var subscriptionConfigurator = new InMemorySubscriptionConfigurator().ToRoutingKey("tests.inbox")
            .UseSqlServerInbox(connectionString, inbox => inbox.Table = "custom_inbox");
        var publicationConfigurator = new InMemoryPublicationConfigurator().RoutingKey("tests.outbox")
            .UseSqlServerOutbox(connectionString, outbox => outbox.Table = "custom_outbox");
        var subscription = (ISubscription)typeof(InMemorySubscriptionConfigurator)
            .GetMethod("ToSubscription", BindingFlags.Instance | BindingFlags.NonPublic)!
            .Invoke(subscriptionConfigurator, null)!;
        var publication = (IPublication)typeof(InMemoryPublicationConfigurator)
            .GetMethod("ToPublication", BindingFlags.Instance | BindingFlags.NonPublic)!
            .Invoke(publicationConfigurator, null)!;
        await Assert.That(subscription.Inbox).IsTypeOf<AmanhecerSqlServerInbox>();
        await Assert.That(publication.Outbox).IsTypeOf<AmanhecerSqlServerOutbox>();
        await Assert.That(((AmanhecerSqlServerInbox)subscription.Inbox!).Configuration.Table).IsEqualTo("custom_inbox");
        await Assert.That(((AmanhecerSqlServerOutbox)publication.Outbox!).Configuration.Table).IsEqualTo("custom_outbox");
    }
}
