using System;
using System.IO;
using System.Reflection;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Configurator;
using Amanhecer.InMemory.Configurations;
using Amanhecer.Sqlite.Inbox;
using Amanhecer.Sqlite.Outbox;

namespace Amanhecer.Sqlite.Tests;

public class SqliteProviderTests
{
    [Test]
    public async Task When_Configuring_Stores_Should_Attach_Them_And_Apply_Options()
    {
        var connectionString = "Data Source=:memory:";
        var subscriptionConfigurator = new InMemorySubscriptionConfigurator()
            .ToRoutingKey("tests.inbox")
            .UseSqliteInbox(connectionString, inbox => inbox.Table = "custom_inbox");
        var publicationConfigurator = new InMemoryPublicationConfigurator()
            .RoutingKey("tests.outbox")
            .UseSqliteOutbox(connectionString, outbox => outbox.Table = "custom_outbox");

        var subscription = (ISubscription)typeof(InMemorySubscriptionConfigurator)
            .GetMethod("ToSubscription", BindingFlags.Instance | BindingFlags.NonPublic)!
            .Invoke(subscriptionConfigurator, null)!;
        var publication = (IPublication)typeof(InMemoryPublicationConfigurator)
            .GetMethod("ToPublication", BindingFlags.Instance | BindingFlags.NonPublic)!
            .Invoke(publicationConfigurator, null)!;

        await Assert.That(subscription.Inbox).IsTypeOf<AmanhecerSqliteInbox>();
        await Assert.That(publication.Outbox).IsTypeOf<AmanhecerSqliteOutbox>();
        await Assert.That(((AmanhecerSqliteInbox)subscription.Inbox!).Configuration.Table).IsEqualTo("custom_inbox");
        await Assert.That(((AmanhecerSqliteOutbox)publication.Outbox!).Configuration.Table).IsEqualTo("custom_outbox");
    }

    [Test]
    public async Task When_Provisioning_Should_Support_Create_And_Validate_Strategies()
    {
        var path = Path.Combine(Path.GetTempPath(), $"amanhecer-provision-{Guid.NewGuid():N}.db");
        var connectionString = $"Data Source={path};Pooling=False";
        var inboxConfiguration = new AmanhecerSqliteInboxConfiguration(connectionString)
        {
            ProvisionerStrategy = StoreProvisionerStrategy.CreateIfNotExists
        };
        var outboxConfiguration = new AmanhecerSqliteOutboxConfiguration(connectionString)
        {
            ProvisionerStrategy = StoreProvisionerStrategy.CreateIfNotExists
        };
        try
        {
            var inbox = new AmanhecerSqliteInbox(inboxConfiguration);
            var outbox = new AmanhecerSqliteOutbox(outboxConfiguration);
            await inbox.ProvisionAsync();
            await inbox.ProvisionAsync();
            await outbox.ProvisionAsync();
            await outbox.ProvisionAsync();

            inboxConfiguration.ProvisionerStrategy = StoreProvisionerStrategy.ValidateIfExists;
            outboxConfiguration.ProvisionerStrategy = StoreProvisionerStrategy.ValidateIfExists;
            await inbox.ProvisionAsync();
            await outbox.ProvisionAsync();
        }
        finally
        {
            if (File.Exists(path))
            {
                File.Delete(path);
            }
        }
    }
}
