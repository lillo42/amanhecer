using System;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Configurator;
using Amanhecer.InMemory.Configurations;
using Amanhecer.Postgres.Inbox;

namespace Amanhecer.Postgres.Tests;

public class InboxConfiguratorExtensionsTests
{
    [Test]
    public async Task When_Using_InMemoryInbox_On_A_Subscription_Should_Attach_An_InMemoryInbox()
    {
        var configurator = new InMemorySubscriptionConfigurator()
            .ToRoutingKey("tests.inbox")
            .UseInMemoryInbox();

        var subscription = CreateSubscription(configurator);

        await Assert.That(subscription.Inbox).IsTypeOf<InMemory.InMemoryInbox>();
    }

    [Test]
    public async Task When_Using_InMemoryInbox_With_Options_Should_Pass_Them_To_The_Inbox()
    {
        var timeProvider = new FakeTimeProvider();

        var configurator = new InMemorySubscriptionConfigurator()
            .ToRoutingKey("tests.inbox")
            .UseInMemoryInbox(keyPrefix: "tests.prefix", entryLimit: 100, timeProvider: timeProvider);

        var subscription = CreateSubscription(configurator);

        await Assert.That(subscription.Inbox).IsTypeOf<InMemory.InMemoryInbox>();
    }

    [Test]
    public async Task When_Using_PostgresInbox_On_A_Subscription_Should_Attach_A_PostgresInbox()
    {
        var configurator = new InMemorySubscriptionConfigurator()
            .ToRoutingKey("tests.inbox")
            .UsePostgresInbox("Host=localhost;Database=amanhecer;Username=postgres;Password=postgres");

        var subscription = CreateSubscription(configurator);

        await Assert.That(subscription.Inbox).IsTypeOf<AmanhecerPostgresInbox>();
    }

    [Test]
    public async Task When_Using_PostgresInbox_With_A_Configuration_Should_Apply_It_To_The_Inbox()
    {
        var configurator = new InMemorySubscriptionConfigurator()
            .ToRoutingKey("tests.inbox")
            .UsePostgresInbox("Host=localhost;Database=amanhecer;Username=postgres;Password=postgres", inbox =>
            {
                inbox.Mode = InboxMode.Full;
                inbox.Schema = "amanhecer";
                inbox.Table = "inbox";
                inbox.OnDuplicate = InboxDuplicateAction.Throw;
            });

        var subscription = CreateSubscription(configurator);

        var inbox = (AmanhecerPostgresInbox)subscription.Inbox!;
        await Assert.That(inbox.Configuration.Mode).IsEqualTo(InboxMode.Full);
        await Assert.That(inbox.Configuration.Schema).IsEqualTo("amanhecer");
        await Assert.That(inbox.Configuration.Table).IsEqualTo("inbox");
        await Assert.That(inbox.Configuration.OnDuplicate).IsEqualTo(InboxDuplicateAction.Throw);
    }

    [Test]
    public async Task When_Using_PostgresInbox_On_A_Gateway_Should_Flow_To_Its_Subscriptions()
    {
        var configurator = new InMemoryConfigurator()
            .UsePostgresInbox("Host=localhost;Database=amanhecer;Username=postgres;Password=postgres")
            .Publications(publications => publications.AddPublication(publication => publication
                .RoutingKey("tests.inbox")))
            .Subscriptions(subscriptions => subscriptions.AddSubscription(subscription => subscription
                .ToRoutingKey("tests.inbox")));

        var gateway = CreateGateway(configurator);

        await Assert.That(gateway.Inbox).IsTypeOf<AmanhecerPostgresInbox>();
        await Assert.That(gateway.Subscriptions.Single().Inbox).IsTypeOf<AmanhecerPostgresInbox>();
    }

    private static Amanhecer.Abstractions.Messaging.ISubscription CreateSubscription(InMemorySubscriptionConfigurator configurator)
    {
        var toSubscription = typeof(InMemorySubscriptionConfigurator).GetMethod(
            "ToSubscription",
            BindingFlags.Instance | BindingFlags.NonPublic
        )!;

        return (Amanhecer.Abstractions.Messaging.ISubscription)toSubscription.Invoke(configurator, null)!;
    }

    private static Amanhecer.Abstractions.Messaging.IGateway CreateGateway(InMemoryConfigurator configurator)
    {
        var createGateway = typeof(InMemoryConfigurator).GetMethod(
            "CreateGateway",
            BindingFlags.Instance | BindingFlags.NonPublic
        )!;

        return (Amanhecer.Abstractions.Messaging.IGateway)createGateway.Invoke(configurator, null)!;
    }

    private sealed class FakeTimeProvider : TimeProvider;
}
