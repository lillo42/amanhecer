using System;
using System.Linq;
using System.Threading.Tasks;
using Amanhecer.Configurator;
using Microsoft.Extensions.DependencyInjection;

namespace Amanhecer.InMemory.Tests;

public class InMemoryConfiguratorInboxTests
{
    [Test]
    public async Task When_An_Inbox_Is_Configured_On_The_Gateway_Should_Flow_To_The_Gateway_And_Its_Subscriptions()
    {
        var inbox = new InMemoryInbox();

        var configurator = new AmanhecerConfigurator(new ServiceCollection());
        configurator.UsingMessagingGateway(messaging => messaging.UsingInMemory(inMemory => inMemory
            .UseInbox(inbox)
            .Publications(publications => publications.AddPublication(publication => publication
                .RoutingKey("tests.fluent.inbox")))
            .Subscriptions(subscriptions => subscriptions.AddSubscription(subscription => subscription
                .ToRoutingKey("tests.fluent.inbox")))));

        var gateway = configurator.Gateways.Single();

        await Assert.That(gateway.Inbox).IsSameReferenceAs(inbox);
        await Assert.That(gateway.Subscriptions.Single().Inbox).IsSameReferenceAs(inbox);
    }

    [Test]
    public async Task When_An_Inbox_Is_Configured_On_A_Subscription_Should_Override_The_Gateway_Inbox()
    {
        var gatewayInbox = new InMemoryInbox();
        var subscriptionInbox = new InMemoryInbox();

        var configurator = new AmanhecerConfigurator(new ServiceCollection());
        configurator.UsingMessagingGateway(messaging => messaging.UsingInMemory(inMemory => inMemory
            .UseInbox(gatewayInbox)
            .Publications(publications => publications.AddPublication(publication => publication
                .RoutingKey("tests.fluent.inbox")))
            .Subscriptions(subscriptions => subscriptions.AddSubscription(subscription => subscription
                .ToRoutingKey("tests.fluent.inbox")
                .UseInbox(subscriptionInbox)))));

        var gateway = configurator.Gateways.Single();

        await Assert.That(gateway.Inbox).IsSameReferenceAs(gatewayInbox);
        await Assert.That(gateway.Subscriptions.Single().Inbox).IsSameReferenceAs(subscriptionInbox);
    }
}
