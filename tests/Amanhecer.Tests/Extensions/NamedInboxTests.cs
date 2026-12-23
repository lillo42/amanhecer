using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Configurator;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Abstractions.Messaging.Transactions;
using Amanhecer.Extensions;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;

namespace Amanhecer.Tests.Extensions;

public class NamedInboxTests
{
    [Test]
    public async Task When_A_Subscription_References_A_Named_Inbox_Should_Resolve_It_After_Configuration()
    {
        // The inbox is registered AFTER the subscription references it by name: resolution
        // happens once the whole graph is configured, so the order does not matter.
        var subscription = new TestSubscription();
        subscription.InboxName = "main";

        var gateway = CreateGateway(subscription);

        var services = new ServiceCollection();
        services.AddAmanhecer(configurator =>
        {
            configurator
                .UsingMessagingGateway(messaging => messaging.AddGateway(gateway))
                .AddRoutingKey("tests.any", routing => routing.UseHandler<TestHandler>());
            configurator.AddNamedInbox("main", new FakeInbox());
        });

        // Resolution mutates the gateway graph in place inside AddAmanhecer.
        var inbox = gateway.Subscriptions.Single().Inbox;

        await Assert.That(inbox).IsNotNull();
        await Assert.That(inbox).IsTypeOf<FakeInbox>();
    }

    [Test]
    public async Task When_A_Subscription_References_An_Unknown_Name_Should_Throw_Listing_The_Registered_Names()
    {
        var subscription = new TestSubscription();
        subscription.InboxName = "missing";

        var services = new ServiceCollection();

        await Assert.That(() => services.AddAmanhecer(configurator =>
        {
            configurator
                .UsingMessagingGateway(messaging => messaging.AddGateway(CreateGateway(subscription)))
                .AddRoutingKey("tests.any", routing => routing.UseHandler<TestHandler>());
            configurator.AddNamedInbox("known", new FakeInbox());
        })).Throws<InvalidOperationException>().WithMessageContaining("'known'");
    }

    [Test]
    public async Task When_Registering_The_Same_Name_Twice_Should_Throw()
    {
        var configurator = new AmanhecerConfigurator(new ServiceCollection());
        configurator.AddNamedInbox("main", new FakeInbox());

        await Assert.That(() => configurator.AddNamedInbox("main", new FakeInbox()))
            .Throws<InvalidOperationException>()
            .WithMessageContaining("main");
    }

    [Test]
    public async Task When_A_Subscription_Names_An_Inbox_And_The_Gateway_Has_A_Default_Should_The_Named_One_Win()
    {
        var gatewayInbox = new FakeInbox();
        var namedInbox = new FakeInbox();
        var subscription = new TestSubscription();
        subscription.InboxName = "main";

        var gateway = CreateGateway(subscription, gatewayInbox);

        var services = new ServiceCollection();
        services.AddAmanhecer(configurator =>
        {
            configurator
                .UsingMessagingGateway(messaging => messaging.AddGateway(gateway))
                .AddRoutingKey("tests.any", routing => routing.UseHandler<TestHandler>());
            configurator.AddNamedInbox("main", namedInbox);
        });

        // The subscription's named reference wins over the gateway default: names resolve
        // after the gateway default has already propagated.
        await Assert.That(gateway.Subscriptions.Single().Inbox).IsSameReferenceAs(namedInbox);
    }

    [Test]
    public async Task When_The_Gateway_References_A_Named_Inbox_Should_Propagate_To_Its_Subscriptions()
    {
        var namedInbox = new FakeInbox();
        var subscription = new TestSubscription();

        var gateway = CreateGateway(subscription);
        gateway.InboxName.Returns("main");

        var services = new ServiceCollection();
        services.AddAmanhecer(configurator =>
        {
            configurator
                .UsingMessagingGateway(messaging => messaging.AddGateway(gateway))
                .AddRoutingKey("tests.any", routing => routing.UseHandler<TestHandler>());
            configurator.AddNamedInbox("main", namedInbox);
        });

        await Assert.That(gateway.Inbox).IsSameReferenceAs(namedInbox);
        await Assert.That(gateway.Subscriptions.Single().Inbox).IsSameReferenceAs(namedInbox);
    }

    private static IGateway CreateGateway(TestSubscription subscription, IInbox? gatewayInbox = null)
    {
        var gateway = Substitute.For<IGateway>();
        gateway.Inbox.Returns(gatewayInbox);
        gateway.Publications.Returns([]);
        gateway.Subscriptions.Returns([subscription]);
        return gateway;
    }

    private sealed class TestSubscription : Subscription
    {
        public TestSubscription() : base("tests.named-inbox")
        {
        }
    }

    private sealed class TestHandler : IHandler;

    private sealed class FakeInbox : IInbox
    {
        public ITransactionManager TransactionManager { get; set; } = Substitute.For<ITransactionManager>();

        public InboxConfiguration Configuration { get; } = new();

        public ValueTask<InboxStoreResponse> StoreAsync(
            Message message,
            ITransaction transaction,
            CancellationToken cancellationToken = default)
        {
            return new ValueTask<InboxStoreResponse>(InboxStoreResponse.Inserted);
        }

        public ValueTask<bool> ExistsAsync(
            Message message,
            ITransaction transaction,
            CancellationToken cancellationToken = default)
        {
            return new ValueTask<bool>(false);
        }

        public ValueTask CleanupAsync(
            DateTimeOffset before,
            int batchSize,
            ITransaction transaction,
            CancellationToken cancellationToken = default)
        {
            return new ValueTask();
        }
    }
}
