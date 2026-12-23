using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Configurator;
using Amanhecer.Extensions.Hosting;
using Amanhecer.InMemory;
using Amanhecer.Messaging;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

namespace Amanhecer.IntegrationTests;

public class OutboxRoutingTests : BaseTests
{
    private readonly InMemoryOutbox _outbox = new();

    protected override void ConfigureAmanhecer(AmanhecerConfigurator configurator)
    {
        configurator.UsingMessagingGateway(messaging => messaging
            .DefaultMessageMapper<JsonMessageMapper>()
            .UsingInMemory(inMemory => inMemory
            .UseOutbox(_outbox)
            .Publications(publications => publications.AddPublication(publication => publication
                .RoutingKey("orders.custom")))));
    }

    [Test]
    public async Task When_An_Outbox_Message_Is_Replayed_Should_Use_Its_Original_Routing_Key()
    {
        var gateway = (InMemoryGateway)ServiceProvider.GetRequiredService<IGateway>();
        var channel = Channel.CreateUnbounded<Message>();
        gateway.Queues.AddChannel("orders.custom", channel);
        var dispatcher = ServiceProvider.GetRequiredService<IDispatcher>();
        await dispatcher.DepositAsync(new CreateOrder("A-123"));
        var publisher = new OutboxPublisherHostedService(
            ServiceProvider, NullLogger<OutboxPublisherHostedService>.Instance);

        await publisher.StartAsync(CancellationToken.None);
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            var published = await channel.Reader.ReadAsync(timeout.Token);

            var replayed = JsonSerializer.Deserialize<CreateOrder>(published.Payload.Span);
            await Assert.That(replayed).IsNotNull();
            await Assert.That(replayed!.Number).IsEqualTo("A-123");
        }
        finally
        {
            await publisher.StopAsync(CancellationToken.None);
        }
    }

    [RoutingKey("orders.custom")]
    public record CreateOrder(string Number);
}
