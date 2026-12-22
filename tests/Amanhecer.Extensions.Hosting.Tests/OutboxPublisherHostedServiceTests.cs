using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Extensions.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;

namespace Amanhecer.Extensions.Hosting.Tests;

public class OutboxPublisherHostedServiceTests
{
    private readonly IDispatcher _dispatcher = Substitute.For<IDispatcher>();
    private readonly IProducerFinder _producerFinder = Substitute.For<IProducerFinder>();

    private static Message CreateMessageWithPublication(IPublication publication)
    {
        var message = new Message();
        message.Metadata[MetadataName.Publication] = publication;
        return message;
    }

    private static OutboxPublisherHostedService CreateService(
        IDispatcher dispatcher,
        params IGateway[] gateways)
    {
        var services = new ServiceCollection();
        services.AddSingleton(dispatcher);
        services.AddSingleton<TimeProvider>(new MutableTimeProvider());

        foreach (var gateway in gateways)
        {
            services.AddSingleton(gateway);
        }

        // The provider stays alive for the test's duration: the hosted service resolves the
        // dispatcher and the gateways from it while the publish loops run.
        var provider = services.BuildServiceProvider();
        return new OutboxPublisherHostedService(provider, NullLogger<OutboxPublisherHostedService>.Instance);
    }

    private static OutboxPublisherHostedService CreateServiceWithProducerFinder(
        IDispatcher dispatcher,
        IProducerFinder producerFinder,
        params IGateway[] gateways)
    {
        var services = new ServiceCollection();
        services.AddSingleton(dispatcher);
        services.AddSingleton(producerFinder);
        services.AddSingleton<TimeProvider>(new MutableTimeProvider());

        foreach (var gateway in gateways)
        {
            services.AddSingleton(gateway);
        }

        var provider = services.BuildServiceProvider();
        return new OutboxPublisherHostedService(provider, NullLogger<OutboxPublisherHostedService>.Instance);
    }

    [Test]
    public async Task When_Started_Without_Outboxes_Should_Start_No_Publish_Loops()
    {
        var service = CreateService(_dispatcher);

        // A stop right after a start with nothing to publish must complete without hanging
        // or throwing: no loops were started.
        await service.StartAsync(CancellationToken.None);
        await service.StopAsync(CancellationToken.None);
    }

    [Test]
    public async Task When_An_Outbox_Has_Pending_Messages_Should_Publish_And_Mark_Them_Inline()
    {
        var outbox = new FakeOutbox();
        var message = CreateMessageWithPublication(Substitute.For<IPublication>());
        outbox.PendingBatches.Enqueue([message]);

        var gateway = Substitute.For<IGateway>();
        gateway.Outbox.Returns(outbox);
        gateway.Publications.Returns([]);
        var service = CreateServiceWithProducerFinder(_dispatcher, _producerFinder, gateway);

        await service.StartAsync(CancellationToken.None);
        await Task.Delay(100);

        // The claim window starts at the (fixed) clock and covers the visibility timeout.
        var marked = outbox.MarkedPublished.ToArray();
        var fetch = outbox.FetchCalls.First();

        await _dispatcher.Received(1).PostAsync(message, Arg.Any<CancellationToken>());
        await Assert.That(marked).Contains(GetOutboxEntryId(message));
        await Assert.That(fetch.InvisibleUntil)
            .IsGreaterThan(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        await Assert.That(fetch.BatchSize).IsEqualTo(outbox.Configuration.PublishBatchSize);

        await service.StopAsync(CancellationToken.None);
    }

    [Test]
    public async Task When_The_Producer_Confirms_Should_Mark_Only_On_Confirmation()
    {
        var outbox = new FakeOutbox();
        var publication = Substitute.For<IPublication>();
        publication.Name.Returns("orders-publication");
        publication.RoutingKey.Returns("orders");
        publication.Outbox.Returns(outbox);
        var message = CreateMessageWithPublication(publication);
        outbox.PendingBatches.Enqueue([message]);

        var confirmingProducer = new ConfirmingProducer();
        _producerFinder.Find("orders").Returns(confirmingProducer);

        var gateway = Substitute.For<IGateway>();
        gateway.Outbox.Returns(outbox);
        gateway.Publications.Returns([publication]);
        var service = CreateServiceWithProducerFinder(_dispatcher, _producerFinder, gateway);

        await service.StartAsync(CancellationToken.None);
        await Task.Delay(100);

        // Not marked inline while the loop runs: the confirmation event owns the marking.
        var markedBefore = outbox.MarkedPublished.ToArray();
        await Assert.That(markedBefore).IsEmpty();

        await confirmingProducer.PublishConfirmed(message);

        var markedAfter = outbox.MarkedPublished.ToArray();
        await Assert.That(markedAfter).Contains(GetOutboxEntryId(message));

        await service.StopAsync(CancellationToken.None);
    }

    [Test]
    public async Task When_The_Producer_Reports_An_Error_Should_Not_Mark_The_Entry()
    {
        var outbox = new FakeOutbox();
        var publication = Substitute.For<IPublication>();
        publication.Name.Returns("orders-publication");
        publication.RoutingKey.Returns("orders");
        publication.Outbox.Returns(outbox);
        var message = CreateMessageWithPublication(publication);
        outbox.PendingBatches.Enqueue([message]);

        var confirmingProducer = new ConfirmingProducer();
        _producerFinder.Find("orders").Returns(confirmingProducer);

        var gateway = Substitute.For<IGateway>();
        gateway.Outbox.Returns(outbox);
        gateway.Publications.Returns([publication]);
        var service = CreateServiceWithProducerFinder(_dispatcher, _producerFinder, gateway);

        await service.StartAsync(CancellationToken.None);
        await Task.Delay(100);

        await confirmingProducer.PublishRejected(message, new InvalidOperationException("Rejected."));

        await Assert.That(outbox.MarkedPublished).IsEmpty();

        await service.StopAsync(CancellationToken.None);
    }

    [Test]
    public async Task When_A_Batch_Has_Multiple_Messages_Should_Publish_Them_In_Parallel()
    {
        var outbox = new FakeOutbox();
        var first = CreateMessageWithPublication(Substitute.For<IPublication>());
        var second = CreateMessageWithPublication(Substitute.For<IPublication>());
        outbox.PendingBatches.Enqueue([first, second]);

        var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _dispatcher.PostAsync(first, Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                firstStarted.TrySetResult();
                return new ValueTask(secondStarted.Task);
            });
        _dispatcher.PostAsync(second, Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                secondStarted.TrySetResult();
                return new ValueTask(firstStarted.Task);
            });

        var gateway = Substitute.For<IGateway>();
        gateway.Outbox.Returns(outbox);
        gateway.Publications.Returns([]);
        var service = CreateServiceWithProducerFinder(_dispatcher, _producerFinder, gateway);

        await service.StartAsync(CancellationToken.None);
        var bothStarted = Task.WhenAll(firstStarted.Task, secondStarted.Task);
        var completed = await Task.WhenAny(bothStarted, Task.Delay(1000));
        firstStarted.TrySetResult();
        secondStarted.TrySetResult();
        await bothStarted;
        await service.StopAsync(CancellationToken.None);

        await Assert.That(completed).IsEqualTo(bothStarted);
        await Assert.That(outbox.MarkedPublished).Contains(GetOutboxEntryId(first));
        await Assert.That(outbox.MarkedPublished).Contains(GetOutboxEntryId(second));
    }

    [Test]
    public async Task When_A_Message_Fails_To_Publish_Should_Continue_With_The_Rest_Of_The_Batch()
    {
        var outbox = new FakeOutbox();
        var failing = CreateMessageWithPublication(Substitute.For<IPublication>());
        var succeeding = CreateMessageWithPublication(Substitute.For<IPublication>());
        outbox.PendingBatches.Enqueue([failing, succeeding]);

        _dispatcher.When(dispatcher => dispatcher.PostAsync(failing, Arg.Any<CancellationToken>()))
            .Do(_ => throw new InvalidOperationException("Broker down."));

        var gateway = Substitute.For<IGateway>();
        gateway.Outbox.Returns(outbox);
        gateway.Publications.Returns([]);
        var service = CreateServiceWithProducerFinder(_dispatcher, _producerFinder, gateway);

        await service.StartAsync(CancellationToken.None);
        await Task.Delay(100);

        await _dispatcher.Received(1).PostAsync(succeeding, Arg.Any<CancellationToken>());
        var marked = outbox.MarkedPublished.ToArray();
        await Assert.That(marked).Contains(GetOutboxEntryId(succeeding));
        await Assert.That(marked).DoesNotContain(GetOutboxEntryId(failing));

        await service.StopAsync(CancellationToken.None);
    }

    [Test]
    public async Task When_The_Outbox_Fails_Should_Keep_Polling()
    {
        var outbox = new FakeOutbox();
        var message = CreateMessageWithPublication(Substitute.For<IPublication>());
        outbox.FetchFailuresRemaining = 1;
        outbox.PendingBatches.Enqueue([message]);

        var gateway = Substitute.For<IGateway>();
        gateway.Outbox.Returns(outbox);
        gateway.Publications.Returns([]);
        var service = CreateServiceWithProducerFinder(_dispatcher, _producerFinder, gateway);

        await service.StartAsync(CancellationToken.None);
        await Task.Delay(200);

        await _dispatcher.Received(1).PostAsync(message, Arg.Any<CancellationToken>());

        await service.StopAsync(CancellationToken.None);
    }

    [Test]
    public async Task When_Stopped_Should_Cancel_The_Publish_Loops()
    {
        var outbox = new FakeOutbox();
        var gateway = Substitute.For<IGateway>();
        gateway.Outbox.Returns(outbox);
        gateway.Publications.Returns([]);
        var service = CreateServiceWithProducerFinder(_dispatcher, _producerFinder, gateway);

        await service.StartAsync(CancellationToken.None);

        // The loops spin with a 10 ms delay until cancelled; a stop that does not cancel
        // them would hang here.
        await service.StopAsync(CancellationToken.None);

        await Assert.That(outbox.FetchCalls.Count).IsGreaterThan(0);
    }

    private static Guid GetOutboxEntryId(Message message)
    {
        return (Guid)message.Metadata[MetadataName.OutboxEntryId]!;
    }

    private sealed class MutableTimeProvider : TimeProvider
    {
        public DateTimeOffset Now { get; set; } = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

        public override DateTimeOffset GetUtcNow() => Now;
    }
}
