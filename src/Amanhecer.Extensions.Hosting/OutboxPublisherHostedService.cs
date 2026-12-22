using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Amanhecer.Extensions.Hosting;

/// <summary>
/// Background service that drains every outbox registered on the gateways: it repeatedly
/// loads messages that are still waiting to be published and posts each batch concurrently
/// to the dispatcher, running one publish loop per outbox. Loaded entries are claimed for the configured
/// visibility timeout, so a message is posted again only when its publish did not stick
/// before the timeout lapses.
/// </summary>
/// <param name="provider">The service provider used to discover the outboxes and resolve
/// the dispatcher.</param>
/// <param name="logger">The logger to write publishing activity to.</param>
public partial class OutboxPublisherHostedService(IServiceProvider provider, ILogger<OutboxPublisherHostedService> logger)
    : IHostedService
{
    /// <summary>
    /// Counts outbox messages handed to the dispatcher. A confirmation-driven message is
    /// counted before the broker acknowledges it — a rejected publish increments
    /// <see cref="PublishFailedCounter"/> afterwards, so published − failed is the transport's
    /// acceptance, not the number of entries marked published.
    /// </summary>
    private static readonly Counter<int> PublishedCounter = AmanhecerDiagnostics.Meter.CreateCounter<int>(
        "amanhecer.outbox.published",
        unit: "{message}",
        description: "Number of outbox messages handed to the transport.");

    /// <summary>
    /// Counts outbox messages the transport rejected or whose publish failed.
    /// </summary>
    private static readonly Counter<int> PublishFailedCounter = AmanhecerDiagnostics.Meter.CreateCounter<int>(
        "amanhecer.outbox.publish.failed",
        unit: "{message}",
        description: "Number of outbox messages that failed to publish.");

    /// <summary>
    /// Records how many messages each publish poll claimed, so the drain velocity is visible.
    /// </summary>
    private static readonly Histogram<int> BatchSizeHistogram = AmanhecerDiagnostics.Meter.CreateHistogram<int>(
        "amanhecer.outbox.batch.size",
        unit: "{message}",
        description: "Number of outbox messages claimed per publish poll.");

    /// <summary>
    /// Records how long a publish poll took, fetching included, so a slow store or broker is
    /// visible as rising poll durations.
    /// </summary>
    private static readonly Histogram<double> PollDurationHistogram = AmanhecerDiagnostics.Meter.CreateHistogram<double>(
        "amanhecer.outbox.poll.duration",
        unit: "s",
        description: "Duration of an outbox publish poll.");

    private CancellationTokenSource? _cancellationTokenSource;
    private IEnumerable<Task>? _backgroundTasks;

    /// <summary>
    /// Collects every outbox registered on the gateways and starts a publish loop for
    /// each.
    /// </summary>
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        await StopAsync(cancellationToken);
        var outboxes = new HashSet<IOutbox>();

        var gateways = provider.GetServices<IGateway>().ToArray();
        foreach (var gateway in gateways)
        {
            if (gateway.Outbox != null)
            {
                outboxes.Add(gateway.Outbox);
            }

            foreach (var publication in gateway.Publications)
            {
                if (publication.Outbox != null)
                {
                    outboxes.Add(publication.Outbox);
                }
            }
        }

        if (outboxes.Count == 0)
        {
            return;
        }

        var dispatcher = provider.GetRequiredService<IDispatcher>();
        var timeProvider = provider.GetService<TimeProvider>() ?? TimeProvider.System;
        var confirmingPublications = WirePublishConfirmations(outboxes, timeProvider);
        _cancellationTokenSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _backgroundTasks = outboxes
            .Select(outbox => RunOutbox(outbox, dispatcher, timeProvider, confirmingPublications, _cancellationTokenSource.Token))
            .ToList();

        Logger.PublishStarted(logger, _backgroundTasks.Count());
    }

    /// <summary>
    /// Subscribes the outbox of every publication whose producer reports publish
    /// confirmations: an acknowledged message is marked published, a rejected or timed-out
    /// one is only logged — its outbox entry stays claimed until the visibility timeout
    /// lapses, and the publish loop deposits and produces it again.
    /// </summary>
    /// <returns>The outbox and publication pairs whose producers confirm publishes, so the
    /// publish loop can leave their entries to confirmation events instead of completing inline.</returns>
    private ISet<(IOutbox Outbox, string PublicationName)> WirePublishConfirmations(
        ISet<IOutbox> outboxes, TimeProvider timeProvider)
    {
        var confirmingPublications = new HashSet<(IOutbox, string)>();
        var producerFinder = provider.GetService<IProducerFinder>();
        if (producerFinder == null)
        {
            return confirmingPublications;
        }

        foreach (var gateway in provider.GetServices<IGateway>())
        {
            foreach (var publication in gateway.Publications)
            {
                if (publication.Outbox == null || !outboxes.Contains(publication.Outbox) ||
                    producerFinder.Find(publication.RoutingKey) is not IPublishConfirmingProducer confirmingProducer)
                {
                    continue;
                }

                confirmingPublications.Add((publication.Outbox, publication.Name));
                var outbox = publication.Outbox;

                // Marking is idempotent and the gateways are singletons reused across
                // stop/start cycles, so a resubscription after a restart is harmless.
                confirmingProducer.OnPublishedAsync += async confirmation =>
                {
                    if (!confirmation.Message.Metadata.TryGetValue(MetadataName.OutboxEntryId, out var value)
                        || value is not Guid entryId)
                    {
                        return;
                    }

                    await outbox.MarkAsPublishedAsync(
                        entryId, timeProvider.GetUtcNow(), CancellationToken.None).AsTask();
                    PublishedCounter.Add(1, new KeyValuePair<string, object?>("amanhecer.outbox.name", outbox.GetType().Name));
                };

                confirmingProducer.OnPublishErrorAsync += (_, exception) =>
                {
                    PublishFailedCounter.Add(1, new KeyValuePair<string, object?>("amanhecer.outbox.name", outbox.GetType().Name));
                    Logger.PublishConfirmationFailed(logger, outbox.GetType().Name, exception);
                    return Task.CompletedTask;
                };
            }
        }

        return confirmingPublications;
    }

    /// <summary>
    /// Cancels the publish loops and waits for them to finish.
    /// </summary>
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_cancellationTokenSource == null)
        {
            return;
        }

        await _cancellationTokenSource.CancelAsync();
        await Task.WhenAll(_backgroundTasks ?? []);

        _cancellationTokenSource.Dispose();
        _cancellationTokenSource = null;
        _backgroundTasks = null;
    }

    private async Task RunOutbox(
        IOutbox outbox,
        IDispatcher dispatcher,
        TimeProvider timeProvider,
        ISet<(IOutbox Outbox, string PublicationName)> confirmingPublications,
        CancellationToken cancellationToken)
    {
        var config = outbox.Configuration;
        var outboxName = outbox.GetType().Name;
        var metricTags = new KeyValuePair<string, object?>[] { new("outbox.name", outboxName) };

        while (!cancellationToken.IsCancellationRequested)
        {
            var activity = AmanhecerDiagnostics.ActivitySource.StartActivity("Outbox.Poll", ActivityKind.Internal);
            activity?.SetTag("amanhecer.outbox.name", outboxName);

            var pollDuration = Stopwatch.StartNew();
            try
            {
                var now = timeProvider.GetUtcNow();
                var invisibleUntil = now.Add(config.VisibilityTimeout);
                var batch = (await outbox
                    .GetMessagesToBePublishAsync(
                        now,
                        invisibleUntil,
                        config.PublishBatchSize,
                        cancellationToken)).ToList();

                BatchSizeHistogram.Record(batch.Count, metricTags);
                activity?.SetTag("amanhecer.outbox.batch.size", batch.Count);

                await Task.WhenAll(batch.Select(entry => PublishEntryAsync(
                    outbox,
                    entry,
                    dispatcher,
                    timeProvider,
                    confirmingPublications,
                    metricTags,
                    cancellationToken)));

                await Task.Delay(config.PollingDelay, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                Logger.PollFailed(logger, outboxName, exception);
                activity?.SetStatus(ActivityStatusCode.Error, exception.Message);

                // Back off before retrying, so a persistently failing broker or store is
                // not hammered in a tight loop.
                try
                {
                    await Task.Delay(config.PollingDelay, cancellationToken);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }
            }
            finally
            {
                pollDuration.Stop();
                PollDurationHistogram.Record(pollDuration.Elapsed.TotalSeconds, metricTags);
                activity?.Stop();
            }
        }
    }

    private async Task PublishEntryAsync(
        IOutbox outbox,
        OutboxEntry entry,
        IDispatcher dispatcher,
        TimeProvider timeProvider,
        ISet<(IOutbox Outbox, string PublicationName)> confirmingPublications,
        KeyValuePair<string, object?>[] metricTags,
        CancellationToken cancellationToken)
    {
        var message = entry.Message;
        message.Metadata[MetadataName.OutboxEntryId] = entry.Id;

        try
        {
            await dispatcher.PostAsync(message, cancellationToken);

            // Producers with publish confirmation mark the entry through OnPublishedAsync;
            // other messages are confirmed by the post itself.
            if (!confirmingPublications.Contains((outbox, entry.PublicationName)))
            {
                await outbox.MarkAsPublishedAsync(
                    entry.Id, timeProvider.GetUtcNow(), cancellationToken);
                PublishedCounter.Add(1, metricTags);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            // The entry stays claimed until its visibility timeout lapses. Other entries
            // published concurrently by this batch are unaffected.
            PublishFailedCounter.Add(1, metricTags);
            Logger.MessagePublishFailed(logger, outbox.GetType().Name, message.Id, exception);
        }
    }

    private static partial class Logger
    {
        [LoggerMessage(LogLevel.Information,
            "Outbox publish started for {OutboxCount} outbox(es)")]
        public static partial void PublishStarted(ILogger logger, int outboxCount);

        [LoggerMessage(LogLevel.Warning,
            "Failed to publish message {MessageId} from outbox {OutboxName}; it will be produced again")]
        public static partial void MessagePublishFailed(ILogger logger, string outboxName, string messageId, Exception exception);

        [LoggerMessage(LogLevel.Error,
            "Failed to poll the outbox {OutboxName} for pending messages")]
        public static partial void PollFailed(ILogger logger, string outboxName, Exception exception);

        [LoggerMessage(LogLevel.Error,
            "The broker did not confirm a publish from outbox {OutboxName}; the message will be produced again")]
        public static partial void PublishConfirmationFailed(ILogger logger, string outboxName, Exception? exception);
    }
}
