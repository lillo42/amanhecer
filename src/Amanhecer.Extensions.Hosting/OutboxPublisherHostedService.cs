using System;
using System.Collections.Concurrent;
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
/// Background service that drains every outbox registered on the gateways. It claims due
/// entries, renews active claims, and posts batches concurrently. Expired claims become
/// eligible again, so delivery remains at least once.
/// </summary>
/// <param name="provider">The service provider used to discover the outboxes and resolve
/// the dispatcher.</param>
/// <param name="logger">The logger to write publishing activity to.</param>
public partial class OutboxPublisherHostedService(IServiceProvider provider, ILogger<OutboxPublisherHostedService> logger)
    : IHostedService
{
    /// <summary>
    /// Counts outbox messages accepted by the transport: after a successful post for ordinary
    /// producers, or after broker acknowledgement for confirmation-driven producers.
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

    private static readonly Counter<int> PublishTimeoutCounter = AmanhecerDiagnostics.Meter.CreateCounter<int>(
        "amanhecer.outbox.publish.timeout",
        unit: "{message}",
        description: "Number of outbox transport posts that timed out.");

    private static readonly Counter<int> TerminallyFailedCounter = AmanhecerDiagnostics.Meter.CreateCounter<int>(
        "amanhecer.outbox.failed.terminal",
        unit: "{message}",
        description: "Number of outbox entries marked as terminally failed.");

    private static readonly Histogram<int> AttemptsHistogram = AmanhecerDiagnostics.Meter.CreateHistogram<int>(
        "amanhecer.outbox.publish.attempts",
        unit: "{attempt}",
        description: "Claim attempt number used for each outbox publication.");

    private static readonly Histogram<long> PendingHistogram = AmanhecerDiagnostics.Meter.CreateHistogram<long>(
        "amanhecer.outbox.pending",
        unit: "{message}",
        description: "Pending outbox entries observed during an idle poll.");

    private static readonly Histogram<long> TerminalHistogram = AmanhecerDiagnostics.Meter.CreateHistogram<long>(
        "amanhecer.outbox.terminal",
        unit: "{message}",
        description: "Terminally failed outbox entries observed during an idle poll.");

    private static readonly Histogram<double> OldestPendingAgeHistogram = AmanhecerDiagnostics.Meter.CreateHistogram<double>(
        "amanhecer.outbox.oldest.age",
        unit: "s",
        description: "Age of the oldest pending outbox entry observed during an idle poll.");

    private static readonly ThreadLocal<Random> JitterRandom = new(() => new Random());

    private readonly ConcurrentDictionary<(IOutbox Outbox, Guid EntryId, Guid ClaimToken), TaskCompletionSource<bool>>
        _pendingConfirmations = new();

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
    /// Subscribes the outbox of every publication whose producer reports publish confirmations.
    /// Acknowledgement completes the fenced claim. Rejection applies the attempt policy and leaves
    /// a retryable entry claimed until its visibility deadline expires.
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
                        || value is not Guid entryId
                        || !confirmation.Message.Metadata.TryGetValue(MetadataName.OutboxClaimToken, out var tokenValue)
                        || tokenValue is not Guid claimToken)
                    {
                        return;
                    }

                    await outbox.MarkAsPublishedAsync(
                        entryId, claimToken, timeProvider.GetUtcNow(), CancellationToken.None).AsTask();
                    PublishedCounter.Add(1, new KeyValuePair<string, object?>("amanhecer.outbox.name", outbox.GetType().Name));
                    if (_pendingConfirmations.TryRemove((outbox, entryId, claimToken), out var completion))
                    {
                        completion.TrySetResult(true);
                    }
                };

                confirmingProducer.OnPublishErrorAsync += async (confirmation, exception) =>
                {
                    if (!confirmation.Message.Metadata.TryGetValue(MetadataName.OutboxEntryId, out var value)
                        || value is not Guid entryId
                        || !confirmation.Message.Metadata.TryGetValue(MetadataName.OutboxClaimToken, out var tokenValue)
                        || tokenValue is not Guid claimToken)
                    {
                        return;
                    }

                    confirmation.Message.Metadata.TryGetValue(MetadataName.OutboxEntryAttempts, out var attemptValue);
                    var attempts = attemptValue is int attempt ? attempt : 1;
                    var tags = new KeyValuePair<string, object?>[] { new("amanhecer.outbox.name", outbox.GetType().Name) };
                    try
                    {
                        await HandlePublishFailureAsync(
                            outbox,
                            entryId,
                            claimToken,
                            attempts,
                            confirmation.Message,
                            exception ?? new InvalidOperationException("The broker rejected the publish."),
                            false,
                            timeProvider,
                            tags,
                            CancellationToken.None);
                        Logger.PublishConfirmationFailed(logger, outbox.GetType().Name, exception);
                    }
                    finally
                    {
                        if (_pendingConfirmations.TryRemove((outbox, entryId, claimToken), out var completion))
                        {
                            completion.TrySetResult(false);
                        }
                    }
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
        var metricTags = new KeyValuePair<string, object?>[] { new("amanhecer.outbox.name", outboxName) };
        var failureBackoff = config.MinimumFailureBackoff;

        while (!cancellationToken.IsCancellationRequested)
        {
            var activity = AmanhecerDiagnostics.ActivitySource.StartActivity("Outbox.Poll", ActivityKind.Internal);
            activity?.SetTag("amanhecer.outbox.name", outboxName);
            var pollDuration = Stopwatch.StartNew();
            TimeSpan delay;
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

                if (batch.Count == 0)
                {
                    await RecordStatisticsAsync(outbox, timeProvider, metricTags, cancellationToken);
                }

                delay = batch.Count == 0 ? config.IdlePollingDelay : config.PollingDelay;
                failureBackoff = config.MinimumFailureBackoff;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                Logger.PollFailed(logger, outboxName, exception);
                activity?.SetStatus(ActivityStatusCode.Error, exception.Message);
                delay = AddJitter(failureBackoff, config.MaximumFailureBackoff);
                failureBackoff = TimeSpan.FromTicks(Math.Min(
                    config.MaximumFailureBackoff.Ticks,
                    Math.Max(1, failureBackoff.Ticks * 2)));
            }
            finally
            {
                pollDuration.Stop();
                PollDurationHistogram.Record(pollDuration.Elapsed.TotalSeconds, metricTags);
                activity?.Stop();
            }

            try
            {
                await DelayAsync(delay, timeProvider, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
        }
    }

    private static TimeSpan AddJitter(TimeSpan delay, TimeSpan maximum)
    {
        var scale = 0.8 + JitterRandom.Value!.NextDouble() * 0.4;
        return TimeSpan.FromTicks(Math.Min(maximum.Ticks, Math.Max(1, (long)(delay.Ticks * scale))));
    }

    private static Task DelayAsync(TimeSpan delay, TimeProvider timeProvider, CancellationToken cancellationToken)
    {
#if NET8_0_OR_GREATER
        return Task.Delay(delay, timeProvider, cancellationToken);
#else
        return Task.Delay(delay, cancellationToken);
#endif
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
        message.Metadata[MetadataName.OutboxEntryAttempts] = entry.Attempts;
        message.Metadata[MetadataName.OutboxClaimToken] = entry.ClaimToken;
        AttemptsHistogram.Record(entry.Attempts, metricTags);
        var confirming = confirmingPublications.Contains((outbox, entry.PublicationName));
        TaskCompletionSource<bool>? confirmationCompletion = null;
        if (confirming)
        {
            confirmationCompletion = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            _pendingConfirmations[(outbox, entry.Id, entry.ClaimToken)] = confirmationCompletion;
        }

        using var publishTimeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        publishTimeout.CancelAfter(outbox.Configuration.PublishTimeout);

        try
        {
            var work = PublishCoreAsync(
                outbox, entry, dispatcher, timeProvider, confirming,
                confirmationCompletion, publishTimeout.Token, cancellationToken);
            await RunWithHeartbeatAsync(outbox, entry, work, timeProvider, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (OperationCanceledException) when (publishTimeout.IsCancellationRequested)
        {
            var exception = new TimeoutException(
                $"Publishing outbox entry '{entry.Id}' exceeded {outbox.Configuration.PublishTimeout}.");
            await HandlePublishFailureAsync(
                outbox, entry.Id, entry.ClaimToken, entry.Attempts, message, exception, true,
                timeProvider, metricTags, cancellationToken);
        }
        catch (Exception exception)
        {
            await HandlePublishFailureAsync(
                outbox, entry.Id, entry.ClaimToken, entry.Attempts, message, exception, false,
                timeProvider, metricTags, cancellationToken);
        }
        finally
        {
            if (confirming &&
                _pendingConfirmations.TryRemove((outbox, entry.Id, entry.ClaimToken), out var completion))
            {
                completion.TrySetResult(false);
            }
        }
    }

    private async Task PublishCoreAsync(
        IOutbox outbox,
        OutboxEntry entry,
        IDispatcher dispatcher,
        TimeProvider timeProvider,
        bool confirming,
        TaskCompletionSource<bool>? confirmationCompletion,
        CancellationToken publishCancellationToken,
        CancellationToken cancellationToken)
    {
        await dispatcher.PostAsync(
            entry.Message,
            new AmanhecerContext { RoutingKey = entry.RoutingKey },
            publishCancellationToken);

        if (confirming)
        {
            await confirmationCompletion!.Task;
            return;
        }

        await outbox.MarkAsPublishedAsync(
            entry.Id, entry.ClaimToken, timeProvider.GetUtcNow(), cancellationToken);
        PublishedCounter.Add(1, new KeyValuePair<string, object?>("amanhecer.outbox.name", outbox.GetType().Name));
    }

    private async Task RunWithHeartbeatAsync(
        IOutbox outbox,
        OutboxEntry entry,
        Task work,
        TimeProvider timeProvider,
        CancellationToken cancellationToken)
    {
        var interval = outbox.Configuration.ClaimHeartbeatInterval ??
                       TimeSpan.FromTicks(Math.Max(1, outbox.Configuration.VisibilityTimeout.Ticks / 3));

        while (!work.IsCompleted)
        {
            await DelayAsync(interval, timeProvider, cancellationToken);
            if (work.IsCompleted)
            {
                break;
            }

            var renewed = await outbox.RenewClaimsAsync(
                [entry.Id], entry.ClaimToken, timeProvider.GetUtcNow().Add(outbox.Configuration.VisibilityTimeout),
                cancellationToken);
            if (renewed != 1)
            {
                throw new InvalidOperationException(
                    $"The outbox claim for entry '{entry.Id}' could not be renewed because another publisher owns it.");
            }
        }

        await work;
    }

    private async Task HandlePublishFailureAsync(
        IOutbox outbox,
        Guid entryId,
        Guid claimToken,
        int attempts,
        Message message,
        Exception exception,
        bool timedOut,
        TimeProvider timeProvider,
        KeyValuePair<string, object?>[] metricTags,
        CancellationToken cancellationToken)
    {
        PublishFailedCounter.Add(1, metricTags);
        if (timedOut)
        {
            PublishTimeoutCounter.Add(1, metricTags);
        }

        if (outbox.Configuration.MaxAttempts > 0 && attempts >= outbox.Configuration.MaxAttempts)
        {
            await outbox.MarkAsFailedAsync(
                entryId, claimToken, exception.ToString(), timeProvider.GetUtcNow(), cancellationToken);
            TerminallyFailedCounter.Add(1, metricTags);
            Logger.MessageTerminal(logger, outbox.GetType().Name, message.Id, attempts, exception);
            return;
        }

        Logger.MessagePublishFailed(logger, outbox.GetType().Name, message.Id, exception);
    }

    private static async Task RecordStatisticsAsync(
        IOutbox outbox,
        TimeProvider timeProvider,
        KeyValuePair<string, object?>[] metricTags,
        CancellationToken cancellationToken)
    {
        var statistics = await outbox.GetStatisticsAsync(cancellationToken);
        PendingHistogram.Record(statistics.PendingCount, metricTags);
        TerminalHistogram.Record(statistics.TerminallyFailedCount, metricTags);
        if (statistics.OldestPendingAt.HasValue)
        {
            var age = timeProvider.GetUtcNow() - statistics.OldestPendingAt.Value;
            OldestPendingAgeHistogram.Record(Math.Max(0, age.TotalSeconds), metricTags);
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
            "Outbox message {MessageId} in {OutboxName} reached {Attempts} attempts and was marked as terminally failed")]
        public static partial void MessageTerminal(
            ILogger logger, string outboxName, string messageId, int attempts, Exception exception);

        [LoggerMessage(LogLevel.Error,
            "Failed to poll the outbox {OutboxName} for pending messages")]
        public static partial void PollFailed(ILogger logger, string outboxName, Exception exception);

        [LoggerMessage(LogLevel.Error,
            "The broker did not confirm a publish from outbox {OutboxName}; the message will be produced again")]
        public static partial void PublishConfirmationFailed(ILogger logger, string outboxName, Exception? exception);
    }
}
