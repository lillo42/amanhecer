using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Amanhecer.Extensions.Hosting;

/// <summary>
/// Background service that periodically deletes processed inbox entries whose retention
/// period has elapsed, for every inbox configured with cleanup. Runs one deletion loop
/// per inbox, each pacing itself by the configured batch delay.
/// </summary>
/// <param name="provider">The service provider used to discover the inboxes to clean up.</param>
/// <param name="logger">The logger to write cleanup activity to.</param>
public partial class InboxCleanHostedService(IServiceProvider provider, ILogger<InboxCleanHostedService> logger)
    : IHostedService
{
    private CancellationTokenSource? _cancellationTokenSource;
    private IEnumerable<Task>? _backgroundTasks;

    /// <summary>
    /// Collects every inbox registered on the gateways that has cleanup enabled and
    /// starts a deletion loop for each.
    /// </summary>
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        await StopAsync(cancellationToken);
        var inboxes = new HashSet<IInbox>();

        var gateways = provider.GetServices<IGateway>().ToArray();
        foreach (var gateway in gateways)
        {
            if (gateway.Inbox != null)
            {
                inboxes.Add(gateway.Inbox);
            }

            foreach (var subscription in gateway.Subscriptions)
            {
                if (subscription.Inbox != null)
                {
                    inboxes.Add(subscription.Inbox);
                }
            }
        }

        if (inboxes.Count == 0)
        {
            return;
        }

        _cancellationTokenSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _backgroundTasks = inboxes
            .Where(inbox => inbox.Configuration.Cleanup != null)
            .Select(inbox => DeleteAsync(inbox, _cancellationTokenSource.Token))
            .ToList();

        Logger.CleanupStarted(logger, _backgroundTasks.Count());
    }

    /// <summary>
    /// Cancels the deletion loops and waits for them to finish.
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

    private async Task DeleteAsync(IInbox inbox, CancellationToken cancellationToken)
    {
        var config = inbox.Configuration.Cleanup!;
        var inboxName = inbox.GetType().Name;
        while (!cancellationToken.IsCancellationRequested)
        {
            var deleteBefore = DateTimeOffset.UtcNow.Add(-config.RetentionPeriod);
            var transaction = await inbox.TransactionManager.BeginAsync(cancellationToken);

            try
            {
                await inbox.CleanupAsync(deleteBefore, config.DeleteBatchSize, transaction, cancellationToken);
                await transaction.CommitAsync(cancellationToken);

                Logger.BatchDeleted(logger, inboxName, config.DeleteBatchSize, deleteBefore);

                await Task.Delay(config.DeleteBatchDelay, cancellationToken);
            }
            catch (OperationCanceledException)
            {
                await transaction.RollbackAsync(cancellationToken);
                break;
            }
            catch (Exception exception)
            {
                await transaction.RollbackAsync(cancellationToken);
                Logger.CleanupFailed(logger, inboxName, exception);
            }
        }
    }

    private static partial class Logger
    {
        [LoggerMessage(LogLevel.Information,
            "Inbox cleanup started for {InboxCount} inbox(es) with cleanup enabled")]
        public static partial void CleanupStarted(ILogger logger, int inboxCount);

        [LoggerMessage(LogLevel.Debug,
            "Deleted up to {BatchSize} processed inbox entries before {Before} from inbox {InboxName}")]
        public static partial void BatchDeleted(ILogger logger, string inboxName, int batchSize, DateTimeOffset before);

        [LoggerMessage(LogLevel.Error,
            "Failed to delete processed inbox entries from inbox {InboxName}")]
        public static partial void CleanupFailed(ILogger logger, string inboxName, Exception exception);
    }
}