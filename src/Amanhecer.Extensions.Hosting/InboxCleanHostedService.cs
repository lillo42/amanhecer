using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Abstractions.Messaging.Transactions;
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
            ITransaction? transaction = null;
            try
            {
                var deleteBefore = DateTimeOffset.UtcNow.Add(-config.RetentionPeriod);
                transaction = await inbox.TransactionManager.BeginAsync(cancellationToken);

                await inbox.CleanupAsync(deleteBefore, config.DeleteBatchSize, transaction, cancellationToken);
                await transaction.CommitAsync(cancellationToken);

                Logger.BatchDeleted(logger, inboxName, config.DeleteBatchSize, deleteBefore);

                await Task.Delay(config.DeleteBatchDelay, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                await RollbackAsync(transaction, inboxName);
                break;
            }
            catch (Exception exception)
            {
                // Roll back so the failed batch leaves no transaction open and the loop can
                // carry on with a fresh one; a failure to begin (for instance when the
                // database is unreachable) has no transaction to roll back.
                await RollbackAsync(transaction, inboxName);
                Logger.CleanupFailed(logger, inboxName, exception);
            }
            finally
            {
                // The transaction owns the connection it was begun on: releasing it here
                // stops the loop from leaking one connection per batch.
                await DisposeAsync(transaction, inboxName);
            }
        }
    }

    // Rolls the transaction back, swallowing failures: on a broken connection the rollback
    // fails as well, and the cleanup loop must keep running. The token is deliberately
    // CancellationToken.None — on shutdown the ambient token is already cancelled and a
    // rollback issued with it would throw instead of running.
    private async Task RollbackAsync(ITransaction? transaction, string inboxName)
    {
        if (transaction == null)
        {
            return;
        }

        try
        {
            await transaction.RollbackAsync(CancellationToken.None);
        }
        catch (Exception exception)
        {
            Logger.CleanupRollbackFailed(logger, inboxName, exception);
        }
    }

    private async Task DisposeAsync(ITransaction? transaction, string inboxName)
    {
        if (transaction == null)
        {
            return;
        }

        try
        {
            if (transaction is IAsyncDisposable asyncDisposable)
            {
                await asyncDisposable.DisposeAsync();
            }
            else if (transaction is IDisposable disposable)
            {
                disposable.Dispose();
            }
        }
        catch (Exception exception)
        {
            Logger.CleanupDisposeFailed(logger, inboxName, exception);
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

        [LoggerMessage(LogLevel.Warning,
            "Failed to roll back the cleanup transaction of inbox {InboxName}")]
        public static partial void CleanupRollbackFailed(ILogger logger, string inboxName, Exception exception);

        [LoggerMessage(LogLevel.Warning,
            "Failed to dispose the cleanup transaction of inbox {InboxName}")]
        public static partial void CleanupDisposeFailed(ILogger logger, string inboxName, Exception exception);
    }
}