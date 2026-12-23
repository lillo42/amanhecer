using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Abstractions.Messaging.Transactions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Amanhecer.Extensions.Hosting;

/// <summary>
/// Background service that periodically deletes outbox entries whose retention period has
/// elapsed, for every outbox configured with cleanup. Runs one deletion loop per outbox,
/// each pacing itself by the configured batch delay.
/// </summary>
/// <param name="provider">The service provider used to discover the outboxes to clean up.</param>
/// <param name="logger">The logger to write cleanup activity to.</param>
public partial class OutboxCleanHostedService(IServiceProvider provider, ILogger<OutboxCleanHostedService> logger)
    : IHostedService
{
    private CancellationTokenSource? _cancellationTokenSource;
    private IEnumerable<Task>? _backgroundTasks;

    /// <summary>
    /// Collects every outbox registered on the gateways that has cleanup enabled and
    /// starts a deletion loop for each.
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

        _cancellationTokenSource = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _backgroundTasks = outboxes
            .Where(outbox => outbox.Configuration.Cleanup != null)
            .Select(outbox => DeleteAsync(outbox, _cancellationTokenSource.Token))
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

    private async Task DeleteAsync(IOutbox outbox, CancellationToken cancellationToken)
    {
        var config = outbox.Configuration.Cleanup!;
        var outboxName = outbox.GetType().Name;
        while (!cancellationToken.IsCancellationRequested)
        {
            ITransaction? transaction = null;
            try
            {
                var deleteBefore = DateTimeOffset.UtcNow.Add(-config.RetentionPeriod);
                transaction = await outbox.TransactionManager.BeginAsync(cancellationToken);

                await outbox.CleanupAsync(deleteBefore, config.DeleteBatchSize, transaction, cancellationToken);
                await transaction.CommitAsync(cancellationToken);

                Logger.BatchDeleted(logger, outboxName, config.DeleteBatchSize, deleteBefore);

                await Task.Delay(config.DeleteBatchDelay, cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                await RollbackAsync(transaction, outboxName);
                break;
            }
            catch (Exception exception)
            {
                // Roll back so the failed batch leaves no transaction open and the loop can
                // carry on with a fresh one; a failure to begin (for instance when the
                // database is unreachable) has no transaction to roll back.
                await RollbackAsync(transaction, outboxName);
                Logger.CleanupFailed(logger, outboxName, exception);
            }
            finally
            {
                // The transaction owns the connection it was begun on: releasing it here
                // stops the loop from leaking one connection per batch.
                await DisposeAsync(transaction, outboxName);
            }
        }
    }


    private async Task RollbackAsync(ITransaction? transaction, string outboxName)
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
            Logger.CleanupRollbackFailed(logger, outboxName, exception);
        }
    }

    private async Task DisposeAsync(ITransaction? transaction, string outboxName)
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
            Logger.CleanupDisposeFailed(logger, outboxName, exception);
        }
    }

    private static partial class Logger
    {
        [LoggerMessage(LogLevel.Information,
            "Outbox cleanup started for {OutboxCount} outbox(es) with cleanup enabled")]
        public static partial void CleanupStarted(ILogger logger, int outboxCount);

        [LoggerMessage(LogLevel.Debug,
            "Deleted up to {BatchSize} published outbox entries before {Before} from outbox {OutboxName}")]
        public static partial void BatchDeleted(ILogger logger, string outboxName, int batchSize, DateTimeOffset before);

        [LoggerMessage(LogLevel.Error,
            "Failed to delete published outbox entries from outbox {OutboxName}")]
        public static partial void CleanupFailed(ILogger logger, string outboxName, Exception exception);

        [LoggerMessage(LogLevel.Warning,
            "Failed to roll back the cleanup transaction of outbox {OutboxName}")]
        public static partial void CleanupRollbackFailed(ILogger logger, string outboxName, Exception exception);

        [LoggerMessage(LogLevel.Warning,
            "Failed to dispose the cleanup transaction of outbox {OutboxName}")]
        public static partial void CleanupDisposeFailed(ILogger logger, string outboxName, Exception exception);
    }
}