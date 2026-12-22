using System;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Abstractions.Messaging.Transactions;
#if !NETSTANDARD
using System.Transactions;
#endif
using Amanhecer.Messaging.Transactions;
using Microsoft.Extensions.Logging;

namespace Amanhecer.Messaging.Middlewares;

/// <summary>
/// Middleware that provides at-most-once processing through an inbox. When the consumed
/// message is recorded for the first time, the rest of the pipeline runs within the same
/// transaction as the inbox entry; duplicates are skipped, leaving the transaction to be
/// disposed (when owned) or committed by its outer scope.
/// </summary>
/// <param name="accessor">Accessor to the ambient transaction shared with the pipeline.</param>
/// <param name="logger">The logger to write the duplicate warnings to.</param>
public partial class InboxMiddleware(ITransactionAccessor accessor, ILogger<InboxMiddleware> logger) : IMiddleware
{
    /// <summary>
    /// Records the consumed message in the subscription's inbox and, when it has not been
    /// processed before, invokes the rest of the pipeline under the inbox transaction.
    /// </summary>
    /// <param name="context">The current pipeline context.</param>
    /// <param name="next">The next middleware in the pipeline.</param>
    /// <returns>A <see cref="ValueTask"/> that completes when the pipeline has run.</returns>
    public async ValueTask ExecuteAsync(AmanhecerContext context, Func<AmanhecerContext, ValueTask> next)
    {
        var subscription = context.GetMetadata<ISubscription>(MetadataName.Subscription);
        if (subscription?.Inbox == null || context.Request is not Message message)
        {
            await next(context).ConfigureAwait(context.ContinueOnCapturedContext);
            return;
        }

        var inbox = subscription.Inbox;

        await using var transaction = await GetOrCreateTransactionAsync(context, inbox)
            .ConfigureAwait(context.ContinueOnCapturedContext);

        var previous = accessor.Transaction;
        accessor.Transaction = transaction.Inner;

#if !NETSTANDARD
        var scope = transaction.Inner as AmanhecerTransactionScope;
        var previousAmbient = scope?.Ambient != null ? Transaction.Current : null;

        if (scope?.Ambient != null)
        {
            // Handler code that expects Transaction.Current — auto-enlisting commands, an
            // EF6 DbContext — joins the scope's transaction. The ambient context set
            // inside the awaited call that created the scope is not visible here, so it
            // is assigned explicitly and restored below.
            Transaction.Current = scope.Ambient;
        }
#endif

        try
        {
            var response = await inbox.StoreAsync(message, transaction.Inner, context.CancellationToken)
                .ConfigureAwait(context.ContinueOnCapturedContext);

            if (response == InboxStoreResponse.Inserted)
            {
                await next(context).ConfigureAwait(context.ContinueOnCapturedContext);
                await transaction.CommitAsync(context.CancellationToken)
                    .ConfigureAwait(context.ContinueOnCapturedContext);
            }
            else if (inbox.Configuration.OnDuplicate == InboxDuplicateAction.Throw)
            {
                // Duplicate handled as a failure: the catch below rolls the owned
                // transaction back and rethrows, leaving the message to the transport's
                // redelivery or dead-letter policy.
                throw new InboxDuplicateException(message.Id, subscription.Name);
            }
            else
            {
                // Duplicate: the inbox insert was rejected, so there is nothing to commit.
                // An owned transaction is rolled back by disposal below; a borrowed one is
                // left untouched for its outer scope.
                Logger.Duplicate(logger, message.Id, subscription.Name);
            }
        }
        catch (Exception exception)
        {
            // Log the handling failure, then roll back what this middleware owns so the
            // inbox insert is not left dangling until disposal; a borrowed transaction is
            // no-op'd by InnerTransaction and left to its outer scope. The rollback is
            // guarded so a failure on a broken connection cannot mask the original
            // exception. The token is deliberately CancellationToken.None: when the
            // failure is a cancellation, a rollback issued with the ambient token would
            // throw instead of running.
            Logger.Failure(logger, message.Id, subscription.Name, exception);
            await RollbackAsync(transaction, message.Id, subscription.Name)
                .ConfigureAwait(context.ContinueOnCapturedContext);
            throw;
        }
        finally
        {
#if !NETSTANDARD
            if (scope != null)
            {
                Transaction.Current = previousAmbient;
            }
#endif
            accessor.Transaction = previous;
        }
    }


    // Rolls the middleware's owned transaction back, swallowing failures: when the
    // original exception is a dead connection, the rollback fails the same way, and
    // letting it escape would replace the caller's actual error.
    private async Task RollbackAsync(InnerTransaction transaction, string messageId, string subscriptionName)
    {
        try
        {
            await transaction.RollbackAsync(CancellationToken.None);
        }
        catch (Exception rollbackException)
        {
            Logger.RollbackFailed(logger, messageId, subscriptionName, rollbackException);
        }
    }


    private ValueTask<InnerTransaction> GetOrCreateTransactionAsync(AmanhecerContext context, IInbox inbox)
    {
        // Borrowed transactions are owned by their outer scope: the inbox participates in
        // them but never commits or disposes them.
        var transaction = accessor.Transaction;
        if (transaction != null)
        {
            return new ValueTask<InnerTransaction>(new InnerTransaction(transaction, false, false));
        }

        var metadata = context.GetMetadata<TransactionMetadata>();
        if (metadata != null)
        {
            return new ValueTask<InnerTransaction>(new InnerTransaction(metadata.Transaction, false, false));
        }

        return new ValueTask<InnerTransaction>(CreateTransaction(inbox.TransactionManager, context.CancellationToken));

        static async Task<InnerTransaction> CreateTransaction(ITransactionManager inboxTransactionManager,
            CancellationToken cancellationToken)
        {
            var transaction = await inboxTransactionManager.BeginAsync(cancellationToken);
            return new InnerTransaction(transaction, true, true);
        }
    }

    private static partial class Logger
    {
        [LoggerMessage(LogLevel.Warning,
            "Duplicate message {MessageId} for subscription {SubscriptionName} was already processed and will be skipped")]
        public static partial void Duplicate(ILogger logger, string messageId, string subscriptionName);

        [LoggerMessage(LogLevel.Error,
            "Failed to process message {MessageId} for subscription {SubscriptionName}")]
        public static partial void Failure(ILogger logger, string messageId, string subscriptionName, Exception exception);

        [LoggerMessage(LogLevel.Warning,
            "Failed to roll back the transaction for message {MessageId} of subscription {SubscriptionName}")]
        public static partial void RollbackFailed(ILogger logger, string messageId, string subscriptionName, Exception exception);
    }

    /// <summary>
    /// Wraps the transaction used by the inbox pipeline, tracking whether the middleware
    /// owns the transaction (and therefore should commit and dispose it) or borrowed it
    /// from an outer scope.
    /// </summary>
    private class InnerTransaction : ITransaction, IAsyncDisposable, IDisposable
    {
        private readonly bool _shouldCommit;
        private readonly bool _shouldDispose;

        /// <summary>
        /// Initializes a new instance of the <see cref="InnerTransaction"/> class.
        /// </summary>
        /// <param name="inner">The underlying transaction to wrap.</param>
        /// <param name="shouldCommit">Whether the middleware should commit the transaction.</param>
        /// <param name="shouldDispose">Whether the middleware owns the transaction and should dispose it.</param>
        public InnerTransaction(ITransaction inner, bool shouldCommit, bool shouldDispose)
        {
            _shouldCommit = shouldCommit;
            _shouldDispose = shouldDispose;
            Inner = inner;
        }

        /// <summary>
        /// Gets the underlying transaction wrapped by this instance.
        /// </summary>
        public ITransaction Inner { get; }

        /// <inheritdoc cref="IDisposable.Dispose"/>
        public void Dispose()
        {
            var dispose = DisposeAsync();

            if (!dispose.IsCompletedSuccessfully)
            {
                dispose.GetAwaiter().GetResult();
            }
        }

        /// <summary>
        /// Disposes the underlying transaction when the middleware owns it.
        /// </summary>
        /// <returns>A <see cref="ValueTask"/> that completes when disposal has run.</returns>
        public async ValueTask DisposeAsync()
        {
            if (!_shouldDispose)
            {
                return;
            }

            if (Inner is IAsyncDisposable asyncDisposable)
            {
                await asyncDisposable.DisposeAsync();
            }
            else if (Inner is IDisposable disposable)
            {
                disposable.Dispose();
            }
        }

        /// <summary>
        /// Commits the underlying transaction when the middleware owns it; otherwise does
        /// nothing and leaves the commit to the outer scope.
        /// </summary>
        /// <param name="cancellationToken">A token to cancel the operation.</param>
        /// <returns>A <see cref="ValueTask"/> that completes when the commit has run.</returns>
        public async ValueTask CommitAsync(CancellationToken cancellationToken = default)
        {
            if (_shouldCommit)
            {
                await Inner.CommitAsync(cancellationToken);
            }
        }

        /// <summary>
        /// Rolls back the underlying transaction.
        /// </summary>
        /// <param name="cancellationToken">A token to cancel the operation.</param>
        /// <returns>A <see cref="ValueTask"/> that completes when the rollback has run.</returns>
        public async ValueTask RollbackAsync(CancellationToken cancellationToken = default)
        {
            if(_shouldCommit)
            {
                await Inner.RollbackAsync(cancellationToken);
            }
        }
    }
}