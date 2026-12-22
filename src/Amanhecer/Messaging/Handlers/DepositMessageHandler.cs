using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Abstractions.Messaging.Transactions;

namespace Amanhecer.Messaging.Handlers;

/// <summary>
/// The handler that records requests as outbox entries instead of producing them: resolves
/// the publication for the routing key the message was deposited with and records the message
/// in the outbox configured for that publication — under the ambient transaction when one
/// flows, otherwise under a transaction begun and committed by the deposit itself.
/// </summary>
/// <param name="publicationFinder">The finder used to resolve the publication for the routing key.</param>
/// <param name="transactionAccessor">The accessor used to join the ambient transaction, if any.</param>
public class DepositMessageHandler(IPublicationFinder publicationFinder, ITransactionAccessor transactionAccessor)
    : RequestHandler<Message>
{
    /// <inheritdoc />
    public override async ValueTask HandleAsync(Message request, AmanhecerContext context,
        CancellationToken cancellationToken = default)
    {
        var publicationRoutingKey = context.GetRequiredMetadata<string>(MetadataName.PublicationRoutingKey);

        IPublication publication;
        try
        {
            publication = publicationFinder.Find(publicationRoutingKey);
        }
        catch (KeyNotFoundException exception)
        {
            throw new InvalidOperationException(
                $"No publication is configured for the routing key '{publicationRoutingKey}'. " +
                "Declare a publication for the message type's routing key on a messaging gateway.",
                exception);
        }

        var outbox = publication.Outbox
            ?? throw new InvalidOperationException(
                $"The publication '{publication.Name}' declares no outbox, so the message " +
                "cannot be deposited. Configure an outbox on the gateway or the publication.");

        // The outbox keys its entries by publication and message id, so the publication the
        // deposit was resolved through is stamped on the message itself.
        request.Metadata[MetadataName.Publication] = publication;

        // A transaction begun by the deposit is committed (and disposed) here, so the entry
        // becomes visible to the outbox publisher right away; the ambient transaction is left
        // to its owner, so the entry commits together with the handling it belongs to.
        var transaction = transactionAccessor.Transaction;
        var ownsTransaction = false;

        if (transaction == null)
        {
            transaction = await outbox.TransactionManager.BeginAsync(cancellationToken)
                .ConfigureAwait(context.ContinueOnCapturedContext);
            ownsTransaction = true;
        }

        try
        {
            await outbox.DepositAsync(request, transaction, cancellationToken)
                .ConfigureAwait(context.ContinueOnCapturedContext);

            if (ownsTransaction)
            {
                await transaction.CommitAsync(cancellationToken)
                    .ConfigureAwait(context.ContinueOnCapturedContext);
            }
        }
        catch
        {
            // Roll back so the failed deposit leaves no transaction open; the ambient
            // transaction is left to its owner, who rolls it back on failure.
            if (ownsTransaction)
            {
                await transaction.RollbackAsync(CancellationToken.None);
            }

            throw;
        }
        finally
        {
            // The transaction owns the connection it was begun on: releasing it here stops a
            // standalone deposit from leaking one connection per call.
            if (ownsTransaction)
            {
                try
                {
                    await DisposeAsync(transaction).ConfigureAwait(context.ContinueOnCapturedContext);
                }
                catch
                {
                    // A dispose failure is swallowed: the deposit either committed or rolled
                    // back, so there is nothing left to salvage, and the failure must not
                    // mask the outcome of the deposit itself.
                }
            }
        }
    }

    private static async ValueTask DisposeAsync(ITransaction transaction)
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
}
