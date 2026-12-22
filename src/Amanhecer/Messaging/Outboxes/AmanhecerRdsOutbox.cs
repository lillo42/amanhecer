using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Net.Mime;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Extensions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Abstractions.Messaging.Transactions;
using Amanhecer.Messaging.Serializer;
using AmanhecerSerializerContext = Amanhecer.Messaging.Serializer.AmanhecerSerializerContext;

namespace Amanhecer.Messaging.Outboxes;

/// <summary>
/// Base class for an outbox stored in a relational database (RDS). Deposits are inserted
/// through a database command and treat unique-constraint violations as the
/// <see cref="OutboxStoreResponse.AlreadyInserted"/> signal, so a message deposited twice
/// within its retention window is stored once. Claims load the messages waiting to be
/// published and stamp them invisible to other publishers in one atomic step; publishing
/// a message deletes its entry, so the store holds the pending entries only and retention
/// is arbitrated by the cleanup on the entries' deposit time.
/// </summary>
/// <remarks>
/// The class carries the flow — transaction validation, the claim's commit-before-publish
/// lifecycle, the response mapping and the round-trip of a message through its persisted
/// <see cref="StoreMessage"/> shape — over any ADO.NET provider. The subclasses provide
/// the commands, and thereby the dialect: a claim command must return rows whose first
/// column is the message id and whose second column is the serialized message payload, as
/// text, oldest entry first.
/// </remarks>
public abstract class AmanhecerRdsOutbox(AmanhecerRdsOutboxConfiguration configuration) : IOutbox
{
    private AmanhecerRdsOutboxConfiguration _configuration = configuration;

    /// <inheritdoc cref="IOutbox.TransactionManager"/>
    public abstract ITransactionManager TransactionManager { get; set; }

    /// <summary>
    /// Gets the configuration of the outbox, including the connection string, schema and
    /// table.
    /// </summary>
    public AmanhecerRdsOutboxConfiguration Configuration => _configuration;

    OutboxConfiguration IOutbox.Configuration
    {
        get => _configuration;
        set => _configuration = value as AmanhecerRdsOutboxConfiguration
            ?? throw new ArgumentException(
                $"The configuration must be an '{nameof(AmanhecerRdsOutboxConfiguration)}', but got " +
                $"'{value.GetType().Name}'.",
                nameof(value));
    }

    /// <inheritdoc cref="IOutbox.DepositAsync"/>
    /// <remarks>
    /// The deposit runs under the given <see cref="IRdsTransaction"/>, so the entry
    /// commits together with the handling it belongs to. The publication the message is
    /// deposited for is resolved from the message's metadata, as the in-memory outbox
    /// does.
    /// </remarks>
    public async ValueTask<OutboxStoreResponse> DepositAsync(Message message, ITransaction transaction,
        CancellationToken cancellationToken = default)
    {
        if (transaction is not IRdsTransaction rdsTransaction)
        {
            throw new ArgumentException(
                $"The transaction must be an '{nameof(IRdsTransaction)}', but got " +
                $"'{transaction.GetType().Name}'. Ensure the outbox is used with a transaction " +
                "begun by its transaction manager.",
                nameof(transaction));
        }

        var publication = message.GetRequiredMetadata<IPublication>(MetadataName.Publication);

        try
        {
#if NETFRAMEWORK || NETSTANDARD
            using var command = CreateDepositCommand(rdsTransaction.Connection, message, publication);
#else
            await using var command = CreateDepositCommand(rdsTransaction.Connection, message, publication);
#endif
            command.CommandTimeout = Configuration.CommandTimeout;
            command.Transaction = rdsTransaction.Transaction;

            var affected = await command.ExecuteNonQueryAsync(cancellationToken);

            return affected == 0 ? OutboxStoreResponse.AlreadyInserted : OutboxStoreResponse.Inserted;
        }
        catch (Exception e) when (IsDuplicated(e))
        {
            return OutboxStoreResponse.AlreadyInserted;
        }
    }

    /// <inheritdoc cref="IOutbox.GetMessagesToBePublishAsync"/>
    /// <remarks>
    /// The claim runs under a transaction begun by the outbox's transaction manager — the
    /// operation takes no ambient transaction, because the claim must commit before the
    /// messages are posted: a crashed or failing publisher leaves its rows claimed until
    /// <paramref name="invisibleUntil"/> passes, when they become eligible again. The
    /// claim command is expected to stamp the loaded entries invisible to other
    /// publishers in the same step, so concurrent publish loops never load and post the
    /// same message twice.
    /// </remarks>
    public async ValueTask<IEnumerable<Message>> GetMessagesToBePublishAsync(DateTimeOffset invisibleUntil,
        int batchSize, CancellationToken cancellationToken = default)
    {
        var transaction = await TransactionManager.BeginAsync(cancellationToken);

        try
        {
            if (transaction is not IRdsTransaction rdsTransaction)
            {
                throw new ArgumentException(
                    $"The transaction must be an '{nameof(IRdsTransaction)}', but got " +
                    $"'{transaction.GetType().Name}'. Ensure the outbox is used with a transaction " +
                    "manager that begins database transactions.",
                    nameof(transaction));
            }

            var messages = new List<Message>();

#if NETFRAMEWORK || NETSTANDARD
            using (var command = CreateClaimCommand(rdsTransaction, invisibleUntil, batchSize))
#else
            await using (var command = CreateClaimCommand(rdsTransaction, invisibleUntil, batchSize))
#endif
            {
                command.CommandTimeout = Configuration.CommandTimeout;

#if NETFRAMEWORK || NETSTANDARD
                using var reader = await command.ExecuteReaderAsync(cancellationToken);
#else
                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
#endif
                while (await reader.ReadAsync(cancellationToken))
                {
                    messages.Add(ToMessage(DeserializeStoreMessage(reader)));
                }
            }

            await transaction.CommitAsync(cancellationToken);

            return messages;
        }
        catch
        {
            await transaction.RollbackAsync(CancellationToken.None);
            throw;
        }
        finally
        {
            await DisposeAsync(transaction);
        }
    }

    /// <inheritdoc cref="IOutbox.MarkAsPublishedAsync"/>
    /// <remarks>
    /// The entry is deleted, so it is not loaded again: the store holds the pending
    /// entries only. The removal is applied immediately and participates in no
    /// transaction — removal is idempotent, so deleting a missing entry affects no rows
    /// and succeeds.
    /// </remarks>
    public async ValueTask MarkAsPublishedAsync(string messageId, CancellationToken cancellationToken = default)
    {
        var transaction = await TransactionManager.BeginAsync(cancellationToken);

        try
        {
            if (transaction is not IRdsTransaction rdsTransaction)
            {
                throw new ArgumentException(
                    $"The transaction must be an '{nameof(IRdsTransaction)}', but got " +
                    $"'{transaction.GetType().Name}'. Ensure the outbox is used with a transaction " +
                    "manager that begins database transactions.",
                    nameof(transaction));
            }

#if NETFRAMEWORK || NETSTANDARD
            using (var command = CreateMarkPublishedCommand(rdsTransaction, messageId))
#else
            await using (var command = CreateMarkPublishedCommand(rdsTransaction, messageId))
#endif
            {
                command.CommandTimeout = Configuration.CommandTimeout;
                await command.ExecuteNonQueryAsync(cancellationToken);
            }

            await transaction.CommitAsync(cancellationToken);
        }
        catch
        {
            await transaction.RollbackAsync(CancellationToken.None);
            throw;
        }
        finally
        {
            await DisposeAsync(transaction);
        }
    }

    /// <inheritdoc cref="IOutbox.CleanupAsync"/>
    /// <remarks>
    /// Entries are deleted by their deposit time, whatever their claim or publication
    /// state: an entry older than the retention window that was never confirmed published
    /// is dropped as well — the visibility claim and the attempts counter are the signals
    /// a caller uses to notice the gap.
    /// </remarks>
    public async ValueTask CleanupAsync(DateTimeOffset before, int batchSize, ITransaction transaction,
        CancellationToken cancellationToken = default)
    {
        if (transaction is not IRdsTransaction rdsTransaction)
        {
            throw new ArgumentException(
                $"The transaction must be an '{nameof(IRdsTransaction)}', but got " +
                $"'{transaction.GetType().Name}'. Ensure the outbox is used with a transaction " +
                "begun by its transaction manager.",
                nameof(transaction));
        }

#if NETFRAMEWORK || NETSTANDARD
        using var command = CreateCleanupCommand(rdsTransaction, before, batchSize);
#else
        await using var command = CreateCleanupCommand(rdsTransaction, before, batchSize);
#endif
        command.CommandTimeout = Configuration.CommandTimeout;
        command.Transaction = rdsTransaction.Transaction;

        await command.ExecuteNonQueryAsync(cancellationToken);
    }

    /// <summary>
    /// Creates the command that inserts the message into the outbox table, bound to the
    /// given connection. The insert must treat an already-recorded
    /// <c>(publication, message id)</c> pair as a no-op, so the duplicate surfaces as
    /// zero affected rows or as the exception <see cref="IsDuplicated"/> recognizes.
    /// </summary>
    /// <param name="connection">The connection the command is executed on.</param>
    /// <param name="message">The outgoing message being recorded.</param>
    /// <param name="publication">The publication the message is deposited for.</param>
    /// <returns>The command that inserts the outbox entry.</returns>
    protected abstract DbCommand CreateDepositCommand(DbConnection connection, Message message, IPublication publication);

    /// <summary>
    /// Creates the command that claims the messages waiting to be published, bound to the
    /// claim transaction. The command must stamp the loaded entries invisible to other
    /// publishers until <paramref name="invisibleUntil"/> in the same step, and return
    /// rows whose first column is the message id and whose second column is the
    /// serialized message payload, as text, oldest entry first.
    /// </summary>
    /// <param name="transaction">The transaction the claim runs under.</param>
    /// <param name="invisibleUntil">The instant the claimed entries stay invisible to
    /// other publishers until.</param>
    /// <param name="batchSize">The maximum number of entries to claim in this command.</param>
    /// <returns>The command that claims and returns the outbox entries.</returns>
    protected abstract DbCommand CreateClaimCommand(IRdsTransaction transaction, DateTimeOffset invisibleUntil, int batchSize);

    /// <summary>
    /// Creates the command that deletes the outbox entry of a published message, bound to
    /// the given transaction.
    /// </summary>
    /// <param name="transaction">The transaction the deletion runs under.</param>
    /// <param name="messageId">The id of the message that was published.</param>
    /// <returns>The command that deletes the outbox entry.</returns>
    protected abstract DbCommand CreateMarkPublishedCommand(IRdsTransaction transaction, string messageId);

    /// <summary>
    /// Creates the command that deletes outbox entries deposited before
    /// <paramref name="before"/>, limited to <paramref name="batchSize"/> entries, bound
    /// to the given transaction.
    /// </summary>
    /// <param name="transaction">The transaction the deletion runs under.</param>
    /// <param name="before">The instant before which entries become eligible for deletion.</param>
    /// <param name="batchSize">The maximum number of entries to remove in this command.</param>
    /// <returns>The command that deletes the outbox entries.</returns>
    protected abstract DbCommand CreateCleanupCommand(IRdsTransaction transaction, DateTimeOffset before, int batchSize);

    /// <summary>
    /// Determines whether the exception thrown by the deposit represents a duplicate
    /// outbox entry (for example a unique-constraint violation on the publication and
    /// message id).
    /// </summary>
    /// <param name="ex">The exception thrown while inserting the outbox entry.</param>
    /// <returns><c>true</c> when the exception means the message was already recorded.</returns>
    protected abstract bool IsDuplicated(Exception ex);

    // Deserializes the claimed row's payload back into the persisted message shape: the
    // second column of the claim command's result, as text.
    private static StoreMessage DeserializeStoreMessage(DbDataReader reader)
    {
        var payload = reader.GetString(1);

        return JsonSerializer.Deserialize(payload, AmanhecerSerializerContext.Default.StoreMessage)
            ?? throw new InvalidOperationException(
                "The outbox entry payload deserialized to null, which the message shape does " +
                "not allow; the entry is likely corrupted or was written by an incompatible version.");
    }

    // Rebuilds the message from its persisted shape. The message metadata — notably the
    // publication stamp set on deposit — is process-local and is not restored.
    private static Message ToMessage(StoreMessage store)
    {
        var headers = new Dictionary<string, object?>(store.Headers.Count);
        foreach (var header in store.Headers)
        {
            headers[header.Key] = header.Value;
        }

        return new Message
        {
            Baggage = store.Baggage is { Length: > 0 } baggage ? Baggage.FromString(baggage) : null,
            ContentEncoding = store.ContentEncoding,
            ContentType = new ContentType(store.ContentType),
            CorrelationId = store.CorrelationId,
            DataRef = store.DataRef,
            DataSchema = store.DataSchema,
            Headers = headers,
            Id = store.Id,
            Payload = store.Payload,
            PartitionKey = store.PartitionKey,
            ReplyTo = store.ReplyTo,
            Source = store.Source,
            SpecVersion = store.SpecVersion,
            Subject = store.Subject,
            Time = store.Time,
            TraceParent = store.TraceParent,
            TraceState = store.TraceState is { Length: > 0 } traceState ? TraceState.FromString(traceState) : null,
            Type = store.Type
        };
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
