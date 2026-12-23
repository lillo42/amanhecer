using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Globalization;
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
/// until retention cleanup removes the previous entry is stored once. Claims load unpublished messages
/// and stamp them invisible to other publishers in one atomic step. Publication records an
/// application timestamp, and retention cleanup removes entries by that publication time.
/// </summary>
/// <remarks>
/// The class carries the flow — transaction validation, the claim's commit-before-publish
/// lifecycle, the response mapping and the round-trip of a message through its persisted
/// <see cref="StoreMessage"/> shape — over any ADO.NET provider. The subclasses provide
/// the commands, and thereby the dialect: a claim command returns the entry id, publication
/// name, routing key, claim token, attempt count and serialized message payload, oldest entry first.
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
    public async ValueTask<IEnumerable<OutboxEntry>> GetMessagesToBePublishAsync(
        DateTimeOffset now, DateTimeOffset invisibleUntil,
        int batchSize, CancellationToken cancellationToken = default)
    {
        var claimToken = Uuid.NewGuid();
        var transaction = await BeginClaimTransactionAsync(cancellationToken);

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

            var entries = await ClaimAsync(rdsTransaction, claimToken, now, invisibleUntil, batchSize, cancellationToken);

            await transaction.CommitAsync(cancellationToken);

            return entries;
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
    /// The entry is stamped with the supplied application time, so it is not claimed again.
    /// Marking an already-published or missing entry affects no rows and succeeds.
    /// </remarks>
    public async ValueTask MarkAsPublishedAsync(
        Guid id, Guid claimToken, DateTimeOffset publishedAt, CancellationToken cancellationToken = default)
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
            using (var command = CreateMarkPublishedCommand(rdsTransaction, id, claimToken, publishedAt))
#else
            await using (var command = CreateMarkPublishedCommand(rdsTransaction, id, claimToken, publishedAt))
#endif
            {
                command.CommandTimeout = Configuration.CommandTimeout;
                command.Transaction = rdsTransaction.Transaction;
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

    /// <inheritdoc cref="IOutbox.RenewClaimsAsync"/>
    public async ValueTask<int> RenewClaimsAsync(
        IReadOnlyCollection<Guid> ids, Guid claimToken, DateTimeOffset invisibleUntil,
        CancellationToken cancellationToken = default)
    {
        if (ids.Count == 0)
        {
            return 0;
        }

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

            int renewed;
#if NETFRAMEWORK || NETSTANDARD
            using (var command = CreateRenewClaimsCommand(rdsTransaction, ids, claimToken, invisibleUntil))
#else
            await using (var command = CreateRenewClaimsCommand(rdsTransaction, ids, claimToken, invisibleUntil))
#endif
            {
                command.CommandTimeout = Configuration.CommandTimeout;
                command.Transaction = rdsTransaction.Transaction;
                renewed = await command.ExecuteNonQueryAsync(cancellationToken);
            }

            await transaction.CommitAsync(cancellationToken);
            return renewed;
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

    /// <inheritdoc cref="IOutbox.MarkAsFailedAsync"/>
    public async ValueTask MarkAsFailedAsync(
        Guid id, Guid claimToken, string error, DateTimeOffset failedAt, CancellationToken cancellationToken = default)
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
            using (var command = CreateMarkFailedCommand(rdsTransaction, id, claimToken, error, failedAt))
#else
            await using (var command = CreateMarkFailedCommand(rdsTransaction, id, claimToken, error, failedAt))
#endif
            {
                command.CommandTimeout = Configuration.CommandTimeout;
                command.Transaction = rdsTransaction.Transaction;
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

    /// <inheritdoc cref="IOutbox.GetStatisticsAsync"/>
    public async ValueTask<OutboxStatistics> GetStatisticsAsync(CancellationToken cancellationToken = default)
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

            OutboxStatistics statistics;
#if NETFRAMEWORK || NETSTANDARD
            using (var command = CreateStatisticsCommand(rdsTransaction))
#else
            await using (var command = CreateStatisticsCommand(rdsTransaction))
#endif
            {
                command.CommandTimeout = Configuration.CommandTimeout;
                command.Transaction = rdsTransaction.Transaction;
#if NETFRAMEWORK || NETSTANDARD
                using var reader = await command.ExecuteReaderAsync(cancellationToken);
#else
                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
#endif
                if (!await reader.ReadAsync(cancellationToken))
                {
                    throw new InvalidOperationException("The outbox statistics query returned no row.");
                }

                statistics = new OutboxStatistics(
                    Convert.ToInt64(reader.GetValue(0), CultureInfo.InvariantCulture),
                    Convert.ToInt64(reader.GetValue(1), CultureInfo.InvariantCulture),
                    reader.IsDBNull(2) ? null : GetDateTimeOffset(reader.GetValue(2)));
            }

            await transaction.CommitAsync(cancellationToken);
            return statistics;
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
    /// Only published entries whose application publication timestamp precedes the cutoff
    /// are deleted. Pending entries remain stored regardless of age.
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
    /// Begins the transaction used to claim entries. Providers with multi-statement claims
    /// can override this to require a local transaction even when ordinary deposits do not.
    /// </summary>
    protected virtual ValueTask<ITransaction> BeginClaimTransactionAsync(CancellationToken cancellationToken)
    {
        return TransactionManager.BeginAsync(cancellationToken);
    }

    /// <summary>
    /// Claims and returns entries within the supplied transaction. The default implementation
    /// executes <see cref="CreateClaimCommand"/>; providers can override the complete operation
    /// when their SQL dialect requires multiple statements.
    /// </summary>
    protected virtual async ValueTask<IReadOnlyCollection<OutboxEntry>> ClaimAsync(
        IRdsTransaction transaction, Guid claimToken,
        DateTimeOffset now, DateTimeOffset invisibleUntil, int batchSize,
        CancellationToken cancellationToken)
    {
#if NETFRAMEWORK || NETSTANDARD
        using var command = CreateClaimCommand(transaction, claimToken, now, invisibleUntil, batchSize);
#else
        await using var command = CreateClaimCommand(transaction, claimToken, now, invisibleUntil, batchSize);
#endif
        command.CommandTimeout = Configuration.CommandTimeout;
        command.Transaction = transaction.Transaction;
        return await ExecuteClaimCommandAsync(command, cancellationToken);
    }

    /// <summary>
    /// Executes a command returning claimed rows in the standard relational outbox shape.
    /// </summary>
    protected async ValueTask<IReadOnlyCollection<OutboxEntry>> ExecuteClaimCommandAsync(
        DbCommand command, CancellationToken cancellationToken)
    {
        var entries = new List<OutboxEntry>();
#if NETFRAMEWORK || NETSTANDARD
        using var reader = await command.ExecuteReaderAsync(cancellationToken);
#else
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
#endif
        while (await reader.ReadAsync(cancellationToken))
        {
            entries.Add(ReadOutboxEntry(reader));
        }

        return entries;
    }

    /// <summary>
    /// Reads a claimed row containing id, publication name, attempts, payload, routing key
    /// and claim token in that order.
    /// </summary>
    protected static OutboxEntry ReadOutboxEntry(DbDataReader reader)
    {
        return new OutboxEntry(
            GetGuid(reader.GetValue(0)),
            reader.GetString(1),
            reader.GetString(4),
            GetGuid(reader.GetValue(5)),
            Convert.ToInt32(reader.GetValue(2), CultureInfo.InvariantCulture),
            StoreMessageConverter.ToMessage(DeserializeStoreMessage(reader)));
    }

    /// <summary>
    /// Converts the provider's persisted GUID representation to a <see cref="Guid"/>.
    /// </summary>
    protected static Guid GetGuid(object value)
    {
        return value switch
        {
            Guid guid => guid,
            string text => Guid.Parse(text),
            byte[] bytes => new Guid(bytes),
            _ => throw new InvalidOperationException(
                $"The outbox entry identifier has unsupported type '{value.GetType().Name}'.")
        };
    }

    /// <summary>
    /// Converts the provider's persisted timestamp representation to UTC.
    /// </summary>
    protected static DateTimeOffset GetDateTimeOffset(object value)
    {
        return value switch
        {
            DateTimeOffset timestamp => timestamp.ToUniversalTime(),
            DateTime timestamp when timestamp.Kind == DateTimeKind.Unspecified =>
                new DateTimeOffset(DateTime.SpecifyKind(timestamp, DateTimeKind.Utc)),
            DateTime timestamp => new DateTimeOffset(timestamp.ToUniversalTime(), TimeSpan.Zero),
            string text => DateTimeOffset.Parse(text, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
            long ticks => new DateTimeOffset(ticks, TimeSpan.Zero),
            _ => throw new InvalidOperationException(
                $"The outbox timestamp has unsupported type '{value.GetType().Name}'.")
        };
    }

    /// <summary>
    /// Creates the command that claims the messages waiting to be published, bound to the
    /// claim transaction. The command must stamp the loaded entries invisible to other
    /// publishers until <paramref name="invisibleUntil"/> in the same step, and return
    /// the entry id, publication name, attempt count and serialized payload, oldest entry first.
    /// </summary>
    /// <param name="transaction">The transaction the claim runs under.</param>
    /// <param name="claimToken">The token fencing the claimed entries.</param>
    /// <param name="now">The current application time used to find expired claims.</param>
    /// <param name="invisibleUntil">The instant the claimed entries stay invisible to
    /// other publishers until.</param>
    /// <param name="batchSize">The maximum number of entries to claim in this command.</param>
    /// <returns>The command that claims and returns the outbox entries.</returns>
    protected abstract DbCommand CreateClaimCommand(
        IRdsTransaction transaction, Guid claimToken,
        DateTimeOffset now, DateTimeOffset invisibleUntil, int batchSize);

    /// <summary>
    /// Creates the command that stamps an outbox entry as published, bound to the given transaction.
    /// </summary>
    /// <param name="transaction">The transaction the update runs under.</param>
    /// <param name="id">The stable identifier of the outbox entry.</param>
    /// <param name="claimToken">The token fencing the current claim.</param>
    /// <param name="publishedAt">The application timestamp to record.</param>
    /// <returns>The command that marks the outbox entry published.</returns>
    protected abstract DbCommand CreateMarkPublishedCommand(
        IRdsTransaction transaction, Guid id, Guid claimToken, DateTimeOffset publishedAt);

    /// <summary>
    /// Creates the command that renews entries owned by the current claim token.
    /// </summary>
    protected abstract DbCommand CreateRenewClaimsCommand(
        IRdsTransaction transaction, IReadOnlyCollection<Guid> ids,
        Guid claimToken, DateTimeOffset invisibleUntil);

    /// <summary>
    /// Creates the command that marks an entry as terminally failed.
    /// </summary>
    protected abstract DbCommand CreateMarkFailedCommand(
        IRdsTransaction transaction, Guid id, Guid claimToken, string error, DateTimeOffset failedAt);

    /// <summary>
    /// Creates the command returning pending count, terminal failure count and oldest pending timestamp.
    /// </summary>
    protected abstract DbCommand CreateStatisticsCommand(IRdsTransaction transaction);

    /// <summary>
    /// Creates the command that deletes outbox entries published before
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

    // Deserializes the claimed row's payload back into the persisted message shape.
    private static StoreMessage DeserializeStoreMessage(DbDataReader reader)
    {
        var payload = reader.GetString(3);

        return JsonSerializer.Deserialize(payload, AmanhecerSerializerContext.Default.StoreMessage)
            ?? throw new InvalidOperationException(
                "The outbox entry payload deserialized to null, which the message shape does " +
                "not allow; the entry is likely corrupted or was written by an incompatible version.");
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
