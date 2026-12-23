using System;
using System.Data.Common;
#if !NETSTANDARD
using System.Transactions;
#endif
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging.Transactions;
using IsolationLevel = System.Data.IsolationLevel;

namespace Amanhecer.Messaging.Transactions;

/// <summary>
/// Base class for an <see cref="ITransactionManager"/> backed by a relational database
/// (RDS). Opens a connection from a connection string and begins a database transaction
/// on it — or, when scoped, enlists the connection in a transaction scope
/// (<c>System.Transactions.TransactionScope</c>) instead, so <c>Transaction.Current</c>-
/// aware code joins the same commit.
/// </summary>
/// <param name="connectionString">The connection string used to open the connection.</param>
/// <param name="createTransaction">Whether to begin a database transaction on the opened connection.</param>
/// <param name="isolationLevel">The isolation level the database transaction is begun at.</param>
/// <param name="useTransactionScope">Whether to enlist the connection in a transaction scope
/// instead of beginning a command-bound database transaction.</param>
public abstract class AmanhecerRdsTransactionManager(
    string connectionString,
    bool createTransaction,
    IsolationLevel isolationLevel,
    bool useTransactionScope)
    : ITransactionManager
{
    /// <summary>
    /// Opens a connection and begins a database transaction on it — or enlists it in a
    /// transaction scope when the manager is configured to use one.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The newly started transaction: an <c>AmanhecerRdsTransaction</c>, or an
    /// <c>AmanhecerTransactionScope</c> when configured to use a scope.</returns>
    public async ValueTask<ITransaction> BeginAsync(CancellationToken cancellationToken = default)
    {
#if NETSTANDARD
        if (useTransactionScope)
        {
            throw new NotSupportedException(
                "Transaction scopes are not available on netstandard2.0; use the package on " +
                "a modern .NET target or .NET Framework instead.");
        }

        return await BeginRdsAsync(cancellationToken)
            .ConfigureAwait(false);
#else
        // The scope is created in this method's synchronous prefix, before the first
        // await: ambient context (AsyncLocal) set after a suspension is not visible to
        // the caller resuming this method, so creating it later would leave the caller
        // — and everything it dispatches — without Transaction.Current.
        var scope = useTransactionScope ? CreateScope() : null;

        try
        {
            var connection = await CreateConnectionAsync(connectionString)
                .ConfigureAwait(false);

            if (scope != null)
            {
                try
                {
                    // Explicit enlistment over auto-enlistment: the connection provider
                    // may not have enlisted the freshly opened connection on its own.
                    connection.EnlistTransaction(Transaction.Current);
                    return new AmanhecerTransactionScope(connection, scope);
                }
                catch
                {
                    // A failed enlistment leaves the scope unusable: dispose it so its
                    // transaction is released instead of lingering until finalization.
                    scope.Dispose();
                    throw;
                }
            }

            return await BeginRdsAsync(connection, cancellationToken)
                .ConfigureAwait(false);
        }
        catch
        {
            // The connection failed: the scope created above would otherwise linger
            // until finalization without ever being completed or disposed.
            scope?.Dispose();
            throw;
        }
#endif
    }

#if !NETSTANDARD
    /// <summary>
    /// Creates the transaction scope the connection is enlisted in. Must run in the
    /// synchronous prefix of <see cref="BeginAsync"/>, so the ambient transaction flows
    /// to the caller.
    /// </summary>
    private TransactionScope? CreateScope()
    {
        if (!useTransactionScope)
        {
            return null;
        }

        return new TransactionScope(
            TransactionScopeOption.Required,
            // The options apply when this scope is the root of the transaction; a scope
            // joining an ambient transaction adopts the root's settings.
            new TransactionOptions
            {
                IsolationLevel = ToTransactionsIsolationLevel(isolationLevel)
            },
            // Mandatory: without async flow the ambient transaction is invisible after
            // the first await, and the commit would complete a scope that is no longer
            // current.
            TransactionScopeAsyncFlowOption.Enabled);
    }

    /// <summary>
    /// Maps the <see cref="IsolationLevel"/> of the configuration to the
    /// <c>System.Transactions</c> one the transaction scope is begun with.
    /// </summary>
    private static System.Transactions.IsolationLevel ToTransactionsIsolationLevel(IsolationLevel isolationLevel)
    {
        return isolationLevel switch
        {
            IsolationLevel.Unspecified => System.Transactions.IsolationLevel.Unspecified,
            IsolationLevel.Chaos => System.Transactions.IsolationLevel.Chaos,
            IsolationLevel.ReadUncommitted => System.Transactions.IsolationLevel.ReadUncommitted,
            IsolationLevel.ReadCommitted => System.Transactions.IsolationLevel.ReadCommitted,
            IsolationLevel.RepeatableRead => System.Transactions.IsolationLevel.RepeatableRead,
            IsolationLevel.Serializable => System.Transactions.IsolationLevel.Serializable,
            IsolationLevel.Snapshot => System.Transactions.IsolationLevel.Snapshot,
            _ => throw new ArgumentOutOfRangeException(nameof(isolationLevel), isolationLevel, "The isolation level is not supported by transaction scopes.")
        };
    }
#endif

    /// <summary>
    /// Opens a connection and begins a command-bound database transaction on it.
    /// </summary>
    private async ValueTask<ITransaction> BeginRdsAsync(CancellationToken cancellationToken)
    {
        var connection = await CreateConnectionAsync(connectionString)
            .ConfigureAwait(false);

        DbTransaction? transaction = null;

        try
        {
            if (createTransaction)
            {
#if NETSTANDARD || NETFRAMEWORK
                transaction = connection.BeginTransaction(isolationLevel);
#else
                transaction = await connection.BeginTransactionAsync(isolationLevel, cancellationToken)
                    .ConfigureAwait(false);
#endif
            }

            return new AmanhecerRdsTransaction(connection, transaction);
        }
        catch
        {
#if NETSTANDARD || NETFRAMEWORK
            connection.Dispose();
#else
            await connection.DisposeAsync().ConfigureAwait(false);
#endif
            throw;
        }
    }

#if !NETSTANDARD
    private async ValueTask<ITransaction> BeginRdsAsync(DbConnection connection, CancellationToken cancellationToken)
    {
        DbTransaction? transaction = null;

        try
        {
            if (createTransaction)
            {
#if NETFRAMEWORK
                transaction = connection.BeginTransaction(isolationLevel);
#else
                transaction = await connection.BeginTransactionAsync(isolationLevel, cancellationToken)
                    .ConfigureAwait(false);
#endif
            }

            return new AmanhecerRdsTransaction(connection, transaction);
        }
        catch
        {
#if NETFRAMEWORK
            connection.Dispose();
#else
            await connection.DisposeAsync().ConfigureAwait(false);
#endif
            throw;
        }
    }
#endif

    /// <summary>
    /// Creates the database connection for the given connection string.
    /// </summary>
    /// <param name="connectionString">The connection string to connect with.</param>
    /// <returns>The opened database connection.</returns>
    protected abstract Task<DbConnection> CreateConnectionAsync(string connectionString);
}
