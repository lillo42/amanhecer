// System.Transactions exists on .NET Framework (framework assembly) and on modern .NET
// (built into the shared framework), but not on netstandard2.0, where the scope-backed
// transaction is not available.
#if !NETSTANDARD
using System;
using System.Data.Common;
using System.Threading;
using System.Threading.Tasks;
using System.Transactions;
using Amanhecer.Abstractions.Messaging.Transactions;

namespace Amanhecer.Messaging.Transactions;

/// <summary>
/// An <see cref="IRdsTransaction"/> backed by a <see cref="System.Transactions.TransactionScope"/>,
/// so handler code that expects <c>Transaction.Current</c> — auto-enlisting ADO.NET commands,
/// an EF6 <c>DbContext</c>, Dapper with enlistment — joins the same transaction the inbox
/// entry is stored under.
/// </summary>
/// <remarks>
/// Committing calls <see cref="TransactionScope.Complete"/>; everything else — rolling back
/// or disposing without a commit — discards the scope. Only local transactions are supported:
/// enlisting a second connection in the same scope promotes it to a distributed transaction,
/// which PostgreSQL rejects.
/// </remarks>
/// <param name="connection">The connection enlisted in the scope's transaction.</param>
/// <param name="scope">The transaction scope owning the commit.</param>
public partial class AmanhecerTransactionScope(DbConnection connection, TransactionScope scope)
    : IRdsTransaction, IDisposable
{
    /// <summary>
    /// Gets the connection enlisted in the scope's transaction.
    /// </summary>
    public DbConnection Connection { get; } = connection;

    /// <summary>
    /// Gets the <c>System.Transactions</c> transaction the scope made ambient, so a
    /// pipeline can re-establish <c>Transaction.Current</c> around the handler: ambient
    /// context set inside an awaited async callee is not visible to the caller resuming
    /// it, so it must be assigned explicitly before the rest of the pipeline runs.
    /// </summary>
    public System.Transactions.Transaction? Ambient { get; } = System.Transactions.Transaction.Current;

    /// <summary>
    /// Gets <c>null</c>: the connection is enlisted in the ambient scope's transaction, so
    /// commands participate through the connection alone and must not bind a transaction.
    /// </summary>
    public DbTransaction? Transaction => null;

    /// <summary>
    /// Completes the scope, so its disposal commits every enlisted effect.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>A <see cref="ValueTask"/> that completes when the commit has run.</returns>
    public ValueTask CommitAsync(CancellationToken cancellationToken = default)
    {
        scope.Complete();
        return new ValueTask();
    }

    /// <summary>
    /// Discards the scope: its disposal without a completion rolls back every enlisted
    /// effect, so there is nothing to do explicitly.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>A <see cref="ValueTask"/> that completes when the rollback has run.</returns>
    public ValueTask RollbackAsync(CancellationToken cancellationToken = default)
    {
        return new ValueTask();
    }

    /// <summary>
    /// Disposes the scope and the enlisted connection.
    /// </summary>
    public void Dispose()
    {
        scope.Dispose();
        Connection.Dispose();
    }
}
#endif
