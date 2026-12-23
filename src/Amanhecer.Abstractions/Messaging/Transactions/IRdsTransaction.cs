using System.Data.Common;
using Amanhecer.Abstractions.Messaging.Transactions;

namespace Amanhecer.Abstractions.Messaging.Transactions;

/// <summary>
/// An <see cref="ITransaction"/> backed by a relational database connection, exposing the
/// connection the inbox and handlers must run their commands on. Implementations either
/// hold a <see cref="DbTransaction"/> (the transaction is command-bound) or are enlisted
/// in an ambient <c>System.Transactions</c> transaction (commands participate through the
/// connection alone, and <see cref="Transaction"/> is <c>null</c>).
/// </summary>
public interface IRdsTransaction : ITransaction
{
    /// <summary>
    /// Gets the connection the transaction runs on.
    /// </summary>
    DbConnection Connection { get; }

    /// <summary>
    /// Gets the underlying database transaction, if any. <c>null</c> when the connection
    /// is enlisted in an ambient <c>System.Transactions</c> transaction instead.
    /// </summary>
    DbTransaction? Transaction { get; }
}
