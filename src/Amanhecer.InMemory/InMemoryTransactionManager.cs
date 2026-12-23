using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging.Transactions;

namespace Amanhecer.InMemory;

/// <summary>
/// A transaction manager that begins <see cref="InMemoryTransaction"/> instances, which
/// group the inbox and outbox entries inserted while they are open with the message flow
/// they belong to.
/// </summary>
/// <param name="inbox">The inbox the begun transactions track inserts for; <c>null</c>
/// when the manager belongs to an outbox.</param>
/// <param name="outbox">The outbox the begun transactions track inserts for; <c>null</c>
/// when the manager belongs to an inbox.</param>
public class InMemoryTransactionManager(InMemoryInbox? inbox = null, InMemoryOutbox? outbox = null) : ITransactionManager
{
    /// <summary>
    /// Begins an in-memory transaction.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The newly started <see cref="InMemoryTransaction"/>.</returns>
    public ValueTask<ITransaction> BeginAsync(CancellationToken cancellationToken = default)
    {
        return new ValueTask<ITransaction>(new InMemoryTransaction(inbox, outbox));
    }
}
