using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging.Transactions;

namespace Amanhecer.InMemory;

/// <summary>
/// A transaction manager that begins <see cref="InMemoryTransaction"/> instances, which
/// group inbox entries with the message handling they belong to.
/// </summary>
/// <param name="inbox">The inbox the begun transactions track inserts for.</param>
public class InMemoryTransactionManager(InMemoryInbox inbox) : ITransactionManager
{
    /// <summary>
    /// Begins an in-memory transaction.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The newly started <see cref="InMemoryTransaction"/>.</returns>
    public ValueTask<ITransaction> BeginAsync(CancellationToken cancellationToken = default)
    {
        return new ValueTask<ITransaction>(new InMemoryTransaction(inbox));
    }
}
