using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging.Transactions;

namespace Amanhecer.Messaging.Base.Tests.Stores;

internal sealed class NoTransaction : ITransaction
{
    public ValueTask CommitAsync(CancellationToken cancellationToken = default) => new();

    public ValueTask RollbackAsync(CancellationToken cancellationToken = default) => new();
}
