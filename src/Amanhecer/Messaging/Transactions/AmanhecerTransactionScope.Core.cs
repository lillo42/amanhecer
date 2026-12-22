#if NETCOREAPP

using System;
using System.Threading.Tasks;

namespace Amanhecer.Messaging.Transactions;

public partial class AmanhecerTransactionScope : IAsyncDisposable
{
    /// <summary>
    /// Disposes the scope and the enlisted connection asynchronously.
    /// </summary>
    /// <returns>A <see cref="ValueTask"/> that completes when disposal has run.</returns>
    public async ValueTask DisposeAsync()
    {
        await Connection.DisposeAsync();
        scope.Dispose();
    }
}
#endif
