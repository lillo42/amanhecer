using System;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Transactions;

namespace Amanhecer.Messaging.Base.Tests.Stores;

public abstract class StoreTestFixture<TStore> : IAsyncDisposable
{
    protected StoreTestFixture(TStore store)
    {
        Store = store;
    }

    public TStore Store { get; }

    public async ValueTask CommitAsync(ITransaction transaction)
    {
        try
        {
            await transaction.CommitAsync();
        }
        finally
        {
            await DisposeTransactionAsync(transaction);
        }
    }

    public async ValueTask RollbackAsync(ITransaction transaction)
    {
        try
        {
            await transaction.RollbackAsync();
        }
        finally
        {
            await DisposeTransactionAsync(transaction);
        }
    }

    public ValueTask DisposeTransaction(ITransaction transaction)
    {
        return DisposeTransactionAsync(transaction);
    }

    public static async ValueTask DisposeTransactionAsync(ITransaction transaction)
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

    public abstract ValueTask DisposeAsync();
}

internal sealed class StorePublication : Publication;

internal sealed class StoreSubscription(string routingKey) : Subscription(routingKey);
