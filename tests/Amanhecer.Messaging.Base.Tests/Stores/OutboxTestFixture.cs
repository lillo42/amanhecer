using System;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Abstractions.Messaging.Transactions;

namespace Amanhecer.Messaging.Base.Tests.Stores;

public abstract class OutboxTestFixture<TOutbox>(TOutbox outbox) : StoreTestFixture<TOutbox>(outbox)
    where TOutbox : class, IOutbox
{
    public Message CreateMessage(string? messageId = null, string? publicationName = null)
    {
        var publication = publicationName ?? $"tests.{Guid.NewGuid():N}";
        var message = new Message
        {
            Id = messageId ?? Guid.NewGuid().ToString(),
            Payload = "hello outbox"u8.ToArray()
        };
        message.Metadata[MetadataName.Publication] = new StorePublication
        {
            Name = publication,
            RoutingKey = publication
        };
        return message;
    }

    public ValueTask<ITransaction> BeginTransactionAsync()
    {
        return Store.TransactionManager.BeginAsync();
    }

    public async ValueTask<OutboxStoreResponse> DepositCommittedAsync(Message message)
    {
        var transaction = await BeginTransactionAsync();
        try
        {
            var response = await Store.DepositAsync(message, transaction);
            await transaction.CommitAsync();
            return response;
        }
        finally
        {
            await DisposeTransactionAsync(transaction);
        }
    }

    public abstract ValueTask DepositAtAsync(Message message, DateTimeOffset depositedAt);

    public abstract ValueTask<int> CountEntriesAsync();
}
