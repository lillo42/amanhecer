using System;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Abstractions.Messaging.Transactions;

namespace Amanhecer.Messaging.Base.Tests.Stores;

public abstract class InboxTestFixture<TInbox>(TInbox inbox) : StoreTestFixture<TInbox>(inbox)
    where TInbox : class, IInbox
{
    public Message CreateMessage(string? messageId = null, string? subscriptionName = null)
    {
        var subscription = subscriptionName ?? $"tests.{Guid.NewGuid():N}";
        var message = new Message
        {
            Id = messageId ?? Guid.NewGuid().ToString(),
            Payload = "hello inbox"u8.ToArray()
        };
        message.Metadata[MetadataName.Subscription] = new StoreSubscription(subscription)
        {
            Name = subscription
        };
        return message;
    }

    public ValueTask<ITransaction> BeginTransactionAsync()
    {
        return Store.TransactionManager.BeginAsync();
    }

    public async ValueTask<InboxStoreResponse> StoreCommittedAsync(Message message)
    {
        var transaction = await BeginTransactionAsync();
        try
        {
            var response = await Store.StoreAsync(message, transaction);
            await transaction.CommitAsync();
            return response;
        }
        finally
        {
            await DisposeTransactionAsync(transaction);
        }
    }

    public abstract ValueTask StoreAtAsync(Message message, DateTimeOffset storedAt);
}
