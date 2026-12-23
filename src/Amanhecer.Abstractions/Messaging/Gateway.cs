using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Abstractions.Messaging.Outboxes;

namespace Amanhecer.Abstractions.Messaging;

/// <summary>
/// Base class for a gateway: a logical grouping of the publications and subscriptions a
/// broker connection exposes. Implementations bind the abstractions to a concrete transport.
/// </summary>
/// <typeparam name="TPublication">The type used to declare publications on this gateway.</typeparam>
/// <typeparam name="TSubscription">The type used to declare subscriptions on this gateway.</typeparam>
public abstract class Gateway<TPublication, TSubscription> : IGateway
    where TPublication : IPublication
    where TSubscription : ISubscription
{
    /// <summary>
    /// Gets or sets the name of the gateway. Defaults to a randomly generated UUID.
    /// </summary>
    public string Name { get; set; } = Uuid.NewGuid().ToString();

    /// <summary>
    /// Gets or sets the publications declared on this gateway.
    /// </summary>
    public List<TPublication> Publications { get; set; } = [];

    /// <summary>
    /// Gets or sets the subscriptions declared on this gateway.
    /// </summary>
    public List<TSubscription> Subscriptions { get; set; } = [];

    /// <summary>
    /// Gets or sets the inbox applied by default to every subscription declared on this
    /// gateway that does not declare its own.
    /// </summary>
    public IInbox? Inbox { get; set; }

    /// <inheritdoc cref="IGateway.InboxName"/>
    public string? InboxName { get; set; }

    /// <summary>
    /// Gets or sets the outbox applied by default to every publication declared on this
    /// gateway that does not declare its own.
    /// </summary>
    public IOutbox? Outbox { get; set; }

    IEnumerable<IPublication> IGateway.Publications
    {
        get => Publications.Cast<IPublication>();
        set => Publications = value.Cast<TPublication>().ToList();
    }

    IEnumerable<ISubscription> IGateway.Subscriptions
    {
        get => Subscriptions.Cast<ISubscription>();
        set => Subscriptions = value.Cast<TSubscription>().ToList();
    }

    /// <summary>
    /// Executes the provisioner of every publication and subscription that declares one,
    /// so the transport resources (exchanges, queues, bindings, ...) exist before the
    /// gateway is used. The inbox and outbox stores that can provision themselves (see
    /// <see cref="IProvisionableStore"/>) are prepared first, according to the strategy
    /// their configuration declares — the same store instance attached to the gateway and
    /// its publications or subscriptions is provisioned once.
    /// </summary>
    /// <returns>A <see cref="ValueTask"/> that completes when all provisioners have run.</returns>
    public virtual async ValueTask ProvisionerAsync()
    {
        var provisionedStores = new List<IProvisionableStore>();

        await ProvisionStoreAsync(Outbox as IProvisionableStore, provisionedStores);
        await ProvisionStoreAsync(Inbox as IProvisionableStore, provisionedStores);

        foreach (var publication in Publications)
        {
            if (publication.Provisioner != null)
            {
                await publication
                    .Provisioner
                    .ExecuteAsync(this, publication);
            }

            await ProvisionStoreAsync(publication.Outbox as IProvisionableStore, provisionedStores);
        }

        foreach (var subscription in Subscriptions)
        {
            if (subscription.Provisioner != null)
            {
                await subscription
                    .Provisioner
                    .ExecuteAsync(this, subscription);
            }

            await ProvisionStoreAsync(subscription.Inbox as IProvisionableStore, provisionedStores);
        }
    }

    // Prepares a store once per gateway provisioning: the same store instance attached to
    // the gateway and to its publications or subscriptions is provisioned the first time
    // it is seen only. Stores that cannot provision themselves are skipped — they are
    // assumed to be prepared by whoever attached them.
    private static async ValueTask ProvisionStoreAsync(IProvisionableStore? store, List<IProvisionableStore> provisionedStores)
    {
        if (store == null || provisionedStores.Contains(store))
        {
            return;
        }

        provisionedStores.Add(store);
        await store.ProvisionAsync();
    }

    /// <summary>
    /// Creates the producers able to publish messages through this gateway.
    /// </summary>
    /// <returns>A dictionary of producers, keyed by the routing key of the publication
    /// they publish through.</returns>
    public abstract IReadOnlyDictionary<string, IProducer> CreateProducers();

    /// <summary>
    /// Creates the consumers that receive messages for this gateway's subscriptions.
    /// </summary>
    /// <returns>The consumers to start.</returns>
    public abstract IConsumer CreateConsumer(ISubscription subscription);
}