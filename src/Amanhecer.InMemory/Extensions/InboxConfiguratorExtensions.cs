using System;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.InMemory;

namespace Amanhecer.Configurator;

/// <summary>
/// Extension methods that attach an in-memory inbox to any inbox-capable configurator.
/// </summary>
public static class InboxConfiguratorExtensions
{
    /// <summary>
    /// Attaches an <see cref="InMemory.InMemoryInbox"/> to the configurator, providing
    /// at-most-once processing by deduplicating consumed messages in memory. Intended for
    /// testing and single-process scenarios.
    /// </summary>
    /// <typeparam name="TConfigurator">The type of the configurator, returned unchanged so configuration can chain.</typeparam>
    /// <param name="configurator">The configurator to attach the inbox to.</param>
    /// <param name="keyPrefix">An optional prefix for the inbox entry keys, typically the name of the
    /// gateway the inbox is wired to, so the same subscription name on different gateways deduplicates
    /// independently. <c>null</c> or empty keys the entries by the subscription and message id alone.</param>
    /// <param name="entryLimit">The maximum number of entries kept in the inbox. When the limit is exceeded,
    /// the oldest entries are removed in batches. <c>-1</c> disables the limit.</param>
    /// <param name="timeProvider">The time provider used to stamp the inbox entries. Pass a fake to make
    /// the retention behaviour deterministic in tests.</param>
    /// <returns>The configurator instance, for method chaining.</returns>
    public static TConfigurator UseInMemoryInbox<TConfigurator>(this TConfigurator configurator,
        string? keyPrefix = null,
        int entryLimit = -1,
        TimeProvider? timeProvider = null)
        where TConfigurator : IInboxConfigurator
    {
        configurator.UseInbox(new InMemoryInbox(keyPrefix, entryLimit, timeProvider));
        return configurator;
    }

    /// <summary>
    /// Registers an <see cref="InMemory.InMemoryInbox"/> under a name on the configurator,
    /// so subscription and gateway configurators can reference it through
    /// <c>UseInbox(name)</c> without sharing an inbox instance through application code.
    /// The name resolves to its inbox when the configuration completes, so registration
    /// order does not matter.
    /// </summary>
    /// <param name="configurator">The configurator the inbox is registered on.</param>
    /// <param name="name">The name the inbox is registered under.</param>
    /// <param name="keyPrefix">An optional prefix for the inbox entry keys, so the same subscription name on
    /// different gateways deduplicates independently. <c>null</c> or empty keys the entries by the subscription
    /// and message id alone.</param>
    /// <param name="entryLimit">The maximum number of entries kept in the inbox. When the limit is exceeded,
    /// the oldest entries are removed in batches. <c>-1</c> disables the limit.</param>
    /// <param name="timeProvider">The time provider used to stamp the inbox entries. Pass a fake to make
    /// the retention behaviour deterministic in tests.</param>
    /// <returns>The configurator instance, for method chaining.</returns>
    public static AmanhecerConfigurator AddNamedInMemoryInbox(this AmanhecerConfigurator configurator,
        string name,
        string? keyPrefix = null,
        int entryLimit = -1,
        TimeProvider? timeProvider = null)
    {
        return configurator.AddNamedInbox(name, new InMemory.InMemoryInbox(keyPrefix, entryLimit, timeProvider));
    }
}
