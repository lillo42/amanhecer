using System;
using Amanhecer.Abstractions.Messaging.Inboxes;

namespace Amanhecer.Configurator;

/// <summary>
/// Extension methods that attach a PostgreSQL inbox to any inbox-capable configurator.
/// </summary>
public static class InboxConfiguratorExtensions
{
    /// <summary>
    /// Attaches an <see cref="Amanhecer.Postgres.Inbox.AmanhecerPostgresInbox"/> to the
    /// configurator, providing at-most-once processing by deduplicating consumed messages
    /// in PostgreSQL. The inbox table must exist (or be created by an
    /// <see cref="Amanhecer.Postgres.Inbox.AmanhecerPostgresInboxProvisioner"/>) with a
    /// unique constraint on <c>(subscription_name, message_id)</c>.
    /// </summary>
    /// <typeparam name="TConfigurator">The type of the configurator, returned unchanged so configuration can chain.</typeparam>
    /// <param name="configurator">The configurator to attach the inbox to.</param>
    /// <param name="connectionString">The connection string used to connect to PostgreSQL.</param>
    /// <param name="configure">An optional delegate that configures the inbox: its schema, table, deduplication
    /// mode, duplicate action and cleanup.</param>
    /// <returns>The configurator instance, for method chaining.</returns>
    public static TConfigurator UsePostgresInbox<TConfigurator>(this TConfigurator configurator,
        string connectionString,
        Action<Amanhecer.Postgres.Inbox.AmanhecerPostgresInboxConfiguration>? configure = null)
        where TConfigurator : IInboxConfigurator
    {
        var configuration = new Amanhecer.Postgres.Inbox.AmanhecerPostgresInboxConfiguration(connectionString);
        configure?.Invoke(configuration);

        configurator.UseInbox(new Amanhecer.Postgres.Inbox.AmanhecerPostgresInbox(configuration));
        return configurator;
    }

    /// <summary>
    /// Registers an <see cref="Amanhecer.Postgres.Inbox.AmanhecerPostgresInbox"/> under a
    /// name on the configurator, so subscription and gateway configurators can reference it
    /// through <c>UseInbox(name)</c> without sharing an inbox instance through application
    /// code. The name resolves to its inbox when the configuration completes, so
    /// registration order does not matter.
    /// </summary>
    /// <param name="configurator">The configurator the inbox is registered on.</param>
    /// <param name="name">The name the inbox is registered under.</param>
    /// <param name="connectionString">The connection string used to connect to PostgreSQL.</param>
    /// <param name="configure">An optional delegate that configures the inbox: its schema, table, deduplication
    /// mode, duplicate action and cleanup.</param>
    /// <returns>The configurator instance, for method chaining.</returns>
    public static AmanhecerConfigurator AddNamedPostgresInbox(this AmanhecerConfigurator configurator,
        string name,
        string connectionString,
        Action<Amanhecer.Postgres.Inbox.AmanhecerPostgresInboxConfiguration>? configure = null)
    {
        var configuration = new Amanhecer.Postgres.Inbox.AmanhecerPostgresInboxConfiguration(connectionString);
        configure?.Invoke(configuration);

        return configurator.AddNamedInbox(name, new Amanhecer.Postgres.Inbox.AmanhecerPostgresInbox(configuration));
    }
}
