using System;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Postgres.Outbox;

namespace Amanhecer.Configurator;

/// <summary>
/// Extension methods that attach a PostgreSQL outbox to any outbox-capable configurator.
/// </summary>
public static class OutboxConfiguratorExtensions
{
    /// <summary>
    /// Attaches an <see cref="AmanhecerPostgresOutbox"/> to the configurator, making
    /// published messages durable by recording them in PostgreSQL before dispatch: the
    /// entry commits together with the handling it belongs to, and the outbox publisher
    /// drains it to the transport afterwards. The outbox table must exist (or be created
    /// by an <see cref="AmanhecerPostgresOutboxProvisioner"/>) with the primary key on
    /// <c>(publication_name, message_id)</c> the deposit deduplication arbitrates on.
    /// </summary>
    /// <typeparam name="TConfigurator">The type of the configurator, returned unchanged so configuration can chain.</typeparam>
    /// <param name="configurator">The configurator to attach the outbox to.</param>
    /// <param name="connectionString">The connection string used to connect to PostgreSQL.</param>
    /// <param name="configure">An optional delegate that configures the outbox: its schema, table,
    /// publish polling behaviour and cleanup.</param>
    /// <param name="provisionerStrategy">How the gateway provisioning prepares the store: assume it exists
    /// (the default — no data definition runs), validate it exists (fails when missing) or create it when
    /// missing. The provisioning runs when the gateway is first used.</param>
    /// <returns>The configurator instance, for method chaining.</returns>
    public static TConfigurator UsePostgresOutbox<TConfigurator>(this TConfigurator configurator,
        string connectionString,
        Action<AmanhecerPostgresOutboxConfiguration>? configure = null,
        StoreProvisionerStrategy provisionerStrategy = StoreProvisionerStrategy.AssumeExists)
        where TConfigurator : IOutboxConfigurator
    {
        var configuration = new AmanhecerPostgresOutboxConfiguration(connectionString)
        {
            ProvisionerStrategy = provisionerStrategy
        };
        configure?.Invoke(configuration);

        configurator.UseOutbox(new AmanhecerPostgresOutbox(configuration));
        return configurator;
    }
}
