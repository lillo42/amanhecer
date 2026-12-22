using System;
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
    /// drains it to the transport afterwards. The outbox table must exist (the
    /// schema contract is documented on <see cref="AmanhecerPostgresOutbox"/>) with the
    /// primary key on <c>(publication_name, message_id)</c> the deposit deduplication
    /// arbitrates on.
    /// </summary>
    /// <typeparam name="TConfigurator">The type of the configurator, returned unchanged so configuration can chain.</typeparam>
    /// <param name="configurator">The configurator to attach the outbox to.</param>
    /// <param name="connectionString">The connection string used to connect to PostgreSQL.</param>
    /// <param name="configure">An optional delegate that configures the outbox: its schema, table,
    /// publish polling behaviour and cleanup.</param>
    /// <returns>The configurator instance, for method chaining.</returns>
    public static TConfigurator UsePostgresOutbox<TConfigurator>(this TConfigurator configurator,
        string connectionString,
        Action<AmanhecerPostgresOutboxConfiguration>? configure = null)
        where TConfigurator : IOutboxConfigurator
    {
        var configuration = new AmanhecerPostgresOutboxConfiguration(connectionString);
        configure?.Invoke(configuration);

        configurator.UseOutbox(new AmanhecerPostgresOutbox(configuration));
        return configurator;
    }
}
