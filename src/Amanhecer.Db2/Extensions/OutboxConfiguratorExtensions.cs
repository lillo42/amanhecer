using System;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Db2.Outbox;

namespace Amanhecer.Configurator;

/// <summary>Attaches Db2 outboxes to messaging configurators.</summary>
public static class OutboxConfiguratorExtensions
{
    /// <summary>Configures a Db2 outbox.</summary>
    public static TConfigurator UseDb2Outbox<TConfigurator>(
        this TConfigurator configurator, string connectionString,
        Action<AmanhecerDb2OutboxConfiguration>? configure = null,
        StoreProvisionerStrategy provisionerStrategy = StoreProvisionerStrategy.AssumeExists)
        where TConfigurator : IOutboxConfigurator
    {
        var configuration = new AmanhecerDb2OutboxConfiguration(connectionString) { ProvisionerStrategy = provisionerStrategy };
        configure?.Invoke(configuration);
        configurator.UseOutbox(new AmanhecerDb2Outbox(configuration));
        return configurator;
    }
}
