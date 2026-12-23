using System;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Oracle.Outbox;

namespace Amanhecer.Configurator;

/// <summary>Attaches Oracle outboxes to messaging configurators.</summary>
public static class OutboxConfiguratorExtensions
{
    /// <summary>Configures an Oracle outbox.</summary>
    public static TConfigurator UseOracleOutbox<TConfigurator>(
        this TConfigurator configurator, string connectionString,
        Action<AmanhecerOracleOutboxConfiguration>? configure = null,
        StoreProvisionerStrategy provisionerStrategy = StoreProvisionerStrategy.AssumeExists)
        where TConfigurator : IOutboxConfigurator
    {
        var configuration = new AmanhecerOracleOutboxConfiguration(connectionString) { ProvisionerStrategy = provisionerStrategy };
        configure?.Invoke(configuration);
        configurator.UseOutbox(new AmanhecerOracleOutbox(configuration));
        return configurator;
    }
}
