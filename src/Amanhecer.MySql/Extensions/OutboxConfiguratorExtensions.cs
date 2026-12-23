using System;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.MySql.Outbox;

namespace Amanhecer.Configurator;

/// <summary>Attaches MySQL outboxes to messaging configurators.</summary>
public static class OutboxConfiguratorExtensions
{
    /// <summary>Configures a MySQL outbox.</summary>
    public static TConfigurator UseMySqlOutbox<TConfigurator>(
        this TConfigurator configurator, string connectionString,
        Action<AmanhecerMySqlOutboxConfiguration>? configure = null,
        StoreProvisionerStrategy provisionerStrategy = StoreProvisionerStrategy.AssumeExists)
        where TConfigurator : IOutboxConfigurator
    {
        var configuration = new AmanhecerMySqlOutboxConfiguration(connectionString) { ProvisionerStrategy = provisionerStrategy };
        configure?.Invoke(configuration);
        configurator.UseOutbox(new AmanhecerMySqlOutbox(configuration));
        return configurator;
    }
}
