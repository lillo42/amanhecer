using System;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.SqlServer.Outbox;

namespace Amanhecer.Configurator;

/// <summary>Attaches SQL Server outboxes to messaging configurators.</summary>
public static class OutboxConfiguratorExtensions
{
    /// <summary>Configures a SQL Server outbox.</summary>
    public static TConfigurator UseSqlServerOutbox<TConfigurator>(
        this TConfigurator configurator, string connectionString,
        Action<AmanhecerSqlServerOutboxConfiguration>? configure = null,
        StoreProvisionerStrategy provisionerStrategy = StoreProvisionerStrategy.AssumeExists)
        where TConfigurator : IOutboxConfigurator
    {
        var configuration = new AmanhecerSqlServerOutboxConfiguration(connectionString)
        {
            ProvisionerStrategy = provisionerStrategy
        };
        configure?.Invoke(configuration);
        configurator.UseOutbox(new AmanhecerSqlServerOutbox(configuration));
        return configurator;
    }
}
