using System;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Sqlite.Outbox;

namespace Amanhecer.Configurator;

/// <summary>Attaches SQLite outboxes to messaging configurators.</summary>
public static class OutboxConfiguratorExtensions
{
    /// <summary>Configures a SQLite outbox.</summary>
    public static TConfigurator UseSqliteOutbox<TConfigurator>(
        this TConfigurator configurator, string connectionString,
        Action<AmanhecerSqliteOutboxConfiguration>? configure = null,
        StoreProvisionerStrategy provisionerStrategy = StoreProvisionerStrategy.AssumeExists)
        where TConfigurator : IOutboxConfigurator
    {
        var configuration = new AmanhecerSqliteOutboxConfiguration(connectionString)
        {
            ProvisionerStrategy = provisionerStrategy
        };
        configure?.Invoke(configuration);
        configurator.UseOutbox(new AmanhecerSqliteOutbox(configuration));
        return configurator;
    }
}
