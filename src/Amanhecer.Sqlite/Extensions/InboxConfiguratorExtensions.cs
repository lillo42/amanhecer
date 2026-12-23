using System;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Sqlite.Inbox;

namespace Amanhecer.Configurator;

/// <summary>Attaches SQLite inboxes to messaging configurators.</summary>
public static class InboxConfiguratorExtensions
{
    /// <summary>Configures a SQLite inbox.</summary>
    public static TConfigurator UseSqliteInbox<TConfigurator>(
        this TConfigurator configurator, string connectionString,
        Action<AmanhecerSqliteInboxConfiguration>? configure = null,
        StoreProvisionerStrategy provisionerStrategy = StoreProvisionerStrategy.AssumeExists)
        where TConfigurator : IInboxConfigurator
    {
        var configuration = new AmanhecerSqliteInboxConfiguration(connectionString)
        {
            ProvisionerStrategy = provisionerStrategy
        };
        configure?.Invoke(configuration);
        configurator.UseInbox(new AmanhecerSqliteInbox(configuration));
        return configurator;
    }

    /// <summary>Configures a SQLite inbox.</summary>
    public static AmanhecerConfigurator AddNamedSqliteInbox(
        this AmanhecerConfigurator configurator, string name, string connectionString,
        Action<AmanhecerSqliteInboxConfiguration>? configure = null)
    {
        var configuration = new AmanhecerSqliteInboxConfiguration(connectionString);
        configure?.Invoke(configuration);
        return configurator.AddNamedInbox(name, new AmanhecerSqliteInbox(configuration));
    }
}
