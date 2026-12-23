using System;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.SqlServer.Inbox;

namespace Amanhecer.Configurator;

/// <summary>Attaches SQL Server inboxes to messaging configurators.</summary>
public static class InboxConfiguratorExtensions
{
    /// <summary>Configures a SQL Server inbox.</summary>
    public static TConfigurator UseSqlServerInbox<TConfigurator>(
        this TConfigurator configurator, string connectionString,
        Action<AmanhecerSqlServerInboxConfiguration>? configure = null,
        StoreProvisionerStrategy provisionerStrategy = StoreProvisionerStrategy.AssumeExists)
        where TConfigurator : IInboxConfigurator
    {
        var configuration = new AmanhecerSqlServerInboxConfiguration(connectionString)
        {
            ProvisionerStrategy = provisionerStrategy
        };
        configure?.Invoke(configuration);
        configurator.UseInbox(new AmanhecerSqlServerInbox(configuration));
        return configurator;
    }

    /// <summary>Registers a named SQL Server inbox.</summary>
    public static AmanhecerConfigurator AddNamedSqlServerInbox(
        this AmanhecerConfigurator configurator, string name, string connectionString,
        Action<AmanhecerSqlServerInboxConfiguration>? configure = null)
    {
        var configuration = new AmanhecerSqlServerInboxConfiguration(connectionString);
        configure?.Invoke(configuration);
        return configurator.AddNamedInbox(name, new AmanhecerSqlServerInbox(configuration));
    }
}
