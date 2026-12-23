using System;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.MySql.Inbox;

namespace Amanhecer.Configurator;

/// <summary>Attaches MySQL inboxes to messaging configurators.</summary>
public static class InboxConfiguratorExtensions
{
    /// <summary>Configures a MySQL inbox.</summary>
    public static TConfigurator UseMySqlInbox<TConfigurator>(
        this TConfigurator configurator, string connectionString,
        Action<AmanhecerMySqlInboxConfiguration>? configure = null,
        StoreProvisionerStrategy provisionerStrategy = StoreProvisionerStrategy.AssumeExists)
        where TConfigurator : IInboxConfigurator
    {
        var configuration = new AmanhecerMySqlInboxConfiguration(connectionString) { ProvisionerStrategy = provisionerStrategy };
        configure?.Invoke(configuration);
        configurator.UseInbox(new AmanhecerMySqlInbox(configuration));
        return configurator;
    }

    /// <summary>Registers a named MySQL inbox.</summary>
    public static AmanhecerConfigurator AddNamedMySqlInbox(
        this AmanhecerConfigurator configurator, string name, string connectionString,
        Action<AmanhecerMySqlInboxConfiguration>? configure = null)
    {
        var configuration = new AmanhecerMySqlInboxConfiguration(connectionString);
        configure?.Invoke(configuration);
        return configurator.AddNamedInbox(name, new AmanhecerMySqlInbox(configuration));
    }
}
