using System;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Db2.Inbox;

namespace Amanhecer.Configurator;

/// <summary>Attaches Db2 inboxes to messaging configurators.</summary>
public static class InboxConfiguratorExtensions
{
    /// <summary>Configures a Db2 inbox.</summary>
    public static TConfigurator UseDb2Inbox<TConfigurator>(
        this TConfigurator configurator, string connectionString,
        Action<AmanhecerDb2InboxConfiguration>? configure = null,
        StoreProvisionerStrategy provisionerStrategy = StoreProvisionerStrategy.AssumeExists)
        where TConfigurator : IInboxConfigurator
    {
        var configuration = new AmanhecerDb2InboxConfiguration(connectionString) { ProvisionerStrategy = provisionerStrategy };
        configure?.Invoke(configuration);
        configurator.UseInbox(new AmanhecerDb2Inbox(configuration));
        return configurator;
    }

    /// <summary>Registers a named Db2 inbox.</summary>
    public static AmanhecerConfigurator AddNamedDb2Inbox(
        this AmanhecerConfigurator configurator, string name, string connectionString,
        Action<AmanhecerDb2InboxConfiguration>? configure = null)
    {
        var configuration = new AmanhecerDb2InboxConfiguration(connectionString);
        configure?.Invoke(configuration);
        return configurator.AddNamedInbox(name, new AmanhecerDb2Inbox(configuration));
    }
}
