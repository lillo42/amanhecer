using System;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Oracle.Inbox;

namespace Amanhecer.Configurator;

/// <summary>Attaches Oracle inboxes to messaging configurators.</summary>
public static class InboxConfiguratorExtensions
{
    /// <summary>Configures an Oracle inbox.</summary>
    public static TConfigurator UseOracleInbox<TConfigurator>(
        this TConfigurator configurator, string connectionString,
        Action<AmanhecerOracleInboxConfiguration>? configure = null,
        StoreProvisionerStrategy provisionerStrategy = StoreProvisionerStrategy.AssumeExists)
        where TConfigurator : IInboxConfigurator
    {
        var configuration = new AmanhecerOracleInboxConfiguration(connectionString) { ProvisionerStrategy = provisionerStrategy };
        configure?.Invoke(configuration);
        configurator.UseInbox(new AmanhecerOracleInbox(configuration));
        return configurator;
    }

    /// <summary>Registers a named Oracle inbox.</summary>
    public static AmanhecerConfigurator AddNamedOracleInbox(
        this AmanhecerConfigurator configurator, string name, string connectionString,
        Action<AmanhecerOracleInboxConfiguration>? configure = null)
    {
        var configuration = new AmanhecerOracleInboxConfiguration(connectionString);
        configure?.Invoke(configuration);
        return configurator.AddNamedInbox(name, new AmanhecerOracleInbox(configuration));
    }
}
