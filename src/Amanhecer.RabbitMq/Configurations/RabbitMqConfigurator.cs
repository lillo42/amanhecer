using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Amanhecer.Abstractions.Messaging.Outboxes;

namespace Amanhecer.RabbitMq.Configurations;

/// <summary>
/// Configures the RabbitMQ gateway: the broker connection, the publications and
/// the subscriptions used by the messaging pipeline.
/// </summary>
public class RabbitMqConfigurator : IInboxConfigurator, IOutboxConfigurator
{
    private RabbitMqConnectionConfigurator? _connection;

    /// <summary>
    /// Configures the connection to the RabbitMQ broker.
    /// </summary>
    /// <param name="configure">A delegate that configures the connection settings.</param>
    /// <returns>The configurator instance for method chaining.</returns>
    public RabbitMqConfigurator Connection(Action<RabbitMqConnectionConfigurator> configure)
    {
        var cfg = new RabbitMqConnectionConfigurator();
        configure.Invoke(cfg);

        _connection = cfg;
        return this;
    }


    private readonly List<RabbitMqPublication> _publications = [];

    /// <summary>
    /// Adds publications to the gateway, defining the messages published to RabbitMQ exchanges.
    /// </summary>
    /// <param name="configure">A delegate that configures the publications.</param>
    /// <returns>The configurator instance for method chaining.</returns>
    public RabbitMqConfigurator Publications(Action<RabbitMqPublicationsConfigurator> configure)
    {
        var cfg = new RabbitMqPublicationsConfigurator();
        configure.Invoke(cfg);

        _publications.AddRange(cfg.ToPublications());
        return this;
    }

    private readonly List<RabbitMqSubscription> _subscriptions = [];

    /// <summary>
    /// Adds subscriptions to the gateway, defining the messages consumed from RabbitMQ queues.
    /// </summary>
    /// <param name="configure">A delegate that configures the subscriptions.</param>
    /// <returns>The configurator instance for method chaining.</returns>
    public RabbitMqConfigurator Subscriptions(Action<RabbitMqSubscriptionsConfigurator> configure)
    {
        var cfg = new RabbitMqSubscriptionsConfigurator();
        configure.Invoke(cfg);

        _subscriptions.AddRange(cfg.ToSubscriptions());
        return this;
    }

    [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)]
    private Type? _defaultMessageMapperType;

    /// <summary>
    /// Sets the default <see cref="IMessageMapper"/> implementation used by the publications
    /// and subscriptions that do not configure a message mapper themselves.
    /// </summary>
    /// <param name="messageMapper">The default message mapper implementation type.</param>
    /// <returns>The configurator instance for method chaining.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="messageMapper"/> does
    /// not implement <see cref="IMessageMapper"/>.</exception>
    public RabbitMqConfigurator DefaultMessageMapper(
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)]
        Type messageMapper)
    {
        if (!typeof(IMessageMapper).IsAssignableFrom(messageMapper))
        {
            throw new ArgumentException(
                $"The type '{messageMapper.FullName}' does not implement IMessageMapper.",
                nameof(messageMapper));
        }

        _defaultMessageMapperType = messageMapper;
        return this;
    }

    /// <summary>
    /// Sets the default <see cref="IMessageMapper"/> implementation used by the publications
    /// and subscriptions that do not configure a message mapper themselves.
    /// </summary>
    /// <typeparam name="TMapper">The default message mapper implementation type.</typeparam>
    /// <returns>The configurator instance for method chaining.</returns>
    public RabbitMqConfigurator DefaultMessageMapper<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)]
        TMapper>() where TMapper : IMessageMapper
    {
        _defaultMessageMapperType = typeof(TMapper);
        return this;
    }

    private IInbox? _inbox;

    private string? _inboxName;

    /// <summary>
    /// Sets the inbox used by the subscriptions that do not configure an inbox themselves,
    /// providing at-most-once processing by deduplicating consumed messages.
    /// </summary>
    /// <param name="inbox">The inbox consumed messages are deduplicated through.</param>
    /// <returns>The configurator instance for method chaining.</returns>
    public RabbitMqConfigurator UseInbox(IInbox inbox)
    {
        _inbox = inbox ?? throw new ArgumentNullException(nameof(inbox));
        _inboxName = null;
        return this;
    }

    /// <summary>
    /// Sets the inbox registered on the configurator under the given name (see
    /// <c>AddNamedInbox</c>) as the default for the subscriptions that do not configure an
    /// inbox of their own. The name resolves to its inbox when the configuration
    /// completes, so registration order does not matter. Setting a name clears a
    /// previously set inbox instance; the last call wins.
    /// </summary>
    /// <param name="inboxName">The name the inbox is registered under.</param>
    /// <returns>The configurator instance for method chaining.</returns>
    public RabbitMqConfigurator UseInbox(string inboxName)
    {
        if (string.IsNullOrEmpty(inboxName))
        {
            throw new ArgumentException("The inbox name cannot be null or empty.", nameof(inboxName));
        }

        _inbox = null;
        _inboxName = inboxName;
        return this;
    }

    void IInboxConfigurator.UseInbox(IInbox inbox) => UseInbox(inbox);

    private IOutbox? _outbox;

    /// <summary>
    /// Sets the outbox used by the publications that do not configure an outbox
    /// themselves, making published messages durable by recording them before dispatch.
    /// </summary>
    /// <param name="outbox">The outbox published messages are recorded in.</param>
    /// <returns>The configurator instance for method chaining.</returns>
    public RabbitMqConfigurator UseOutbox(IOutbox outbox)
    {
        _outbox = outbox ?? throw new ArgumentNullException(nameof(outbox));
        return this;
    }

    void IOutboxConfigurator.UseOutbox(IOutbox outbox) => UseOutbox(outbox);

    internal IGateway CreateGateway()
    {
        ApplyDefaultMessageMapper();
        ApplyInboxAndOutbox();

        var gateway = new RabbitMqGateway
        {
            Publications = _publications,
            Subscriptions = _subscriptions,
            Inbox = _inbox,
            InboxName = _inboxName,
            Outbox = _outbox
        };

        if (_connection is not null)
        {
            gateway.Configure = _connection.ApplyTo;
        }

        return gateway;
    }

    // Applies the gateway inbox and outbox to the subscriptions and publications that do
    // not configure their own, mirroring the default message mapper.
    private void ApplyInboxAndOutbox()
    {
        foreach (var subscription in _subscriptions)
        {
            subscription.Inbox ??= _inbox;
        }

        foreach (var publication in _publications)
        {
            publication.Outbox ??= _outbox;
        }
    }

    private void ApplyDefaultMessageMapper()
    {
        if (_defaultMessageMapperType is null)
        {
            return;
        }

        foreach (var publication in _publications)
        {
            publication.MessageMapperType ??= _defaultMessageMapperType;
        }

        foreach (var subscription in _subscriptions)
        {
            subscription.MessageMapperType ??= _defaultMessageMapperType;
        }
    }
}