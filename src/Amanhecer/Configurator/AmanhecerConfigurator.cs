using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Reflection;
using System.Runtime.CompilerServices;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Inboxes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Amanhecer.Configurator;

/// <summary>
/// Configures Amanhecer: registers handlers, routing keys and the executing strategy
/// into the service collection.
/// </summary>
/// <param name="services">The service collection where handlers and middlewares are registered.</param>
public class AmanhecerConfigurator(IServiceCollection services)
{
    private readonly HashSet<Type> _autoRegisteredTypes = [];

    /// <summary>
    /// Gets the service collection where handlers and middlewares are registered.
    /// </summary>
    public IServiceCollection Services { get; } = services;

    /// <summary>
    /// Gets the routing options built from the configured routing keys.
    /// </summary>
    public List<AmanhecerRoutingOptions> RoutingConfigurators { get; } = [];

    /// <summary>
    /// Gets the messaging gateways registered via <see cref="UsingMessagingGateway"/>.
    /// </summary>
    public List<IGateway> Gateways { get; set; } = [];

    /// <summary>
    /// Gets the named transformer pipelines registered via <see cref="UsingMessagingGateway"/>,
    /// keyed by pipeline name.
    /// </summary>
    public Dictionary<string, IReadOnlyList<AmanhecerTransformerOptions>> TransformerPipelineConfiguration { get; } =
        [];

    /// <summary>
    /// Gets the transformers applied to every encode and decode transformer pipeline.
    /// </summary>
    public List<AmanhecerTransformerOptions> GlobalTransformers { get; } = [];

    /// <summary>
    /// Gets the named inboxes registered via <see cref="AddNamedInbox"/> that subscription
    /// and gateway configurators reference through <c>UseInbox(string)</c>.
    /// </summary>
    internal Dictionary<string, IInbox> NamedInboxes { get; } = [];

    /// <summary>
    /// Registers an inbox under a name, so subscription and gateway configurators can
    /// reference it through <c>UseInbox(string)</c> without sharing an inbox instance
    /// through application code. Names must be unique; names resolve to their inbox when
    /// the configuration completes, so registration order relative to the gateways does
    /// not matter.
    /// </summary>
    /// <param name="name">The name the inbox is registered under.</param>
    /// <param name="inbox">The inbox referenced by name.</param>
    /// <returns>The current configurator, for chaining.</returns>
    /// <exception cref="ArgumentException">Thrown when the name is null or empty.</exception>
    /// <exception cref="InvalidOperationException">Thrown when an inbox with the same name
    /// is already registered.</exception>
    public AmanhecerConfigurator AddNamedInbox(string name, IInbox inbox)
    {
        if (string.IsNullOrEmpty(name))
        {
            throw new ArgumentException("The inbox name cannot be null or empty.", nameof(name));
        }

        if (NamedInboxes.ContainsKey(name))
        {
            throw new InvalidOperationException(
                $"An inbox named '{name}' is already registered; inbox names must be unique.");
        }

        NamedInboxes[name] = inbox ?? throw new ArgumentNullException(nameof(inbox));
        return this;
    }

    /// <summary>
    /// Resolves the inbox names referenced by the gateways to the inboxes registered via
    /// <see cref="AddNamedInbox"/>. Runs before the gateways' inboxes propagate to their
    /// subscriptions, so a gateway-level named inbox flows to the subscriptions that do
    /// not declare an inbox of their own.
    /// </summary>
    /// <exception cref="InvalidOperationException">Thrown when a referenced name is not
    /// registered.</exception>
    internal void ResolveGatewayNamedInboxes()
    {
        foreach (var gateway in Gateways)
        {
            if (gateway.InboxName is { Length: > 0 } gatewayInboxName)
            {
                gateway.Inbox = ResolveNamedInbox(gatewayInboxName);
            }
        }
    }

    /// <summary>
    /// Resolves the inbox names referenced by the subscriptions to the inboxes registered
    /// via <see cref="AddNamedInbox"/>. Runs after the gateways' inboxes have propagated to
    /// their subscriptions, so a subscription's explicit named reference wins over its
    /// gateway's default.
    /// </summary>
    /// <exception cref="InvalidOperationException">Thrown when a referenced name is not
    /// registered.</exception>
    internal void ResolveSubscriptionNamedInboxes()
    {
        foreach (var gateway in Gateways)
        {
            foreach (var subscription in gateway.Subscriptions)
            {
                if (subscription.InboxName is { Length: > 0 } subscriptionInboxName)
                {
                    subscription.Inbox = ResolveNamedInbox(subscriptionInboxName);
                }
            }
        }
    }

    private IInbox ResolveNamedInbox(string name)
    {
        if (NamedInboxes.TryGetValue(name, out var inbox))
        {
            return inbox;
        }

        var registered = NamedInboxes.Count == 0
            ? "none"
            : string.Join(", ", NamedInboxes.Keys.Select(registeredName => $"'{registeredName}'"));

        throw new InvalidOperationException(
            $"No inbox named '{name}' is registered. Registered inboxes: {registered}.");
    }


    /// <summary>
    /// Registers a request handler and creates a pipeline for the routing key derived from its request type.
    /// </summary>
    /// <typeparam name="TRequestHandler">The request handler type to register.</typeparam>
    /// <param name="configure">An optional action to configure the pipeline's middlewares.</param>
    /// <returns>The current <see cref="AmanhecerConfigurator"/>, for chaining.</returns>
    public AmanhecerConfigurator AddRequestHandler<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors |
                                    DynamicallyAccessedMemberTypes.Interfaces |
                                    DynamicallyAccessedMemberTypes.PublicMethods)]
        TRequestHandler>(
        Action<AmanhecerRoutingConfigurator>? configure = null)
        where TRequestHandler : IRequestHandler
    {
        return AddRoutingKey(GetRoutingKey(typeof(TRequestHandler)), cfg =>
        {
            configure?.Invoke(cfg);
            cfg.UseHandler<TRequestHandler>();
        });
    }

    /// <summary>
    /// Registers a query handler and creates a pipeline for the routing key derived from its query type.
    /// </summary>
    /// <typeparam name="TQueryHandler">The query handler type to register.</typeparam>
    /// <param name="configure">An optional action to configure the pipeline's middlewares.</param>
    /// <returns>The current <see cref="AmanhecerConfigurator"/>, for chaining.</returns>
    public AmanhecerConfigurator AddQueryHandler<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors |
                                    DynamicallyAccessedMemberTypes.Interfaces |
                                    DynamicallyAccessedMemberTypes.PublicMethods)]
        TQueryHandler>(
        Action<AmanhecerRoutingConfigurator>? configure = null)
        where TQueryHandler : IQueryHandler
    {
        return AddRoutingKey(GetRoutingKey(typeof(TQueryHandler)), cfg =>
        {
            configure?.Invoke(cfg);
            cfg.UseHandler<TQueryHandler>();
        });
    }

    /// <summary>
    /// Creates a pipeline for an explicit routing key.
    /// </summary>
    /// <param name="routingKey">The routing key the pipeline handles.</param>
    /// <param name="configure">An optional action to configure the pipeline's middlewares and handler.</param>
    /// <returns>The current <see cref="AmanhecerConfigurator"/>, for chaining.</returns>
    public AmanhecerConfigurator AddRoutingKey(string routingKey,
        Action<AmanhecerRoutingConfigurator>? configure = null)
    {
        var cfg = new AmanhecerRoutingConfigurator(routingKey, Services);

        configure?.Invoke(cfg);

        RoutingConfigurators.Add(cfg.ToOptions());
        return this;
    }

    /// <summary>
    /// Registers the default <see cref="IExecutingStrategy"/> used when a context does not specify one.
    /// </summary>
    /// <param name="executor">The executing strategy to register as a singleton.</param>
    /// <returns>The current <see cref="AmanhecerConfigurator"/>, for chaining.</returns>
    public AmanhecerConfigurator SetExecutorStrategy(IExecutingStrategy executor)
    {
        Services.AddSingleton(executor);
        return this;
    }

    /// <summary>
    /// Configures the messaging side of Amanhecer: registers gateways, transformer pipelines
    /// and global transformers into the service collection.
    /// </summary>
    /// <param name="configure">An action that configures the messaging gateways and transformers.</param>
    /// <returns>The current <see cref="AmanhecerConfigurator"/>, for chaining.</returns>
    /// <exception cref="InvalidOperationException">
    /// Thrown when two gateways share the same name or a transformer pipeline name is registered twice.
    /// </exception>
    public AmanhecerConfigurator UsingMessagingGateway(Action<AmanhecerMessagingConfigurator> configure)
    {
        var cfg = new AmanhecerMessagingConfigurator(Services);
        configure.Invoke(cfg);
        Gateways.AddRange(cfg.Gateways);

        var duplicatedGatewayName = FindDuplicatedName(Gateways);
        if (duplicatedGatewayName != null)
        {
            throw new InvalidOperationException(
                $"A gateway named '{duplicatedGatewayName}' is already registered; gateway names must be unique.");
        }

        foreach (var keyPairValue in cfg.TransformerPipeline)
        {
            if (TransformerPipelineConfiguration.ContainsKey(keyPairValue.Key))
            {
                throw new InvalidOperationException(
                    $"A transformer pipeline named '{keyPairValue.Key}' is already registered; pipeline names must be unique.");
            }

            TransformerPipelineConfiguration[keyPairValue.Key] = keyPairValue.Value;
        }

        GlobalTransformers.AddRange(cfg.GlobalTransformers);

        return this;

        static string? FindDuplicatedName(List<IGateway> gateways)
        {
            var hash = new HashSet<string>();
            foreach (var gateway in gateways)
            {
                if (!hash.Add(gateway.Name))
                {
                    return gateway.Name;
                }
            }

            return null;
        }
    }

    /// <summary>
    /// Scans assemblies for concrete middleware and handler types and registers them: middlewares
    /// as transient services and handlers in a pipeline keyed by their request/query type.
    /// Open generic types and types that fail to load are skipped, and each type is registered at
    /// most once, even when the same assembly is scanned multiple times.
    /// </summary>
    /// <param name="assemblies">The assemblies to scan. When empty, the calling assembly is scanned.</param>
    /// <returns>The current <see cref="AmanhecerConfigurator"/>, for chaining.</returns>
    [RequiresUnreferencedCode(
        "Assembly scanning requires all handler and middleware types to be preserved; " +
        "prefer explicit registration in trimmed or AOT-compiled applications.")]
    [UnconditionalSuppressMessage("Trimming", "IL2072",
        Justification = "Types returned by Assembly.GetTypes() cannot carry annotations; " +
                        "callers are warned via RequiresUnreferencedCode.")]
    [MethodImpl(MethodImplOptions.NoInlining)]
    public AmanhecerConfigurator AutoFromAssemblies(params Assembly[] assemblies)
    {
        if (assemblies.Length == 0)
        {
            assemblies = [Assembly.GetCallingAssembly()];
        }

        foreach (var assembly in assemblies)
        {
            foreach (var type in GetLoadableTypes(assembly))
            {
                if (!_autoRegisteredTypes.Add(type))
                {
                    continue;
                }

                if (IsMiddleware(type) || IsTransformer(type) || IsMessageMapper(type))
                {
                    Services.TryAddTransient(type);
                }
                else if (IsHandler(type))
                {
                    AddRoutingKey(GetRoutingKey(type), cfg => cfg.UseHandler(type));
                }
            }
        }

        return this;
    }

    [RequiresUnreferencedCode(
        "Assembly scanning requires all handler and middleware types to be preserved; " +
        "prefer explicit registration in trimmed or AOT-compiled applications.")]
    private static IEnumerable<Type> GetLoadableTypes(Assembly assembly)
    {
        try
        {
            return assembly.GetTypes();
        }
        catch (ReflectionTypeLoadException ex)
        {
            return ex.Types.Where(type => type is not null)!;
        }
    }


    /// <summary>
    /// Resolves the routing key of a handler from the <see cref="RoutingKeyAttribute"/> of its
    /// request/query generic argument, falling back to the argument type's full name.
    /// </summary>
    private static string GetRoutingKey(
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.Interfaces)]
        Type requestHandlerType)
    {
        Type? argType = null;
        var interfaces = requestHandlerType.GetInterfaces();
        foreach (var @interface in interfaces)
        {
            if (!@interface.IsGenericType)
            {
                continue;
            }

            var genericTypeDefinition = @interface.GetGenericTypeDefinition();
            if (genericTypeDefinition != typeof(IRequestHandler<>) &&
                genericTypeDefinition != typeof(IQueryHandler<,>))
            {
                continue;
            }

            if (argType != null)
            {
                throw new NotSupportedException(
                    $"The handler type '{requestHandlerType.FullName}' implements multiple handler interfaces; " +
                    "only one of IRequestHandler<TRequest> or IQueryHandler<TQuery, TResponse> is supported.");
            }

            argType = @interface.GetGenericArguments()[0];
        }

        if (argType == null)
        {
            throw new ArgumentException(
                $"The handler type '{requestHandlerType.FullName}' does not implement " +
                "IRequestHandler<TRequest> or IQueryHandler<TQuery, TResponse>.",
                nameof(requestHandlerType));
        }

        var attribute = argType.GetCustomAttribute<RoutingKeyAttribute>();
        if (attribute != null)
        {
            return attribute.RoutingKey;
        }

        return argType.FullName ?? argType.Name;
    }

    private static bool IsMiddleware(
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.Interfaces)]
        Type type)
    {
        if (!type.IsClass || type.IsAbstract || type.ContainsGenericParameters)
        {
            return false;
        }

        return type.GetInterfaces().Any(x => x == typeof(IMiddleware));
    }

    private static bool IsHandler(
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.Interfaces)]
        Type type)
    {
        if (!type.IsClass || type.IsAbstract || type.ContainsGenericParameters)
        {
            return false;
        }

        return type.GetInterfaces().Any(x => x == typeof(IHandler));
    }

    private static bool IsTransformer(
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.Interfaces)]
        Type type)
    {
        if (!type.IsClass || type.IsAbstract || type.ContainsGenericParameters)
        {
            return false;
        }

        return type.GetInterfaces().Any(x => x == typeof(IEncodeTransformer) || x == typeof(IDecodeTransformer));
    }

    private static bool IsMessageMapper(
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.Interfaces)]
        Type type)
    {
        if (!type.IsClass || type.IsAbstract || type.ContainsGenericParameters)
        {
            return false;
        }

        return type.GetInterfaces().Any(x => x == typeof(IMessageMapper));
    }
}