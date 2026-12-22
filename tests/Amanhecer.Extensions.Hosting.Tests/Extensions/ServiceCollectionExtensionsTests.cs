using System.Linq;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Extensions.Hosting.Extensions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;

namespace Amanhecer.Extensions.Hosting.Tests.Extensions;

public class ServiceCollectionExtensionsTests
{
    [Test]
    public async Task When_AddAmanhecerHost_Should_ReturnTheSameServiceCollection()
    {
        var services = new ServiceCollection();

        var result = services.AddAmanhecerHost();

        await Assert.That(ReferenceEquals(result, services)).IsTrue();
    }

    [Test]
    public async Task When_AddAmanhecerHost_Should_RegisterConsumerHostedServiceAsSingletonHostedService()
    {
        var services = new ServiceCollection();

        services.AddAmanhecerHost();

        var descriptor = services.Single(d => d.ServiceType == typeof(IHostedService) && d.ImplementationType == typeof(ConsumerHostedService));
        await Assert.That(descriptor.Lifetime).IsEqualTo(ServiceLifetime.Singleton);
    }

    [Test]
    public async Task When_AddAmanhecerHost_Should_RegisterTheHostedServices()
    {
        var services = new ServiceCollection();

        services.AddAmanhecerHost();

        var implementationTypes = services
            .Where(d => d.ServiceType == typeof(IHostedService))
            .Select(d => d.ImplementationType)
            .ToArray();

        await Assert.That(implementationTypes.Length).IsEqualTo(4);
        await Assert.That(implementationTypes).Contains(typeof(ConsumerHostedService));
        await Assert.That(implementationTypes).Contains(typeof(InboxCleanHostedService));
        await Assert.That(implementationTypes).Contains(typeof(OutboxPublisherHostedService));
        await Assert.That(implementationTypes).Contains(typeof(OutboxCleanHostedService));
    }

    [Test]
    public async Task When_AddAmanhecerHost_WhenCalledTwice_Should_RegisterTheHostedServiceOnlyOnce()
    {
        var services = new ServiceCollection();

        services.AddAmanhecerHost();
        services.AddAmanhecerHost();

        await Assert.That(services.Count(d => d.ServiceType == typeof(IHostedService))).IsEqualTo(4);
    }

    [Test]
    public async Task When_AddAmanhecerHost_Should_ResolveConsumerHostedService()
    {
        var services = new ServiceCollection();
        services.AddSingleton(Substitute.For<IMessagePumpFactory>());
        services.AddSingleton(typeof(ILogger<InboxCleanHostedService>), NullLogger<InboxCleanHostedService>.Instance);
        services.AddSingleton(typeof(ILogger<OutboxPublisherHostedService>), NullLogger<OutboxPublisherHostedService>.Instance);
        services.AddSingleton(typeof(ILogger<OutboxCleanHostedService>), NullLogger<OutboxCleanHostedService>.Instance);
        services.AddAmanhecerHost();
        using var provider = services.BuildServiceProvider();

        var hostedServices = provider.GetServices<IHostedService>().ToArray();

        await Assert.That(hostedServices.Length).IsEqualTo(4);
        await Assert.That(hostedServices[0]).IsTypeOf<ConsumerHostedService>();
    }
}
