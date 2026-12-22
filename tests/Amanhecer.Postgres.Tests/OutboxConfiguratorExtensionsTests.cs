using System;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Configurator;
using Amanhecer.InMemory.Configurations;
using Amanhecer.Postgres.Outbox;

namespace Amanhecer.Postgres.Tests;

public class OutboxConfiguratorExtensionsTests
{
    [Test]
    public async Task When_Using_PostgresOutbox_On_A_Publication_Should_Attach_A_PostgresOutbox()
    {
        var configurator = new InMemoryPublicationConfigurator()
            .RoutingKey("tests.outbox")
            .UsePostgresOutbox("Host=localhost;Database=amanhecer;Username=postgres;Password=postgres");

        var publication = CreatePublication(configurator);

        await Assert.That(publication.Outbox).IsTypeOf<AmanhecerPostgresOutbox>();
    }

    [Test]
    public async Task When_Using_PostgresOutbox_With_A_Configuration_Should_Apply_It_To_The_Outbox()
    {
        var configurator = new InMemoryPublicationConfigurator()
            .RoutingKey("tests.outbox")
            .UsePostgresOutbox("Host=localhost;Database=amanhecer;Username=postgres;Password=postgres", outbox =>
            {
                outbox.Schema = "amanhecer";
                outbox.Table = "outbox";
                outbox.VisibilityTimeout = TimeSpan.FromSeconds(30);
            });

        var publication = CreatePublication(configurator);

        var outbox = (AmanhecerPostgresOutbox)publication.Outbox!;
        await Assert.That(outbox.Configuration.Schema).IsEqualTo("amanhecer");
        await Assert.That(outbox.Configuration.Table).IsEqualTo("outbox");
        await Assert.That(outbox.Configuration.VisibilityTimeout).IsEqualTo(TimeSpan.FromSeconds(30));
    }

    [Test]
    public async Task When_Using_PostgresOutbox_On_A_Gateway_Should_Flow_To_Its_Publications()
    {
        var configurator = new InMemoryConfigurator()
            .UsePostgresOutbox("Host=localhost;Database=amanhecer;Username=postgres;Password=postgres")
            .Publications(publications => publications.AddPublication(publication => publication
                .RoutingKey("tests.outbox")));

        var gateway = CreateGateway(configurator);

        await Assert.That(gateway.Outbox).IsTypeOf<AmanhecerPostgresOutbox>();
        await Assert.That(gateway.Publications.Single().Outbox).IsTypeOf<AmanhecerPostgresOutbox>();
    }

    [Test]
    public async Task When_Using_PostgresOutbox_Should_Return_The_Configurator_For_Chaining()
    {
        var configurator = new InMemoryPublicationConfigurator();

        var returned = configurator
            .UsePostgresOutbox("Host=localhost;Database=amanhecer;Username=postgres;Password=postgres");

        await Assert.That(returned).IsSameReferenceAs(configurator);
    }

    private static Amanhecer.Abstractions.Messaging.IPublication CreatePublication(InMemoryPublicationConfigurator configurator)
    {
        var toPublication = typeof(InMemoryPublicationConfigurator).GetMethod(
            "ToPublication",
            BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public
        )!;

        return (Amanhecer.Abstractions.Messaging.IPublication)toPublication.Invoke(configurator, null)!;
    }

    private static Amanhecer.Abstractions.Messaging.IGateway CreateGateway(InMemoryConfigurator configurator)
    {
        var createGateway = typeof(InMemoryConfigurator).GetMethod(
            "CreateGateway",
            BindingFlags.Instance | BindingFlags.NonPublic
        )!;

        return (Amanhecer.Abstractions.Messaging.IGateway)createGateway.Invoke(configurator, null)!;
    }
}
