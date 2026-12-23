using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Extensions.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;

namespace Amanhecer.Extensions.Hosting.Tests;

public class OutboxCleanHostedServiceTests
{
    private static OutboxCleanHostedService CreateService(params IGateway[] gateways)
    {
        var services = new ServiceCollection();

        foreach (var gateway in gateways)
        {
            services.AddSingleton(gateway);
        }

        // The provider stays alive for the test's duration: the cleanup loops resolve the
        // gateways from it while they run.
        var provider = services.BuildServiceProvider();
        return new OutboxCleanHostedService(provider, NullLogger<OutboxCleanHostedService>.Instance);
    }

    private static IGateway GatewayWith(FakeOutbox outbox)
    {
        var gateway = Substitute.For<IGateway>();
        gateway.Outbox.Returns(outbox);
        gateway.Publications.Returns([]);
        return gateway;
    }

    [Test]
    public async Task When_An_Outbox_Has_No_Cleanup_Configured_Should_Not_Clean()
    {
        var outbox = new FakeOutbox { Configuration = new OutboxConfiguration { Cleanup = null } };
        var service = CreateService(GatewayWith(outbox));

        await service.StartAsync(CancellationToken.None);
        await Task.Delay(100);

        await Assert.That(outbox.Cleanups).IsEmpty();

        await service.StopAsync(CancellationToken.None);
    }

    [Test]
    public async Task When_Cleanup_Is_Configured_Should_Delete_Before_The_Retention_Cutoff()
    {
        var outbox = new FakeOutbox
        {
            Configuration = new OutboxConfiguration
            {
                Cleanup = new OutboxCleanupConfiguration
                {
                    DeleteBatchSize = 7,
                    DeleteBatchDelay = TimeSpan.FromMilliseconds(30),
                    RetentionPeriod = TimeSpan.FromSeconds(2)
                }
            }
        };
        var service = CreateService(GatewayWith(outbox));

        await service.StartAsync(CancellationToken.None);
        await Task.Delay(100);
        await service.StopAsync(CancellationToken.None);

        // The deletion cutoff is now minus the retention period: with the retention set to
        // two seconds and the test running for ~100ms, the cutoff must fall in that window.
        await Assert.That(outbox.Cleanups.Count).IsGreaterThan(0);
        await Assert.That(outbox.Cleanups.All(cleaned => cleaned.BatchSize == 7)).IsTrue();
        await Assert.That(outbox.Cleanups.All(cleaned =>
            cleaned.Before <= DateTimeOffset.UtcNow.Add(-outbox.Configuration.Cleanup!.RetentionPeriod))).IsTrue();
        await Assert.That(outbox.Cleanups.All(cleaned =>
            cleaned.Before > DateTimeOffset.UtcNow.AddMinutes(-1))).IsTrue();

        // Every cleanup batch committed its transaction.
        var transaction = ((FakeTransactionManager)outbox.TransactionManager).Begun.First();
        await Assert.That(transaction.CommitCount).IsGreaterThan(0);
    }

    [Test]
    public async Task When_The_Cleanup_Fails_Should_Roll_Back_And_Keep_Running()
    {
        var log = new ConcurrentQueue<string>();
        var outbox = new FakeOutbox(log)
        {
            Configuration = new OutboxConfiguration
            {
                Cleanup = new OutboxCleanupConfiguration
                {
                    DeleteBatchSize = 100,
                    DeleteBatchDelay = TimeSpan.FromMilliseconds(30)
                }
            },
            CleanupFailuresRemaining = 2
        };
        var service = CreateService(GatewayWith(outbox));

        await service.StartAsync(CancellationToken.None);
        await Task.Delay(200);

        // Stop first: the loop may be mid-iteration while running, and its in-flight
        // transaction is only committed/rolled back and disposed when the iteration ends.
        await service.StopAsync(CancellationToken.None);

        // The failed batches rolled back, the loop survived and kept cleaning. Each
        // iteration runs on its own transaction: the failed ones roll back, the later
        // ones commit, and every begun transaction is disposed once the loop stopped.
        await Assert.That(outbox.Cleanups.Count).IsGreaterThanOrEqualTo(3);

        var manager = (FakeTransactionManager)outbox.TransactionManager;
        await Assert.That(manager.Begun.Count).IsGreaterThanOrEqualTo(3);
        await Assert.That(manager.Begun.Sum(transaction => transaction.RollbackCount)).IsGreaterThanOrEqualTo(2);
        await Assert.That(manager.Begun.Sum(transaction => transaction.CommitCount)).IsGreaterThanOrEqualTo(1);
        await Assert.That(manager.Begun.Sum(transaction => transaction.DisposeCount))
            .IsEqualTo(manager.Begun.Count);
    }

    [Test]
    public async Task When_Stopped_Should_Cancel_The_Cleanup_Loop()
    {
        var outbox = new FakeOutbox
        {
            Configuration = new OutboxConfiguration
            {
                Cleanup = new OutboxCleanupConfiguration { DeleteBatchDelay = TimeSpan.FromMilliseconds(10) }
            }
        };
        var service = CreateService(GatewayWith(outbox));

        await service.StartAsync(CancellationToken.None);

        // The loop spins until cancelled; a stop that does not cancel it would hang here.
        await service.StopAsync(CancellationToken.None);

        await Assert.That(outbox.Cleanups.Count).IsGreaterThan(0);
    }
}
