using System;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Configurator;
using Amanhecer.InMemory.Configurations;
using Amanhecer.Postgres.Outbox;
using Npgsql;

namespace Amanhecer.Postgres.Tests.Outbox;

public class StoreProvisionerStrategyTests
{
    [Test]
    public async Task When_Provisioning_With_CreateIfNotExists_Should_Create_The_Store()
    {
        var tableName = UniqueTableName();
        try
        {
            var outbox = CreateOutbox(tableName, StoreProvisionerStrategy.CreateIfNotExists);

            await outbox.ProvisionAsync();

            await Assert.That(await TableExistsAsync(tableName)).IsTrue();
        }
        finally
        {
            await DropTableAsync(tableName);
        }
    }

    [Test]
    public async Task When_Provisioning_With_CreateIfNotExists_Twice_Should_Be_Idempotent()
    {
        var tableName = UniqueTableName();
        try
        {
            var outbox = CreateOutbox(tableName, StoreProvisionerStrategy.CreateIfNotExists);

            await outbox.ProvisionAsync();
            await outbox.ProvisionAsync();

            await Assert.That(await TableExistsAsync(tableName)).IsTrue();
        }
        finally
        {
            await DropTableAsync(tableName);
        }
    }

    [Test]
    public async Task When_Provisioning_With_AssumeExists_Should_Not_Create_The_Store()
    {
        var tableName = UniqueTableName();
        try
        {
            var outbox = CreateOutbox(tableName, StoreProvisionerStrategy.AssumeExists);

            await outbox.ProvisionAsync();

            await Assert.That(await TableExistsAsync(tableName)).IsFalse();
        }
        finally
        {
            await DropTableAsync(tableName);
        }
    }

    [Test]
    public async Task When_Provisioning_With_ValidateIfExists_And_A_Missing_Store_Should_Throw()
    {
        var tableName = UniqueTableName();
        try
        {
            var outbox = CreateOutbox(tableName, StoreProvisionerStrategy.ValidateIfExists);

            await Assert.That(async () => await outbox.ProvisionAsync())
                .Throws<InvalidOperationException>();
        }
        finally
        {
            await DropTableAsync(tableName);
        }
    }

    [Test]
    public async Task When_Provisioning_With_ValidateIfExists_And_An_Existing_Store_Should_Pass()
    {
        var tableName = UniqueTableName();
        try
        {
            var outbox = CreateOutbox(tableName, StoreProvisionerStrategy.ValidateIfExists);
            await new AmanhecerPostgresOutboxProvisioner(outbox.Configuration).ProvisionAsync();

            await outbox.ProvisionAsync();

            await Assert.That(await TableExistsAsync(tableName)).IsTrue();
        }
        finally
        {
            await DropTableAsync(tableName);
        }
    }

    [Test]
    public async Task When_The_Gateway_Provisions_Should_Prepare_The_Attached_Stores_Once()
    {
        var outboxTable = UniqueTableName();
        var inboxTable = UniqueTableName();
        try
        {
            // The gateway-level stores flow to every publication and subscription that does
            // not declare one of its own, so a shared instance must be provisioned once.
            var gateway = (Amanhecer.Abstractions.Messaging.IGateway)typeof(InMemoryConfigurator)
                .GetMethod("CreateGateway", BindingFlags.Instance | BindingFlags.NonPublic)!
                .Invoke(new InMemoryConfigurator()
                    .UsePostgresOutbox(PostgresOutboxFixture.ConnectionString,
                        outbox => outbox.Table = outboxTable,
                        StoreProvisionerStrategy.CreateIfNotExists)
                    .UsePostgresInbox(PostgresOutboxFixture.ConnectionString,
                        inbox => inbox.Table = inboxTable,
                        StoreProvisionerStrategy.CreateIfNotExists)
                    .Publications(publications => publications.AddPublication(publication => publication
                        .RoutingKey("tests.provision")))
                    .Subscriptions(subscriptions => subscriptions.AddSubscription(subscription => subscription
                        .ToRoutingKey("tests.provision"))), null)!;

            await gateway.ProvisionerAsync();

            await Assert.That(await TableExistsAsync(outboxTable)).IsTrue();
            await Assert.That(await TableExistsAsync(inboxTable)).IsTrue();
            await Assert.That(await CountTablesAsync(outboxTable)).IsEqualTo(1);
        }
        finally
        {
            await DropTableAsync(outboxTable);
            await DropTableAsync(inboxTable);
        }
    }

    private static AmanhecerPostgresOutbox CreateOutbox(string tableName, StoreProvisionerStrategy strategy)
    {
        return new AmanhecerPostgresOutbox(new AmanhecerPostgresOutboxConfiguration(PostgresOutboxFixture.ConnectionString)
        {
            Table = tableName,
            CommandTimeout = 5,
            ProvisionerStrategy = strategy
        });
    }

    private static string UniqueTableName()
    {
        return $"amanhecer_strategy_tests_{Guid.NewGuid():N}";
    }

    private static async Task<bool> TableExistsAsync(string tableName)
    {
        await using var connection = new NpgsqlConnection(PostgresOutboxFixture.ConnectionString);
        await connection.OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = "SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = 'public' AND table_name = @Table)";
        command.Parameters.AddWithValue("@Table", tableName);

        return (bool)(await command.ExecuteScalarAsync())!;
    }

    private static async Task<long> CountTablesAsync(string tableName)
    {
        await using var connection = new NpgsqlConnection(PostgresOutboxFixture.ConnectionString);
        await connection.OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'public' AND table_name = @Table";
        command.Parameters.AddWithValue("@Table", tableName);

        return (long)(await command.ExecuteScalarAsync())!;
    }

    private static async Task DropTableAsync(string tableName)
    {
        try
        {
            await using var connection = new NpgsqlConnection(PostgresOutboxFixture.ConnectionString);
            await connection.OpenAsync();
            await using var command = connection.CreateCommand();
            command.CommandText = $"DROP TABLE IF EXISTS \"public\".\"{tableName}\";";
            await command.ExecuteNonQueryAsync();
        }
        catch
        {
            // The table was never created (the AssumeExists test): nothing to drop.
        }
    }
}
