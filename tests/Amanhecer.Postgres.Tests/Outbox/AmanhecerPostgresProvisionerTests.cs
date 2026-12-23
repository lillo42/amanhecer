using System;
using System.Linq;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Abstractions.Messaging.Transactions;
using Amanhecer.Messaging.Inboxes;
using Amanhecer.Messaging.Outboxes;
using Amanhecer.Postgres.Inbox;
using Amanhecer.Postgres.Outbox;
using Npgsql;

namespace Amanhecer.Postgres.Tests.Outbox;

public class AmanhecerPostgresProvisionerTests
{
    [Test]
    public async Task When_Provisioning_An_Outbox_Should_Create_A_Working_Store()
    {
        var tableName = UniqueTableName("amanhecer_outbox_provisioned");
        try
        {
            var configuration = new AmanhecerPostgresOutboxConfiguration(PostgresOutboxFixture.ConnectionString)
            {
                Table = tableName,
                CommandTimeout = 5
            };
            var provisioner = new AmanhecerPostgresOutboxProvisioner(configuration);

            await provisioner.ProvisionAsync();

            // The provisioned store must satisfy the outbox: the schema contract — the
            // primary key the deduplication arbitrates on, the claim columns the publisher
            // stamps — is exercised by a real deposit, claim and mark-as-published cycle.
            var outbox = new AmanhecerPostgresOutbox(configuration);
            var message = PostgresOutboxFixture.CreateMessage("tests.message");
            var depositTransaction = await outbox.TransactionManager.BeginAsync();
            await outbox.DepositAsync(message, depositTransaction);
            await depositTransaction.CommitAsync();
            await DisposeAsync(depositTransaction);

            var claimed = (await outbox.GetMessagesToBePublishAsync(
                DateTimeOffset.UtcNow, DateTimeOffset.UtcNow.AddMinutes(1), 10)).ToList();

            await Assert.That(claimed.Select(entry => entry.Message.Id)).Contains("tests.message");

            await outbox.MarkAsPublishedAsync(claimed.Single().Id, claimed.Single().ClaimToken, DateTimeOffset.UtcNow);
        }
        finally
        {
            await DropTableAsync(tableName);
        }
    }

    [Test]
    public async Task When_Provisioning_An_Outbox_Twice_Should_Be_Idempotent()
    {
        var tableName = UniqueTableName("amanhecer_outbox_provisioned");
        try
        {
            var configuration = new AmanhecerPostgresOutboxConfiguration(PostgresOutboxFixture.ConnectionString)
            {
                Table = tableName,
                CommandTimeout = 5
            };
            var provisioner = new AmanhecerPostgresOutboxProvisioner(configuration);

            await provisioner.ProvisionAsync();
            await provisioner.ProvisionAsync();

            await Assert.That(await CountRowsAsync(tableName)).IsEqualTo(0);
        }
        finally
        {
            await DropTableAsync(tableName);
        }
    }

    [Test]
    public async Task When_Provisioning_An_Inbox_Twice_Should_Be_Idempotent()
    {
        var tableName = UniqueTableName("amanhecer_inbox_provisioned");
        try
        {
            var configuration = new AmanhecerPostgresInboxConfiguration(PostgresOutboxFixture.ConnectionString)
            {
                Table = tableName,
                CommandTimeout = 5
            };
            var provisioner = new AmanhecerPostgresInboxProvisioner(configuration);

            await provisioner.ProvisionAsync();
            await provisioner.ProvisionAsync();
        }
        finally
        {
            await DropTableAsync(tableName);
        }
    }

    [Test]
    public async Task When_Provisioning_Into_A_Custom_Schema_Should_Create_It()
    {
        var schemaName = $"amanhecer_tests_{Guid.NewGuid():N}";
        var tableName = UniqueTableName("amanhecer_outbox_provisioned");
        try
        {
            var configuration = new AmanhecerPostgresOutboxConfiguration(PostgresOutboxFixture.ConnectionString)
            {
                Schema = schemaName,
                Table = tableName,
                CommandTimeout = 5
            };
            var provisioner = new AmanhecerPostgresOutboxProvisioner(configuration);

            await provisioner.ProvisionAsync();

            // The store in the custom schema must be usable end to end.
            var outbox = new AmanhecerPostgresOutbox(configuration);
            var message = PostgresOutboxFixture.CreateMessage("tests.message");
            var depositTransaction = await outbox.TransactionManager.BeginAsync();
            await outbox.DepositAsync(message, depositTransaction);
            await depositTransaction.CommitAsync();
            await DisposeAsync(depositTransaction);

            await Assert.That(await CountRowsAsync(tableName, schemaName)).IsEqualTo(1);
        }
        finally
        {
            await DropSchemaAsync(schemaName);
        }
    }

    private static string UniqueTableName(string prefix)
    {
        return $"{prefix}_{Guid.NewGuid():N}";
    }

    private static async Task<long> CountRowsAsync(string tableName, string schemaName = "public")
    {
        await using var connection = new NpgsqlConnection(PostgresOutboxFixture.ConnectionString);
        await connection.OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = $"SELECT COUNT(*) FROM \"{schemaName}\".\"{tableName}\"";

        return (long)(await command.ExecuteScalarAsync())!;
    }

    private static async Task DropTableAsync(string tableName)
    {
        await using var connection = new NpgsqlConnection(PostgresOutboxFixture.ConnectionString);
        await connection.OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = $"DROP TABLE IF EXISTS \"public\".\"{tableName}\";";
        await command.ExecuteNonQueryAsync();
    }

    private static async Task DropSchemaAsync(string schemaName)
    {
        await using var connection = new NpgsqlConnection(PostgresOutboxFixture.ConnectionString);
        await connection.OpenAsync();
        await using var command = connection.CreateCommand();
        command.CommandText = $"DROP SCHEMA IF EXISTS \"{schemaName}\" CASCADE;";
        await command.ExecuteNonQueryAsync();
    }

    private static async Task DisposeAsync(ITransaction transaction)
    {
        if (transaction is IAsyncDisposable asyncDisposable)
        {
            await asyncDisposable.DisposeAsync();
        }
        else if (transaction is IDisposable disposable)
        {
            disposable.Dispose();
        }
    }
}
