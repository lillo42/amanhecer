using System;
using System.Linq;
using System.Threading.Tasks;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Abstractions.Messaging.Transactions;
using Amanhecer.Messaging.Base.Tests.Stores;
using Amanhecer.Postgres.Outbox;
using Npgsql;

namespace Amanhecer.Postgres.Tests.Outbox;

[InheritsTests]
public class AmanhecerPostgresOutboxTests : OutboxTests<AmanhecerPostgresOutbox>
{
    private PostgresOutboxFixture PostgresFixture => (PostgresOutboxFixture)Fixture;

    protected override async ValueTask<OutboxTestFixture<AmanhecerPostgresOutbox>> CreateFixtureAsync()
    {
        return await PostgresOutboxFixture.CreateAsync();
    }

    [Test]
    public async Task When_Depositing_A_Message_Should_Record_It()
    {
        var fixture = PostgresFixture;
        var message = PostgresOutboxFixture.CreateMessage("tests.message");

        var transaction = await fixture.Outbox.TransactionManager.BeginAsync();
        var response = await fixture.Outbox.DepositAsync(message, transaction);
        await transaction.CommitAsync();
        await DisposeAsync(transaction);

        await Assert.That(response).IsEqualTo(OutboxStoreResponse.Inserted);
        await Assert.That(await fixture.CountRowsAsync()).IsEqualTo(1);
        await Assert.That(await fixture.ReadColumnAsync("publication_name", "tests.message"))
            .IsEqualTo("tests.publication");
        await Assert.That(await fixture.ReadColumnAsync("routing_key", "tests.message"))
            .IsEqualTo("routing.tests.publication");
    }

    [Test]
    public async Task When_Claiming_Should_Return_Ready_Messages_In_Insertion_Order()
    {
        var fixture = PostgresFixture;
        await DepositAsync(fixture, "tests.first");
        await DepositAsync(fixture, "tests.second");
        await DepositAsync(fixture, "tests.third");
        var now = DateTimeOffset.UtcNow;
        await fixture.ExecuteAsync(
            "UPDATE {Table} SET \"inserted_at\" = @ThirdAt WHERE \"message_id\" = 'tests.third';"
            + "UPDATE {Table} SET \"inserted_at\" = @FirstAt WHERE \"message_id\" = 'tests.first';"
            + "UPDATE {Table} SET \"inserted_at\" = @SecondAt WHERE \"message_id\" = 'tests.second';",
            new NpgsqlParameter("@ThirdAt", now.AddMinutes(-3)),
            new NpgsqlParameter("@FirstAt", now.AddMinutes(-2)),
            new NpgsqlParameter("@SecondAt", now.AddMinutes(-1)));

        var messages = await fixture.Outbox.GetMessagesToBePublishAsync(
            DateTimeOffset.UtcNow, DateTimeOffset.UtcNow.AddMinutes(1), 10);

        await Assert.That(messages.Select(entry => entry.Message.Id).ToArray())
            .IsEquivalentTo(new[] { "tests.third", "tests.first", "tests.second" });
    }

    [Test]
    public async Task When_Claiming_Should_Stamp_The_Visibility_And_Attempts()
    {
        var fixture = PostgresFixture;
        await DepositAsync(fixture, "tests.message");
        var invisibleUntil = DateTimeOffset.UtcNow.AddMinutes(1);

        await fixture.Outbox.GetMessagesToBePublishAsync(DateTimeOffset.UtcNow, invisibleUntil, 10);

        await Assert.That(await fixture.ReadColumnAsync("attempts", "tests.message")).IsEqualTo(1);
        await Assert.That(ToDateTimeOffset(await fixture.ReadColumnAsync("visible_timeout", "tests.message")))
            .IsEqualTo(TruncateToMicroseconds(invisibleUntil));
    }

    [Test]
    public async Task When_Claiming_Should_Not_Return_The_Same_Message_Twice()
    {
        var fixture = PostgresFixture;
        await DepositAsync(fixture, "tests.first");
        await DepositAsync(fixture, "tests.second");
        var invisibleUntil = DateTimeOffset.UtcNow.AddMinutes(1);

        var firstBatch = await fixture.Outbox.GetMessagesToBePublishAsync(DateTimeOffset.UtcNow, invisibleUntil, 1);
        var secondBatch = await fixture.Outbox.GetMessagesToBePublishAsync(DateTimeOffset.UtcNow, invisibleUntil, 1);
        var thirdBatch = await fixture.Outbox.GetMessagesToBePublishAsync(DateTimeOffset.UtcNow, invisibleUntil, 1);

        await Assert.That(firstBatch.Select(entry => entry.Message.Id).ToArray()).Count().IsEqualTo(1);
        await Assert.That(secondBatch.Select(entry => entry.Message.Id).ToArray()).Count().IsEqualTo(1);
        await Assert.That(firstBatch.Select(entry => entry.Message.Id).Intersect(secondBatch.Select(entry => entry.Message.Id))).IsEmpty();
        await Assert.That(thirdBatch).IsEmpty();
    }

    [Test]
    public async Task When_The_Claim_Lapses_Should_Become_Eligible_Again()
    {
        var fixture = PostgresFixture;
        await DepositAsync(fixture, "tests.message");
        var invisibleUntil = DateTimeOffset.UtcNow.AddMinutes(1);

        var firstBatch = await fixture.Outbox.GetMessagesToBePublishAsync(DateTimeOffset.UtcNow, invisibleUntil, 10);
        await Assert.That(firstBatch).Count().IsEqualTo(1);
        await fixture.ExecuteAsync(
            "UPDATE {Table} SET \"visible_timeout\" = @ExpiredAt;",
            new NpgsqlParameter("@ExpiredAt", DateTimeOffset.UtcNow.AddMinutes(-1)));

        var secondBatch = await fixture.Outbox.GetMessagesToBePublishAsync(DateTimeOffset.UtcNow, invisibleUntil, 10);

        await Assert.That(secondBatch.Select(entry => entry.Message.Id)).Contains("tests.message");
        await Assert.That(await fixture.ReadColumnAsync("attempts", "tests.message")).IsEqualTo(2);
    }

    [Test]
    public async Task When_Marking_As_Published_Should_Record_The_Application_Timestamp()
    {
        var fixture = PostgresFixture;
        await DepositAsync(fixture, "tests.message");
        var entry = (await fixture.Outbox.GetMessagesToBePublishAsync(
            DateTimeOffset.UtcNow, DateTimeOffset.UtcNow.AddMinutes(1), 10)).Single();
        var publishedAt = DateTimeOffset.UtcNow;

        await fixture.Outbox.MarkAsPublishedAsync(entry.Id, entry.ClaimToken, publishedAt);

        await Assert.That(ToDateTimeOffset(await fixture.ReadColumnAsync("published_at", "tests.message")))
            .IsEqualTo(TruncateToMicroseconds(publishedAt));
        await Assert.That(await fixture.ReadColumnAsync("visible_timeout", "tests.message")).IsNull();
    }

    [Test]
    public async Task When_A_Never_Claimed_Message_Waits_It_Should_Be_Eligible()
    {
        var fixture = PostgresFixture;
        await DepositAsync(fixture, "tests.message");

        await Assert.That(await fixture.ReadColumnAsync("visible_timeout", "tests.message")).IsNull();
    }

    [Test]
    public async Task When_An_Unrelated_Unique_Constraint_Is_Violated_Should_Throw()
    {
        var fixture = PostgresFixture;
        await fixture.ExecuteAsync(
            "ALTER TABLE {Table} ADD CONSTRAINT \"unique_publication_name\" UNIQUE (\"publication_name\");");
        await DepositAsync(fixture, "tests.original");
        var transaction = await fixture.Outbox.TransactionManager.BeginAsync();

        try
        {
            await Assert.That(async () => await fixture.Outbox.DepositAsync(
                    PostgresOutboxFixture.CreateMessage("tests.conflicting"), transaction))
                .Throws<PostgresException>();
        }
        finally
        {
            await DisposeAsync(transaction);
        }

        await Assert.That(await fixture.CountRowsAsync()).IsEqualTo(1);
    }

    private static async Task DepositAsync(PostgresOutboxFixture fixture, string messageId)
    {
        await DepositAsync(fixture, PostgresOutboxFixture.CreateMessage(messageId));
    }

    private static async Task DepositAsync(PostgresOutboxFixture fixture, Message message)
    {
        var transaction = await fixture.Outbox.TransactionManager.BeginAsync();
        await fixture.Outbox.DepositAsync(message, transaction);
        await transaction.CommitAsync();
        await DisposeAsync(transaction);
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

    private static DateTimeOffset ToDateTimeOffset(object? value)
    {
        return value switch
        {
            DateTime dateTime => new DateTimeOffset(dateTime.ToUniversalTime(), TimeSpan.Zero),
            DateTimeOffset dateTimeOffset => dateTimeOffset,
            _ => throw new InvalidOperationException(
                $"The outbox column was expected to be a timestamp, but got '{value?.GetType().Name ?? "null"}'.")
        };
    }

    private static DateTimeOffset TruncateToMicroseconds(DateTimeOffset value)
    {
        return new DateTimeOffset(value.Ticks - value.Ticks % 10, value.Offset);
    }
}
