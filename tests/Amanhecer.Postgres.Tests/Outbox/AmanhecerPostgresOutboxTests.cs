using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Abstractions.Messaging.Transactions;
using Amanhecer.Messaging.Transactions;
using Npgsql;

namespace Amanhecer.Postgres.Tests.Outbox;

public class AmanhecerPostgresOutboxTests
{
    [Test]
    public async Task When_Depositing_A_Message_Should_Record_It()
    {
        await using var fixture = await PostgresOutboxFixture.CreateAsync();
        var message = PostgresOutboxFixture.CreateMessage("tests.message");

        var transaction = await fixture.Outbox.TransactionManager.BeginAsync();
        var response = await fixture.Outbox.DepositAsync(message, transaction);
        await transaction.CommitAsync();
        await DisposeAsync(transaction);

        await Assert.That(response).IsEqualTo(OutboxStoreResponse.Inserted);
        await Assert.That(await fixture.CountRowsAsync()).IsEqualTo(1);
        await Assert.That(await fixture.ReadColumnAsync("publication_name", "tests.message"))
            .IsEqualTo("tests.publication");
    }

    [Test]
    public async Task When_Depositing_The_Same_Message_Twice_Should_Record_It_Once()
    {
        await using var fixture = await PostgresOutboxFixture.CreateAsync();
        var message = PostgresOutboxFixture.CreateMessage("tests.message");
        var transaction = await fixture.Outbox.TransactionManager.BeginAsync();

        var first = await fixture.Outbox.DepositAsync(message, transaction);
        var second = await fixture.Outbox.DepositAsync(message, transaction);
        await transaction.CommitAsync();
        await DisposeAsync(transaction);

        await Assert.That(first).IsEqualTo(OutboxStoreResponse.Inserted);
        await Assert.That(second).IsEqualTo(OutboxStoreResponse.AlreadyInserted);
        await Assert.That(await fixture.CountRowsAsync()).IsEqualTo(1);
    }

    [Test]
    public async Task When_The_Deposit_Transaction_Rolls_Back_Should_Record_Nothing()
    {
        await using var fixture = await PostgresOutboxFixture.CreateAsync();
        var message = PostgresOutboxFixture.CreateMessage();
        var transaction = await fixture.Outbox.TransactionManager.BeginAsync();

        await fixture.Outbox.DepositAsync(message, transaction);
        await transaction.RollbackAsync();
        await DisposeAsync(transaction);

        await Assert.That(await fixture.CountRowsAsync()).IsEqualTo(0);
    }

    [Test]
    public async Task When_Depositing_Without_Publication_Metadata_Should_Throw()
    {
        await using var fixture = await PostgresOutboxFixture.CreateAsync();
        var message = PostgresOutboxFixture.CreateMessage();
        message.Metadata.Remove(MetadataName.Publication);

        var transaction = await fixture.Outbox.TransactionManager.BeginAsync();
        try
        {
            await Assert.That(async () =>
                    await fixture.Outbox.DepositAsync(message, transaction))
                .Throws<KeyNotFoundException>();
        }
        finally
        {
            await DisposeAsync(transaction);
        }
    }

    [Test]
    public async Task When_Depositing_With_A_Non_Rds_Transaction_Should_Throw()
    {
        await using var fixture = await PostgresOutboxFixture.CreateAsync();
        var message = PostgresOutboxFixture.CreateMessage();

        await Assert.That(async () =>
                await fixture.Outbox.DepositAsync(message, new AmanhecerNoTransaction()))
            .Throws<ArgumentException>();
    }

    [Test]
    public async Task When_Claiming_Should_Return_Ready_Messages_In_Insertion_Order()
    {
        await using var fixture = await PostgresOutboxFixture.CreateAsync();
        await DepositAsync(fixture, "tests.first");
        await DepositAsync(fixture, "tests.second");
        await DepositAsync(fixture, "tests.third");

        // Same-millisecond deposits order arbitrarily, so the insertion order is stamped
        // explicitly: third, then first, then second.
        await fixture.ExecuteAsync(
            "UPDATE {Table} SET \"inserted_at\" = clock_timestamp() - interval '3 minutes' WHERE \"message_id\" = 'tests.third';"
            + "UPDATE {Table} SET \"inserted_at\" = clock_timestamp() - interval '2 minutes' WHERE \"message_id\" = 'tests.first';"
            + "UPDATE {Table} SET \"inserted_at\" = clock_timestamp() - interval '1 minute' WHERE \"message_id\" = 'tests.second';");

        var messages = await fixture.Outbox.GetMessagesToBePublishAsync(
            DateTimeOffset.UtcNow.AddMinutes(1), 10);

        await Assert.That(messages.Select(m => m.Id).ToArray())
            .IsEquivalentTo(new[] { "tests.third", "tests.first", "tests.second" });
    }

    [Test]
    public async Task When_Claiming_Should_Stamp_The_Visibility_And_Attempts()
    {
        await using var fixture = await PostgresOutboxFixture.CreateAsync();
        await DepositAsync(fixture, "tests.message");
        var invisibleUntil = DateTimeOffset.UtcNow.AddMinutes(1);

        await fixture.Outbox.GetMessagesToBePublishAsync(invisibleUntil, 10);

        await Assert.That(await fixture.ReadColumnAsync("attempts", "tests.message")).IsEqualTo(1);
        await Assert.That(ToDateTimeOffset(await fixture.ReadColumnAsync("visible_timeout", "tests.message")))
            .IsEqualTo(TruncateToMicroseconds(invisibleUntil));
    }

    [Test]
    public async Task When_Claiming_Should_Not_Return_The_Same_Message_Twice()
    {
        await using var fixture = await PostgresOutboxFixture.CreateAsync();
        await DepositAsync(fixture, "tests.first");
        await DepositAsync(fixture, "tests.second");
        var invisibleUntil = DateTimeOffset.UtcNow.AddMinutes(1);

        var firstBatch = await fixture.Outbox.GetMessagesToBePublishAsync(invisibleUntil, 1);
        var secondBatch = await fixture.Outbox.GetMessagesToBePublishAsync(invisibleUntil, 1);
        var thirdBatch = await fixture.Outbox.GetMessagesToBePublishAsync(invisibleUntil, 1);

        await Assert.That(firstBatch.Select(m => m.Id).ToArray()).Count().IsEqualTo(1);
        await Assert.That(secondBatch.Select(m => m.Id).ToArray()).Count().IsEqualTo(1);
        await Assert.That(firstBatch.Select(m => m.Id).Intersect(secondBatch.Select(m => m.Id))).IsEmpty();
        await Assert.That(thirdBatch).IsEmpty();
    }

    [Test]
    public async Task When_Claiming_Concurrently_Should_Return_Disjoint_Messages()
    {
        await using var fixture = await PostgresOutboxFixture.CreateAsync();
        await DepositAsync(fixture, "tests.first");
        await DepositAsync(fixture, "tests.second");
        var invisibleUntil = DateTimeOffset.UtcNow.AddMinutes(1);

        var batches = await Task.WhenAll(
            fixture.Outbox.GetMessagesToBePublishAsync(invisibleUntil, 1).AsTask(),
            fixture.Outbox.GetMessagesToBePublishAsync(invisibleUntil, 1).AsTask());

        var claimedIds = batches.SelectMany(m => m.Select(x => x.Id)).ToArray();
        await Assert.That(claimedIds).Count().IsEqualTo(2);
        await Assert.That(claimedIds.Distinct()).Count().IsEqualTo(2);
    }

    [Test]
    public async Task When_The_Claim_Lapses_Should_Become_Eligible_Again()
    {
        await using var fixture = await PostgresOutboxFixture.CreateAsync();
        await DepositAsync(fixture, "tests.message");
        var invisibleUntil = DateTimeOffset.UtcNow.AddMinutes(1);

        var firstBatch = await fixture.Outbox.GetMessagesToBePublishAsync(invisibleUntil, 10);
        await Assert.That(firstBatch).Count().IsEqualTo(1);

        // Simulate the claim lapsing: the publisher crashed before marking the message
        // published and the visibility window it stamped has passed.
        await fixture.ExecuteAsync(
            "UPDATE {Table} SET \"visible_timeout\" = clock_timestamp() - interval '1 minute';");

        var secondBatch = await fixture.Outbox.GetMessagesToBePublishAsync(invisibleUntil, 10);

        await Assert.That(secondBatch.Select(m => m.Id)).Contains("tests.message");
        await Assert.That(await fixture.ReadColumnAsync("attempts", "tests.message")).IsEqualTo(2);
    }

    [Test]
    public async Task When_A_Never_Claimed_Message_Waits_It_Should_Be_Eligible()
    {
        await using var fixture = await PostgresOutboxFixture.CreateAsync();
        await DepositAsync(fixture, "tests.message");

        await Assert.That(await fixture.ReadColumnAsync("visible_timeout", "tests.message")).IsNull();
    }

    [Test]
    public async Task When_Marking_As_Published_Should_Remove_The_Entry()
    {
        await using var fixture = await PostgresOutboxFixture.CreateAsync();
        await DepositAsync(fixture, "tests.message");
        await fixture.Outbox.GetMessagesToBePublishAsync(DateTimeOffset.UtcNow.AddMinutes(1), 10);

        await fixture.Outbox.MarkAsPublishedAsync("tests.message");

        await Assert.That(await fixture.CountRowsAsync()).IsEqualTo(0);
        await Assert.That(await fixture.Outbox.GetMessagesToBePublishAsync(
            DateTimeOffset.UtcNow.AddMinutes(1), 10)).IsEmpty();
    }

    [Test]
    public async Task When_Marking_An_Unknown_Message_As_Published_Should_Succeed()
    {
        await using var fixture = await PostgresOutboxFixture.CreateAsync();

        await fixture.Outbox.MarkAsPublishedAsync("tests.unknown");

        await Assert.That(await fixture.CountRowsAsync()).IsEqualTo(0);
    }

    [Test]
    public async Task When_Cleaning_Up_Should_Remove_Only_Older_Entries()
    {
        await using var fixture = await PostgresOutboxFixture.CreateAsync();
        await DepositAsync(fixture, "tests.old");
        await DepositAsync(fixture, "tests.recent");
        await fixture.ExecuteAsync(
            "UPDATE {Table} SET \"inserted_at\" = clock_timestamp() - interval '1 day' WHERE \"message_id\" = 'tests.old';"
            + "UPDATE {Table} SET \"inserted_at\" = clock_timestamp() + interval '1 day' WHERE \"message_id\" = 'tests.recent';");
        var transaction = await fixture.Outbox.TransactionManager.BeginAsync();

        await fixture.Outbox.CleanupAsync(DateTimeOffset.UtcNow, 10, transaction);
        await transaction.CommitAsync();
        await DisposeAsync(transaction);

        await Assert.That(await fixture.CountRowsAsync()).IsEqualTo(1);
        await Assert.That(await fixture.ReadColumnAsync("message_id", "tests.recent")).IsNotNull();

        // The recent entry must survive: it was deposited moments ago, but to make the
        // assertion independent of the deposit's timing, its deposit time is pushed into
        // the future explicitly.
        await Assert.That(await fixture.ReadColumnAsync("message_id", "tests.old")).IsNull();
    }

    [Test]
    public async Task When_Cleaning_Up_Should_Respect_The_Batch_Size()
    {
        await using var fixture = await PostgresOutboxFixture.CreateAsync();
        await DepositAsync(fixture, "tests.first");
        await DepositAsync(fixture, "tests.second");
        await DepositAsync(fixture, "tests.third");
        await fixture.ExecuteAsync(
            "UPDATE {Table} SET \"inserted_at\" = clock_timestamp() - interval '1 day';");
        var transaction = await fixture.Outbox.TransactionManager.BeginAsync();

        await fixture.Outbox.CleanupAsync(DateTimeOffset.UtcNow, 2, transaction);
        await transaction.CommitAsync();
        await DisposeAsync(transaction);

        await Assert.That(await fixture.CountRowsAsync()).IsEqualTo(1);
    }

    [Test]
    public async Task When_Cleaning_Up_With_A_Non_Rds_Transaction_Should_Throw()
    {
        await using var fixture = await PostgresOutboxFixture.CreateAsync();

        await Assert.That(async () =>
                await fixture.Outbox.CleanupAsync(DateTimeOffset.UtcNow, 10, new AmanhecerNoTransaction()))
            .Throws<ArgumentException>();
    }

    [Test]
    public async Task When_Claiming_Should_Round_Trip_The_Message()
    {
        await using var fixture = await PostgresOutboxFixture.CreateAsync();
        var depositedAt = new DateTimeOffset(2026, 1, 2, 3, 4, 5, 6, TimeSpan.FromHours(2));
        var message = PostgresOutboxFixture.CreateMessage("tests.message");
        message.Baggage = new Baggage { ["baggage.key"] = "baggage.value" };
        message.TraceState = new TraceState { ["trace.key"] = "trace.value" };
        message.Headers = new Dictionary<string, object?> { ["header.key"] = "header.value" };
        message.CorrelationId = "tests.correlation";
        message.Time = depositedAt;
        message.TraceParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        message.PartitionKey = "tests.partition";
        message.ReplyTo = "tests.reply";
        message.Source = new Uri("urn:amanhecer:tests");
        message.DataSchema = new Uri("urn:amanhecer:tests:schema");
        message.DataRef = "tests.dataref";

        await DepositAsync(fixture, message);
        var claimed = (await fixture.Outbox.GetMessagesToBePublishAsync(
            DateTimeOffset.UtcNow.AddMinutes(1), 10)).Single();

        await Assert.That(claimed.Id).IsEqualTo(message.Id);
        await Assert.That(claimed.Type).IsEqualTo(message.Type);
        await Assert.That(claimed.Subject).IsEqualTo(message.Subject);
        await Assert.That(claimed.CorrelationId).IsEqualTo(message.CorrelationId);
        await Assert.That(claimed.ContentType.ToString()).IsEqualTo("application/json");
        await Assert.That(claimed.Payload.ToArray()).IsEquivalentTo(message.Payload.ToArray());
        await Assert.That(claimed.Time).IsEqualTo(depositedAt);
        await Assert.That(claimed.TraceParent).IsEqualTo(message.TraceParent);
        await Assert.That(claimed.TraceState!.Single()).IsEqualTo(new KeyValuePair<string, string>("trace.key", "trace.value"));
        await Assert.That(claimed.Baggage!.Single()).IsEqualTo(new KeyValuePair<string, string?>("baggage.key", "baggage.value"));
        await Assert.That(claimed.Headers.Single()).IsEqualTo(new KeyValuePair<string, object?>("header.key", "header.value"));
        await Assert.That(claimed.PartitionKey).IsEqualTo(message.PartitionKey);
        await Assert.That(claimed.ReplyTo).IsEqualTo(message.ReplyTo);
        await Assert.That(claimed.Source).IsEqualTo(message.Source);
        await Assert.That(claimed.DataSchema).IsEqualTo(message.DataSchema);
        await Assert.That(claimed.DataRef).IsEqualTo(message.DataRef);
    }

    // Deposits a message through its own committed transaction: the outbox entry becomes
    // visible to other connections only when the deposit commits.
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

    // The outbox stamps timestamptz values, which Npgsql reads back as UTC DateTimes.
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

    // A timestamptz keeps microseconds, while .NET ticks are 100 nanoseconds: a clock with
    // sub-microsecond resolution (Linux) stamps instances Npgsql truncates on write, so
    // the expected value is truncated to the precision the store keeps.
    private static DateTimeOffset TruncateToMicroseconds(DateTimeOffset value)
    {
        return new DateTimeOffset(value.Ticks - value.Ticks % 10, value.Offset);
    }
}
