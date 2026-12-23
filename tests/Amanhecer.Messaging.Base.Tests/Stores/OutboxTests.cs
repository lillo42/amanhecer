using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Mime;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Abstractions;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;
using Amanhecer.Abstractions.Messaging.Transactions;

namespace Amanhecer.Messaging.Base.Tests.Stores;

public abstract class OutboxTests<TOutbox>
    where TOutbox : class, IOutbox
{
    protected OutboxTestFixture<TOutbox> Fixture { get; private set; } = null!;

    protected TOutbox Outbox => Fixture.Store;

    protected abstract ValueTask<OutboxTestFixture<TOutbox>> CreateFixtureAsync();

    [Before(HookType.Test)]
    public async Task SetUp()
    {
        Fixture = await CreateFixtureAsync();
    }

    [After(HookType.Test)]
    public async Task TearDown()
    {
        if (Fixture is not null)
        {
            await Fixture.DisposeAsync();
        }

        Fixture = null!;
    }

    [Test]
    public async Task When_Depositing_A_Message_For_The_First_Time_Should_Return_Inserted()
    {
        var transaction = await Fixture.BeginTransactionAsync();
        try
        {
            var response = await Outbox.DepositAsync(Fixture.CreateMessage(), transaction);

            await Assert.That(response).IsEqualTo(OutboxStoreResponse.Inserted);
        }
        finally
        {
            await Fixture.DisposeTransaction(transaction);
        }
    }

    [Test]
    public async Task When_Depositing_A_Message_Twice_In_The_Same_Transaction_Should_Return_AlreadyInserted()
    {
        var transaction = await Fixture.BeginTransactionAsync();
        try
        {
            var message = Fixture.CreateMessage();
            await Outbox.DepositAsync(message, transaction);

            var second = await Outbox.DepositAsync(message, transaction);

            await Assert.That(second).IsEqualTo(OutboxStoreResponse.AlreadyInserted);
        }
        finally
        {
            await Fixture.DisposeTransaction(transaction);
        }
    }

    [Test]
    public async Task When_Depositing_A_Committed_Message_Again_Should_Return_AlreadyInserted()
    {
        var message = Fixture.CreateMessage();
        await Fixture.DepositCommittedAsync(message);

        var response = await Fixture.DepositCommittedAsync(message);

        await Assert.That(response).IsEqualTo(OutboxStoreResponse.AlreadyInserted);
    }

    [Test]
    public async Task When_Depositing_The_Same_Message_For_Another_Publication_Should_Return_Inserted()
    {
        var messageId = Guid.NewGuid().ToString();
        await Fixture.DepositCommittedAsync(Fixture.CreateMessage(messageId, "tests.first"));

        var response = await Fixture.DepositCommittedAsync(Fixture.CreateMessage(messageId, "tests.second"));

        await Assert.That(response).IsEqualTo(OutboxStoreResponse.Inserted);
    }

    [Test]
    public async Task When_Marking_One_Publication_As_Published_Should_Preserve_Another_With_The_Same_Message_Id()
    {
        var messageId = Guid.NewGuid().ToString();
        await Fixture.DepositCommittedAsync(Fixture.CreateMessage(messageId, "tests.first"));
        await Fixture.DepositCommittedAsync(Fixture.CreateMessage(messageId, "tests.second"));
        var entries = await ClaimAsync(DateTimeOffset.UtcNow.AddMinutes(1), 10);
        var first = entries.Single(entry => entry.PublicationName == "tests.first");

        await Outbox.MarkAsPublishedAsync(first.Id, first.ClaimToken, DateTimeOffset.UtcNow);

        var reclaimed = await Outbox.GetMessagesToBePublishAsync(
            DateTimeOffset.UtcNow.AddMinutes(2), DateTimeOffset.UtcNow.AddMinutes(3), 10);

        await Assert.That(reclaimed.Single().PublicationName).IsEqualTo("tests.second");
    }

    [Test]
    public async Task When_A_Duplicate_Has_A_Different_Payload_Should_Preserve_The_Original_Message()
    {
        var original = Fixture.CreateMessage("tests.message", "tests.publication");
        original.Payload = "original payload"u8.ToArray();
        var replacement = Fixture.CreateMessage("tests.message", "tests.publication");
        replacement.Payload = "replacement payload"u8.ToArray();
        var transaction = await Fixture.BeginTransactionAsync();
        await Outbox.DepositAsync(original, transaction);
        var duplicate = await Outbox.DepositAsync(replacement, transaction);
        await Fixture.CommitAsync(transaction);

        var claimed = (await ClaimAsync(
            DateTimeOffset.UtcNow.AddMinutes(1), 10)).Single();

        await Assert.That(duplicate).IsEqualTo(OutboxStoreResponse.AlreadyInserted);
        await Assert.That(claimed.Message.Payload.ToArray()).IsEquivalentTo(original.Payload.ToArray());
    }

    [Test]
    public async Task When_A_Duplicate_Is_Followed_By_A_New_Message_Should_Commit_The_New_Message()
    {
        var original = Fixture.CreateMessage("tests.original", "tests.publication");
        original.Payload = "original payload"u8.ToArray();
        await Fixture.DepositCommittedAsync(original);
        var duplicate = Fixture.CreateMessage("tests.original", "tests.publication");
        duplicate.Payload = "replacement payload"u8.ToArray();
        var fresh = Fixture.CreateMessage("tests.fresh", "tests.publication");
        var transaction = await Fixture.BeginTransactionAsync();
        var duplicateResponse = await Outbox.DepositAsync(duplicate, transaction);
        var freshResponse = await Outbox.DepositAsync(fresh, transaction);
        await Fixture.CommitAsync(transaction);

        var claimed = (await ClaimAsync(
            DateTimeOffset.UtcNow.AddMinutes(1), 10)).ToList();
        var storedOriginal = claimed.Single(entry => entry.Message.Id == original.Id);

        await Assert.That(duplicateResponse).IsEqualTo(OutboxStoreResponse.AlreadyInserted);
        await Assert.That(freshResponse).IsEqualTo(OutboxStoreResponse.Inserted);
        await Assert.That(claimed.Select(entry => entry.Message.Id)).Contains(fresh.Id);
        await Assert.That(storedOriginal.Message.Payload.ToArray()).IsEquivalentTo(original.Payload.ToArray());
    }

    [Test]
    public async Task When_Two_Deposits_Race_The_Same_Message_Exactly_One_Should_Insert()
    {
        var message = Fixture.CreateMessage();
        var responses = await Task.WhenAll(
            Fixture.DepositCommittedAsync(message).AsTask(),
            Fixture.DepositCommittedAsync(message).AsTask());

        var claimed = (await ClaimAsync(
            DateTimeOffset.UtcNow.AddMinutes(1), 10)).ToList();

        await Assert.That(responses.Count(response => response == OutboxStoreResponse.Inserted)).IsEqualTo(1);
        await Assert.That(responses.Count(response => response == OutboxStoreResponse.AlreadyInserted)).IsEqualTo(1);
        await Assert.That(claimed.Count).IsEqualTo(1);
    }

    [Test]
    public async Task When_Depositing_Without_Publication_Metadata_Should_Throw()
    {
        var message = Fixture.CreateMessage();
        message.Metadata.Remove(MetadataName.Publication);
        var transaction = await Fixture.BeginTransactionAsync();

        try
        {
            await Assert.That(async () => await Outbox.DepositAsync(message, transaction))
                .Throws<KeyNotFoundException>();
        }
        finally
        {
            await Fixture.DisposeTransaction(transaction);
        }
    }

    [Test]
    public async Task When_Committing_A_Deposit_Should_Make_The_Message_Claimable()
    {
        var message = Fixture.CreateMessage();
        await Fixture.DepositCommittedAsync(message);

        var claimed = await ClaimAsync(DateTimeOffset.UtcNow.AddMinutes(1), 10);

        await Assert.That(claimed.Select(entry => entry.Message.Id)).Contains(message.Id);
    }

    [Test]
    public async Task When_Rolling_Back_Should_Release_The_Dedup_Claim()
    {
        var message = Fixture.CreateMessage();
        var transaction = await Fixture.BeginTransactionAsync();
        await Outbox.DepositAsync(message, transaction);
        await Fixture.RollbackAsync(transaction);

        var redeposited = await Fixture.DepositCommittedAsync(message);

        await Assert.That(redeposited).IsEqualTo(OutboxStoreResponse.Inserted);
    }

    [Test]
    public async Task When_Disposing_Without_Commit_Should_Roll_Back()
    {
        var message = Fixture.CreateMessage();
        var transaction = await Fixture.BeginTransactionAsync();
        await Outbox.DepositAsync(message, transaction);
        await Fixture.DisposeTransaction(transaction);

        var redeposited = await Fixture.DepositCommittedAsync(message);

        await Assert.That(redeposited).IsEqualTo(OutboxStoreResponse.Inserted);
    }

    [Test]
    public async Task When_Committing_And_Then_Disposing_Should_Keep_The_Claim()
    {
        var message = Fixture.CreateMessage();
        await Fixture.DepositCommittedAsync(message);

        var redeposited = await Fixture.DepositCommittedAsync(message);

        await Assert.That(redeposited).IsEqualTo(OutboxStoreResponse.AlreadyInserted);
    }

    [Test]
    public async Task When_Loading_A_Message_Deposited_Under_A_Rolled_Back_Transaction_Should_Not_Return_It()
    {
        var message = Fixture.CreateMessage();
        var transaction = await Fixture.BeginTransactionAsync();
        await Outbox.DepositAsync(message, transaction);
        await Fixture.RollbackAsync(transaction);

        var messages = await ClaimAsync(DateTimeOffset.UtcNow.AddMinutes(1), 100);

        await Assert.That(messages).IsEmpty();
    }

    [Test]
    public async Task When_Rolling_Back_A_Transaction_Without_Inserts_Should_Not_Release_Foreign_Claims()
    {
        var message = Fixture.CreateMessage();
        await Fixture.DepositCommittedAsync(message);
        var second = await Fixture.BeginTransactionAsync();
        await Fixture.RollbackAsync(second);

        var redeposited = await Fixture.DepositCommittedAsync(message);

        await Assert.That(redeposited).IsEqualTo(OutboxStoreResponse.AlreadyInserted);
    }

    [Test]
    public async Task When_Depositing_With_A_Foreign_Transaction_Should_Throw()
    {
        await Assert.That(async () => await Outbox.DepositAsync(Fixture.CreateMessage(), new NoTransaction()))
            .Throws<ArgumentException>();
    }

    [Test]
    public async Task When_Cleaning_With_A_Foreign_Transaction_Should_Throw()
    {
        await Assert.That(async () => await Outbox.CleanupAsync(DateTimeOffset.UtcNow, 100, new NoTransaction()))
            .Throws<ArgumentException>();
    }

    [Test]
    public async Task When_Loading_More_Than_The_Batch_Size_Should_Return_At_Most_That_Many()
    {
        for (var i = 0; i < 5; i++)
        {
            await Fixture.DepositCommittedAsync(Fixture.CreateMessage());
        }

        var messages = await ClaimAsync(DateTimeOffset.UtcNow.AddMinutes(1), 2);

        await Assert.That(messages.Count()).IsEqualTo(2);
    }

    [Test]
    public async Task When_Messages_Are_Already_Claimed_Should_Not_Return_Them_Again()
    {
        await Fixture.DepositCommittedAsync(Fixture.CreateMessage());
        var visibleUntil = DateTimeOffset.UtcNow.AddMinutes(1);

        var first = (await ClaimAsync(visibleUntil, 100)).ToList();
        var second = (await ClaimAsync(visibleUntil, 100)).ToList();

        await Assert.That(first.Count).IsEqualTo(1);
        await Assert.That(second).IsEmpty();
    }

    [Test]
    public async Task When_The_Claim_Has_Already_Expired_Should_Return_The_Message_Again()
    {
        var message = Fixture.CreateMessage();
        await Fixture.DepositCommittedAsync(message);

        var first = (await ClaimAsync(
            DateTimeOffset.UtcNow.AddMinutes(-1), 100)).ToList();
        var second = (await ClaimAsync(
            DateTimeOffset.UtcNow.AddMinutes(1), 100)).ToList();

        await Assert.That(first.Count).IsEqualTo(1);
        await Assert.That(second.Count).IsEqualTo(1);
        await Assert.That(second[0].Message.Id).IsEqualTo(message.Id);
    }

    [Test]
    public async Task When_Claiming_Small_Batches_Should_Return_All_Messages()
    {
        await Fixture.DepositCommittedAsync(Fixture.CreateMessage());
        await Fixture.DepositCommittedAsync(Fixture.CreateMessage());
        var invisibleUntil = DateTimeOffset.UtcNow.AddMinutes(1);

        var first = await ClaimAsync(invisibleUntil, 1);
        var second = await ClaimAsync(invisibleUntil, 1);

        var claimedIds = first.Select(entry => entry.Id).Concat(second.Select(entry => entry.Id)).ToArray();
        await Assert.That(claimedIds.Length).IsEqualTo(2);
        await Assert.That(claimedIds.Distinct().Count()).IsEqualTo(2);
    }

    [Test]
    public async Task When_Claiming_Concurrently_Should_Return_Disjoint_Messages()
    {
        await Fixture.DepositCommittedAsync(Fixture.CreateMessage());
        await Fixture.DepositCommittedAsync(Fixture.CreateMessage());
        var invisibleUntil = DateTimeOffset.UtcNow.AddMinutes(1);

        var batches = await Task.WhenAll(
            ClaimAsync(invisibleUntil, 1).AsTask(),
            ClaimAsync(invisibleUntil, 1).AsTask());
        var claimedIds = batches.SelectMany(batch => batch.Select(entry => entry.Id)).ToArray();

        await Assert.That(claimedIds.Length).IsEqualTo(2);
        await Assert.That(claimedIds.Distinct().Count()).IsEqualTo(2);
    }

    [Test]
    public async Task When_Marking_A_Message_As_Published_Should_Not_Return_It_Again()
    {
        var message = Fixture.CreateMessage();
        await Fixture.DepositCommittedAsync(message);
        var entry = (await ClaimAsync(DateTimeOffset.UtcNow.AddMinutes(1), 10)).Single();

        await Outbox.MarkAsPublishedAsync(entry.Id, entry.ClaimToken, DateTimeOffset.UtcNow);
        var messages = await ClaimAsync(DateTimeOffset.UtcNow.AddMinutes(1), 10);

        await Assert.That(messages).IsEmpty();
    }

    [Test]
    public async Task When_Marking_An_Unknown_Message_As_Published_Should_Not_Throw()
    {
        await Outbox.MarkAsPublishedAsync(Guid.NewGuid(), Guid.NewGuid(), DateTimeOffset.UtcNow);

        var messages = await ClaimAsync(DateTimeOffset.UtcNow.AddMinutes(1), 10);

        await Assert.That(messages).IsEmpty();
    }

    [Test]
    public async Task When_A_Published_Message_Is_Deposited_Again_Should_Return_AlreadyInserted()
    {
        var message = Fixture.CreateMessage();
        await Fixture.DepositCommittedAsync(message);
        var entry = (await ClaimAsync(DateTimeOffset.UtcNow.AddMinutes(1), 10)).Single();
        await Outbox.MarkAsPublishedAsync(entry.Id, entry.ClaimToken, DateTimeOffset.UtcNow);

        var redeposited = await Fixture.DepositCommittedAsync(message);

        await Assert.That(redeposited).IsEqualTo(OutboxStoreResponse.AlreadyInserted);
    }

    [Test]
    public async Task When_Claiming_Should_Round_Trip_The_Message()
    {
        var depositedAt = new DateTimeOffset(2026, 1, 2, 3, 4, 5, 6, TimeSpan.FromHours(2));
        var message = Fixture.CreateMessage("tests.message", "tests.publication");
        message.Baggage = new Baggage { ["baggage.key"] = "baggage.value" };
        message.TraceState = new TraceState { ["trace.key"] = "trace.value" };
        message.Headers = new Dictionary<string, object?> { ["header.key"] = "header.value" };
        message.CorrelationId = "tests.correlation";
        message.ContentEncoding = "utf-8";
        message.ContentType = new ContentType("application/json");
        message.Time = depositedAt;
        message.TraceParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        message.PartitionKey = "tests.partition";
        message.ReplyTo = "tests.reply";
        message.Source = new Uri("urn:amanhecer:tests");
        message.DataSchema = new Uri("urn:amanhecer:tests:schema");
        message.DataRef = "tests.dataref";
        message.SpecVersion = "1.0";
        message.Subject = "tests.subject";
        message.Type = "tests.type";
        await Fixture.DepositCommittedAsync(message);

        var claimed = (await ClaimAsync(
            DateTimeOffset.UtcNow.AddMinutes(1), 10)).Single();
        var roundTripped = claimed.Message;

        await Assert.That(claimed.Id).IsNotEqualTo(Guid.Empty);
        await Assert.That(claimed.PublicationName).IsEqualTo("tests.publication");
        await Assert.That(claimed.RoutingKey).IsEqualTo("tests.publication");
        await Assert.That(claimed.Attempts).IsEqualTo(1);
        await Assert.That(roundTripped.Id).IsEqualTo(message.Id);
        await Assert.That(roundTripped.Type).IsEqualTo(message.Type);
        await Assert.That(roundTripped.Subject).IsEqualTo(message.Subject);
        await Assert.That(roundTripped.CorrelationId).IsEqualTo(message.CorrelationId);
        await Assert.That(roundTripped.ContentEncoding).IsEqualTo(message.ContentEncoding);
        await Assert.That(roundTripped.ContentType.ToString()).IsEqualTo(message.ContentType.ToString());
        await Assert.That(roundTripped.Payload.ToArray()).IsEquivalentTo(message.Payload.ToArray());
        await Assert.That(roundTripped.Time).IsEqualTo(depositedAt);
        await Assert.That(roundTripped.SpecVersion).IsEqualTo(message.SpecVersion);
        await Assert.That(roundTripped.TraceParent).IsEqualTo(message.TraceParent);
        await Assert.That(roundTripped.TraceState!.Single())
            .IsEqualTo(new KeyValuePair<string, string>("trace.key", "trace.value"));
        await Assert.That(roundTripped.Baggage!.Single())
            .IsEqualTo(new KeyValuePair<string, string?>("baggage.key", "baggage.value"));
        await Assert.That(roundTripped.Headers.Single())
            .IsEqualTo(new KeyValuePair<string, object?>("header.key", "header.value"));
        await Assert.That(roundTripped.PartitionKey).IsEqualTo(message.PartitionKey);
        await Assert.That(roundTripped.ReplyTo).IsEqualTo(message.ReplyTo);
        await Assert.That(roundTripped.Source).IsEqualTo(message.Source);
        await Assert.That(roundTripped.DataSchema).IsEqualTo(message.DataSchema);
        await Assert.That(roundTripped.DataRef).IsEqualTo(message.DataRef);
    }

    [Test]
    public async Task When_Depositing_Is_Cancelled_Should_Throw_OperationCanceledException()
    {
        var transaction = await Fixture.BeginTransactionAsync();
        try
        {
            await Assert.That(async () => await Outbox.DepositAsync(
                    Fixture.CreateMessage(), transaction, new CancellationToken(true)))
                .Throws<OperationCanceledException>();
        }
        finally
        {
            await Fixture.DisposeTransaction(transaction);
        }
    }

    [Test]
    public async Task When_Claiming_Is_Cancelled_Should_Throw_OperationCanceledException()
    {
        await Assert.That(async () => await ClaimAsync(
                DateTimeOffset.UtcNow.AddMinutes(1), 100, new CancellationToken(true)))
            .Throws<OperationCanceledException>();
    }

    [Test]
    public async Task When_Marking_As_Published_Is_Cancelled_Should_Throw_OperationCanceledException()
    {
        await Assert.That(async () => await Outbox.MarkAsPublishedAsync(
                Guid.NewGuid(), Guid.NewGuid(), DateTimeOffset.UtcNow, new CancellationToken(true)))
            .Throws<OperationCanceledException>();
    }

    [Test]
    public async Task When_Outbox_Cleanup_Is_Cancelled_Should_Throw_OperationCanceledException()
    {
        var transaction = await Fixture.BeginTransactionAsync();
        try
        {
            await Assert.That(async () => await Outbox.CleanupAsync(
                    DateTimeOffset.UtcNow, 100, transaction, new CancellationToken(true)))
                .Throws<OperationCanceledException>();
        }
        finally
        {
            await Fixture.DisposeTransaction(transaction);
        }
    }

    [Test]
    public async Task When_Entries_Are_Older_Than_The_Cutoff_Cleanup_Should_Remove_Only_Them()
    {
        var now = DateTimeOffset.UtcNow;
        var old = Fixture.CreateMessage();
        var recent = Fixture.CreateMessage();
        await Fixture.DepositAtAsync(old, now.AddDays(-2));
        await Fixture.DepositAtAsync(recent, now);
        var entries = await ClaimAsync(now.AddMinutes(1), 100);
        foreach (var entry in entries)
        {
            await Outbox.MarkAsPublishedAsync(
                entry.Id, entry.ClaimToken, entry.Message.Id == old.Id ? now.AddDays(-2) : now);
        }

        var cleanup = await Fixture.BeginTransactionAsync();
        await Outbox.CleanupAsync(now.AddDays(-1), 100, cleanup);
        await Fixture.CommitAsync(cleanup);

        await Assert.That(await Fixture.CountEntriesAsync()).IsEqualTo(1);
        await Assert.That(await Fixture.DepositCommittedAsync(old)).IsEqualTo(OutboxStoreResponse.Inserted);
        await Assert.That(await Fixture.DepositCommittedAsync(recent)).IsEqualTo(OutboxStoreResponse.AlreadyInserted);
    }

    [Test]
    public async Task When_An_Entry_Is_Pending_Cleanup_Should_Retain_It()
    {
        var message = Fixture.CreateMessage();
        await Fixture.DepositAtAsync(message, DateTimeOffset.UtcNow.AddDays(-2));
        var cleanup = await Fixture.BeginTransactionAsync();
        await Outbox.CleanupAsync(DateTimeOffset.UtcNow.AddDays(1), 100, cleanup);
        await Fixture.CommitAsync(cleanup);

        var response = await Fixture.DepositCommittedAsync(message);

        await Assert.That(response).IsEqualTo(OutboxStoreResponse.AlreadyInserted);
    }

    [Test]
    public async Task When_Cleanup_Exceeds_The_Batch_Size_Should_Remove_At_Most_That_Many()
    {
        var messages = Enumerable.Range(0, 5).Select(_ => Fixture.CreateMessage()).ToArray();
        foreach (var message in messages)
        {
            await Fixture.DepositCommittedAsync(message);
        }

        var entries = await ClaimAsync(DateTimeOffset.UtcNow.AddMinutes(1), 100);
        foreach (var entry in entries)
        {
            await Outbox.MarkAsPublishedAsync(entry.Id, entry.ClaimToken, DateTimeOffset.UtcNow);
        }

        var cleanup = await Fixture.BeginTransactionAsync();
        await Outbox.CleanupAsync(DateTimeOffset.UtcNow.AddMinutes(1), 2, cleanup);
        await Fixture.CommitAsync(cleanup);

        await Assert.That(await Fixture.CountEntriesAsync()).IsEqualTo(3);
    }

    [Test]
    public async Task When_Renewing_A_Claim_Should_Extend_Its_Visibility()
    {
        await Fixture.DepositCommittedAsync(Fixture.CreateMessage());
        var entry = (await ClaimAsync(DateTimeOffset.UtcNow.AddMinutes(1), 10)).Single();
        var renewedUntil = DateTimeOffset.UtcNow.AddMinutes(5);

        var renewed = await Outbox.RenewClaimsAsync([entry.Id], entry.ClaimToken, renewedUntil);

        await Assert.That(renewed).IsEqualTo(1);
        var reclaimed = await Outbox.GetMessagesToBePublishAsync(
            DateTimeOffset.UtcNow.AddMinutes(2), DateTimeOffset.UtcNow.AddMinutes(3), 10);
        await Assert.That(reclaimed).IsEmpty();
    }

    [Test]
    public async Task When_A_Stale_Token_Completes_An_Entry_Should_Not_Complete_The_New_Claim()
    {
        await Fixture.DepositCommittedAsync(Fixture.CreateMessage());
        var first = (await ClaimAsync(DateTimeOffset.UtcNow.AddMinutes(-1), 10)).Single();
        var second = (await ClaimAsync(DateTimeOffset.UtcNow.AddMinutes(5), 10)).Single();

        await Outbox.MarkAsPublishedAsync(first.Id, first.ClaimToken, DateTimeOffset.UtcNow);

        var statistics = await Outbox.GetStatisticsAsync();
        await Assert.That(second.ClaimToken).IsNotEqualTo(first.ClaimToken);
        await Assert.That(statistics.PendingCount).IsEqualTo(1);
    }

    [Test]
    public async Task When_An_Entry_Is_Marked_As_Failed_Should_Not_Be_Claimable()
    {
        var message = Fixture.CreateMessage();
        await Fixture.DepositCommittedAsync(message);
        var entry = (await ClaimAsync(DateTimeOffset.UtcNow.AddMinutes(1), 10)).Single();

        await Outbox.MarkAsFailedAsync(entry.Id, entry.ClaimToken, "Publish failed.", DateTimeOffset.UtcNow);

        var reclaimed = await Outbox.GetMessagesToBePublishAsync(
            DateTimeOffset.UtcNow.AddMinutes(2), DateTimeOffset.UtcNow.AddMinutes(3), 10);
        var statistics = await Outbox.GetStatisticsAsync();
        await Assert.That(reclaimed).IsEmpty();
        await Assert.That(statistics.PendingCount).IsEqualTo(0);
        await Assert.That(statistics.TerminallyFailedCount).IsEqualTo(1);
    }

    [Test]
    public async Task When_Getting_Statistics_Should_Count_Pending_Entries_And_Report_The_Oldest()
    {
        var now = DateTimeOffset.UtcNow;
        var oldest = Fixture.CreateMessage();
        await Fixture.DepositAtAsync(oldest, now.AddDays(-2));
        await Fixture.DepositAtAsync(Fixture.CreateMessage(), now.AddDays(-1));

        var statistics = await Outbox.GetStatisticsAsync();

        await Assert.That(statistics.PendingCount).IsEqualTo(2);
        await Assert.That(statistics.TerminallyFailedCount).IsEqualTo(0);
        await Assert.That(statistics.OldestPendingAt).IsNotNull();
        await Assert.That(statistics.OldestPendingAt.Value)
            .IsGreaterThanOrEqualTo(now.AddDays(-2).AddSeconds(-1));
        await Assert.That(statistics.OldestPendingAt.Value)
            .IsLessThanOrEqualTo(now.AddDays(-2).AddSeconds(1));
    }

    private ValueTask<IEnumerable<OutboxEntry>> ClaimAsync(
        DateTimeOffset invisibleUntil, int batchSize, CancellationToken cancellationToken = default)
    {
        return Outbox.GetMessagesToBePublishAsync(
            DateTimeOffset.UtcNow, invisibleUntil, batchSize, cancellationToken);
    }
}
