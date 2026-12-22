using System;

namespace Amanhecer.Abstractions.Messaging.Outboxes;

/// <summary>
/// Configuration of an <see cref="IOutbox"/>.
/// </summary>
public class OutboxConfiguration
{
    /// <summary>
    /// Gets or sets how long entries stay invisible to other publishers after being
    /// loaded by <see cref="IOutbox.GetMessagesToBePublishAsync"/>, so concurrent
    /// publisher loops do not load and post the same message twice. A message whose
    /// publish failed becomes eligible again once the timeout lapses. Defaults to one
    /// minute.
    /// </summary>
    public TimeSpan VisibilityTimeout { get; set; } = TimeSpan.FromMinutes(1);

    /// <summary>
    /// Gets or sets the delay between publish polls of the outbox publisher, also used
    /// to back off after a failed publish run. Defaults to 10 milliseconds.
    /// </summary>
    public TimeSpan PollingDelay { get; set; } = TimeSpan.FromMilliseconds(10);

    /// <summary>
    /// Gets or sets the maximum number of messages loaded per publish poll. Defaults to
    /// <c>100</c>.
    /// </summary>
    public int PublishBatchSize { get; set; } = 100;

    /// <summary>
    /// Gets or sets the cleanup behaviour for published outbox entries, run by the outbox
    /// cleanup background service. <c>null</c> disables the cleanup.
    /// </summary>
    public OutboxCleanupConfiguration? Cleanup { get; set; }
}

/// <summary>
/// Configuration of the deletion of published outbox entries, run by the outbox cleanup
/// background service.
/// </summary>
public class OutboxCleanupConfiguration
{
    /// <summary>
    /// Gets or sets the maximum number of published outbox entries removed per delete
    /// batch. Defaults to <c>100</c>.
    /// </summary>
    public int DeleteBatchSize { get; set; } = 100;

    /// <summary>
    /// Gets or sets the delay between delete batches. Defaults to one minute.
    /// </summary>
    public TimeSpan DeleteBatchDelay { get; set; } = TimeSpan.FromMinutes(1);

    /// <summary>
    /// Gets or sets how long a published outbox entry is retained before it becomes
    /// eligible for deletion. Defaults to one day. Note that deleting an entry erases
    /// the deduplication record: a message deposited again after its entry is deleted is
    /// published again, so a longer retention preserves the publish deduplication for
    /// longer.
    /// </summary>
    public TimeSpan RetentionPeriod { get; set; } = TimeSpan.FromDays(1);
}
