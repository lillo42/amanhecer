using System;

namespace Amanhecer.Abstractions.Messaging.Outboxes;

/// <summary>
/// Configuration of an <see cref="IOutbox"/>.
/// </summary>
public class OutboxConfiguration
{
    /// <summary>
    /// Gets or sets how long entries stay invisible to other publishers after being claimed.
    /// Defaults to one minute.
    /// </summary>
    public TimeSpan VisibilityTimeout { get; set; } = TimeSpan.FromMinutes(1);

    /// <summary>
    /// Gets or sets the delay after a poll that claimed messages. Defaults to 10 milliseconds.
    /// </summary>
    public TimeSpan PollingDelay { get; set; } = TimeSpan.FromMilliseconds(10);

    /// <summary>
    /// Gets or sets the delay after an empty poll. Defaults to one second.
    /// </summary>
    public TimeSpan IdlePollingDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Gets or sets the first delay after a failed poll. Subsequent failures use exponential
    /// backoff with jitter. Defaults to 100 milliseconds.
    /// </summary>
    public TimeSpan MinimumFailureBackoff { get; set; } = TimeSpan.FromMilliseconds(100);

    /// <summary>
    /// Gets or sets the maximum delay between failed polls. Defaults to 30 seconds.
    /// </summary>
    public TimeSpan MaximumFailureBackoff { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets or sets the maximum number of messages claimed per publish poll. Defaults to 100.
    /// </summary>
    public int PublishBatchSize { get; set; } = 100;

    /// <summary>
    /// Gets or sets the maximum time allowed for the initial transport post of one entry.
    /// Defaults to 30 seconds. Confirmation-aware producers can apply their own acknowledgement timeout.
    /// </summary>
    public TimeSpan PublishTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets or sets the maximum claim attempts before an entry is marked as terminally failed.
    /// Zero disables the limit and retries indefinitely. Defaults to zero.
    /// </summary>
    public int MaxAttempts { get; set; }

    /// <summary>
    /// Gets or sets how often active claims are renewed. Null uses one-third of
    /// <see cref="VisibilityTimeout"/>. Defaults to null.
    /// </summary>
    public TimeSpan? ClaimHeartbeatInterval { get; set; }

    /// <summary>
    /// Gets or sets the cleanup behaviour for published outbox entries. Null disables cleanup.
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
