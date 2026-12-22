using System;

namespace Amanhecer.Abstractions.Messaging.Inboxes;

/// <summary>
/// Configuration of an <see cref="IInbox"/>.
/// </summary>
public class InboxConfiguration
{
    /// <summary>
    /// Gets or sets the deduplication mode applied to consumed messages. Defaults to
    /// <see cref="InboxMode.Simple"/>.
    /// </summary>
    public InboxMode Mode { get; set; } = InboxMode.Simple;

    /// <summary>
    /// Gets or sets what happens when a message that was already processed arrives again.
    /// Defaults to <see cref="InboxDuplicateAction.Skip"/>.
    /// </summary>
    public InboxDuplicateAction OnDuplicate { get; set; } = InboxDuplicateAction.Skip;

    /// <summary>
    /// Gets or sets the cleanup configuration for processed inbox entries. When
    /// <c>null</c>, cleanup is disabled and processed entries are retained indefinitely.
    /// </summary>
    public InboxCleanupConfiguration? Cleanup { get; set; }
}

/// <summary>
/// Configuration of the deletion of processed inbox entries, run by the inbox cleanup
/// background service.
/// </summary>
public class InboxCleanupConfiguration
{
    /// <summary>
    /// Gets or sets the maximum number of processed inbox entries removed per delete
    /// batch. Defaults to <c>100</c>.
    /// </summary>
    public int DeleteBatchSize { get; set; } = 100;

    /// <summary>
    /// Gets or sets the delay between delete batches. Defaults to one minute.
    /// </summary>
    public TimeSpan DeleteBatchDelay { get; set; } = TimeSpan.FromMinutes(1);

    /// <summary>
    /// Gets or sets how long a processed inbox entry is retained before it becomes
    /// eligible for deletion. Defaults to one day. Note that deleting an entry erases
    /// the deduplication record: a message redelivered after its entry is deleted is
    /// processed again, so a longer retention preserves the at-most-once guarantee for
    /// longer.
    /// </summary>
    public TimeSpan RetentionPeriod { get; set; } = TimeSpan.FromDays(1);
}