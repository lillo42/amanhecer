using System;

namespace Amanhecer.Abstractions.Messaging.Outboxes;

/// <summary>
/// A point-in-time summary of unpublished outbox work.
/// </summary>
/// <param name="PendingCount">The number of entries eligible for current or future publication.</param>
/// <param name="TerminallyFailedCount">The number of entries that exhausted their attempts.</param>
/// <param name="OldestPendingAt">The deposit timestamp of the oldest pending entry, if one exists.</param>
public sealed record OutboxStatistics(
    long PendingCount,
    long TerminallyFailedCount,
    DateTimeOffset? OldestPendingAt);
