using System;

namespace Amanhecer.Abstractions.Messaging.Outboxes;

/// <summary>
/// An outbox entry claimed for publication.
/// </summary>
/// <param name="Id">The stable identifier of the stored entry.</param>
/// <param name="PublicationName">The publication the entry was deposited for.</param>
/// <param name="Attempts">The number of times the entry has been claimed.</param>
/// <param name="Message">The message to publish.</param>
public sealed record OutboxEntry(
    Guid Id,
    string PublicationName,
    int Attempts,
    Message Message);
