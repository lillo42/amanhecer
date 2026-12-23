namespace Amanhecer.Abstractions.Messaging.Outboxes;

/// <summary>
/// The result of recording a message in an <see cref="IOutbox"/>.
/// </summary>
public enum OutboxStoreResponse
{
    /// <summary>
    /// The message was already recorded in the outbox; no new entry was inserted.
    /// </summary>
    AlreadyInserted,

    /// <summary>
    /// The message was recorded in the outbox.
    /// </summary>
    Inserted
}