namespace Amanhecer.Abstractions.Messaging.Inboxes;

/// <summary>
/// The deduplication mode applied by an <see cref="IInbox"/> to consumed messages.
/// </summary>
public enum InboxMode
{
    /// <summary>
    /// Deduplicates on the message id only, skipping messages that were recorded before.
    /// </summary>
    Simple,

    /// <summary>
    /// Deduplicates on the message id exactly like <see cref="Simple"/>, and additionally
    /// persists the serialized message payload for auditing and debugging. The payload
    /// plays no part in deduplication: a message is a duplicate whenever its id was
    /// recorded before, regardless of its content.
    /// </summary>
    Full
}
