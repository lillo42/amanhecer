namespace Amanhecer.Abstractions.Messaging.Inboxes;

/// <summary>
/// What happens when a message that was already processed arrives again at an
/// <see cref="IInbox"/>.
/// </summary>
public enum InboxDuplicateAction
{
    /// <summary>
    /// Logs a warning and skips the message, continuing the pipeline as if it had been
    /// processed. The message is discarded: it will never be retried, so a message that
    /// arrives out of order is silently dropped. The default.
    /// </summary>
    Skip,

    /// <summary>
    /// Throws an <see cref="InboxDuplicateException"/>, failing the handling. The message
    /// is left to the transport's redelivery or dead-letter policy, so a message that
    /// arrives before the state it depends on can be retried instead of lost.
    /// </summary>
    Throw
}
