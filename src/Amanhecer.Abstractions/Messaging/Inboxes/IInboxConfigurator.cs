namespace Amanhecer.Abstractions.Messaging.Inboxes;

/// <summary>
/// Implemented by the configurators that accept an inbox, so inbox helpers — such as the
/// <c>UseInMemoryInbox</c> and <c>UsePostgresInbox</c> sugar extensions — apply to every
/// transport's gateway and subscription configurators alike.
/// </summary>
public interface IInboxConfigurator
{
    /// <summary>
    /// Attaches the inbox consumed messages are deduplicated through.
    /// </summary>
    /// <param name="inbox">The inbox to attach.</param>
    void UseInbox(IInbox inbox);
}
