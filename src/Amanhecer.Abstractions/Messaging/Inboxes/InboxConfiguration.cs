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
}
