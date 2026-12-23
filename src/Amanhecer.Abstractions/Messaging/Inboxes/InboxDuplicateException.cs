using System;

namespace Amanhecer.Abstractions.Messaging.Inboxes;

/// <summary>
/// Thrown when a message that was already processed arrives again at an
/// <see cref="IInbox"/> configured with <see cref="InboxDuplicateAction.Throw"/>, failing
/// the handling so the message is left to the transport's redelivery or dead-letter policy.
/// </summary>
public class InboxDuplicateException : Exception
{
    /// <summary>
    /// Gets the identifier of the duplicate message.
    /// </summary>
    public string MessageId { get; }

    /// <summary>
    /// Gets the name of the subscription that already processed the message.
    /// </summary>
    public string SubscriptionName { get; }

    /// <summary>
    /// Initializes a new instance of the <see cref="InboxDuplicateException"/> class.
    /// </summary>
    /// <param name="messageId">The identifier of the duplicate message.</param>
    /// <param name="subscriptionName">The name of the subscription that already processed the message.</param>
    public InboxDuplicateException(string messageId, string subscriptionName)
        : base($"The message '{messageId}' has already been processed by the subscription '{subscriptionName}'.")
    {
        MessageId = messageId;
        SubscriptionName = subscriptionName;
    }
}
