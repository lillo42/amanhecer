using System;
using System.Threading.Tasks;

namespace Amanhecer.Abstractions.Messaging;

/// <summary>
/// An optional <see cref="IProducer"/> capability: the transport reports per-message publish
/// confirmations, raised as the <see cref="OnPublishedAsync"/> and <see cref="OnPublishErrorAsync"/>
/// events after <see cref="IProducer.ProduceAsync"/> has returned.
/// </summary>
/// <remarks>
/// Producers without this capability give no acknowledgement feedback: a completed
/// <see cref="IProducer.ProduceAsync"/> is the only signal a caller has. Consumers of that
/// signal — such as the outbox publisher, which marks entries published only once the
/// transport confirmed them — must fall back to treating completion as the confirmation.
/// </remarks>
public interface IPublishConfirmingProducer : IProducer
{
    /// <summary>
    /// Raised when the transport confirms a message was published, some time after
    /// <see cref="IProducer.ProduceAsync"/> returned. Exactly one of
    /// <see cref="OnPublishedAsync"/> or <see cref="OnPublishErrorAsync"/> is raised per
    /// message.
    /// </summary>
    event Func<PublishConfirmation, Task>? OnPublishedAsync;

    /// <summary>
    /// Raised when the transport rejects a message or its publish timed out, some time after
    /// <see cref="IProducer.ProduceAsync"/> returned. Exactly one of
    /// <see cref="OnPublishedAsync"/> or <see cref="OnPublishErrorAsync"/> is raised per
    /// message.
    /// </summary>
    event Func<PublishConfirmation, Exception?, Task>? OnPublishErrorAsync;
}
