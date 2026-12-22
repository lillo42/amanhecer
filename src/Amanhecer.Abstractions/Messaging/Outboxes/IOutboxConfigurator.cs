namespace Amanhecer.Abstractions.Messaging.Outboxes;

/// <summary>
/// Implemented by the configurators that accept an outbox, so outbox helpers — such as the
/// <c>UseInMemoryOutbox</c> and <c>UsePostgresOutbox</c> sugar extensions — apply to every
/// transport's gateway and publication configurators alike.
/// </summary>
public interface IOutboxConfigurator
{
    /// <summary>
    /// Attaches the outbox published messages are recorded in.
    /// </summary>
    /// <param name="outbox">The outbox to attach.</param>
    void UseOutbox(IOutbox outbox);
}
