using System;
using System.Linq;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;

namespace Amanhecer.Abstractions.Messaging;

/// <summary>
/// Extensions to raise the publish confirmation events of an <see cref="IPublishConfirmingProducer"/>.
/// </summary>
public static class PublishConfirmationExtensions
{
    /// <summary>
    /// Invokes every handler of <see cref="IPublishConfirmingProducer.OnPublishedAsync"/>,
    /// guarding each invocation: a faulting handler is logged and skipped instead of breaking
    /// the transport's confirmation worker or the remaining handlers.
    /// </summary>
    /// <param name="event">The <see cref="IPublishConfirmingProducer.OnPublishedAsync"/> event to raise.</param>
    /// <param name="confirmation">The confirmation to pass to the handlers.</param>
    /// <param name="logger">The logger used to record handler faults; <c>null</c> discards them.</param>
    /// <returns>A <see cref="Task"/> that completes when every handler has been invoked.</returns>
    public static async Task InvokeAllAsync(this Func<PublishConfirmation, Task>? @event,
        PublishConfirmation confirmation, ILogger? logger = null)
    {
        if (@event == null)
        {
            return;
        }

        foreach (var handler in @event.GetInvocationList().Cast<Func<PublishConfirmation, Task>>())
        {
            try
            {
                await handler(confirmation);
            }
            catch (Exception exception)
            {
                logger?.LogError(exception,
                    "A publish confirmation handler faulted for message {MessageId}", confirmation.Message.Id);
            }
        }
    }

    /// <summary>
    /// Invokes every handler of <see cref="IPublishConfirmingProducer.OnPublishErrorAsync"/>,
    /// guarding each invocation: a faulting handler is logged and skipped instead of breaking
    /// the transport's confirmation worker or the remaining handlers.
    /// </summary>
    /// <param name="event">The <see cref="IPublishConfirmingProducer.OnPublishErrorAsync"/> event to raise.</param>
    /// <param name="confirmation">The confirmation to pass to the handlers.</param>
    /// <param name="exception">The failure reported by the transport, when there is one;
    /// a rejection or timeout without a transport exception is reported with a synthesized one.</param>
    /// <param name="logger">The logger used to record handler faults; <c>null</c> discards them.</param>
    /// <returns>A <see cref="Task"/> that completes when every handler has been invoked.</returns>
    public static async Task InvokeAllAsync(this Func<PublishConfirmation, Exception?, Task>? @event,
        PublishConfirmation confirmation, Exception? exception, ILogger? logger = null)
    {
        if (@event == null)
        {
            return;
        }

        foreach (var handler in @event.GetInvocationList().Cast<Func<PublishConfirmation, Exception?, Task>>())
        {
            try
            {
                await handler(confirmation, exception);
            }
            catch (Exception handlerException)
            {
                logger?.LogError(handlerException,
                    "A publish confirmation handler faulted for message {MessageId}", confirmation.Message.Id);
            }
        }
    }
}
