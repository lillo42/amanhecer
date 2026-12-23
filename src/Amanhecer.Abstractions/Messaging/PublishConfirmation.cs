namespace Amanhecer.Abstractions.Messaging;

/// <summary>
/// The result of a transport publish confirmation: the transport reported the outcome of a
/// message's publication (broker acknowledgement or rejection, or a publish that timed out).
/// </summary>
/// <param name="Message">The message the confirmation refers to.</param>
public record PublishConfirmation(Message Message);
