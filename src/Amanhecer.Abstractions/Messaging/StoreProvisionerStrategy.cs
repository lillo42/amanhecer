namespace Amanhecer.Abstractions.Messaging;

/// <summary>
/// The strategy a provisionable store applies when the gateway provisioning prepares it
/// (see <c>IGateway.ProvisionerAsync</c>).
/// </summary>
public enum StoreProvisionerStrategy
{
    /// <summary>
    /// The store is assumed to exist: the provisioning performs no action. Use when the
    /// store is created outside the application (a migration, a DBA-run script).
    /// </summary>
    AssumeExists,

    /// <summary>
    /// The provisioning validates the store exists and fails when it does not, so a
    /// missing store is reported loudly at gateway start instead of at the first message.
    /// </summary>
    ValidateIfExists,

    /// <summary>
    /// The provisioning creates the store when it does not exist and leaves it untouched
    /// when it does. Safe to run on every startup.
    /// </summary>
    CreateIfNotExists
}
