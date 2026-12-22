using System.Threading;
using System.Threading.Tasks;

namespace Amanhecer.Abstractions.Messaging;

/// <summary>
/// A store whose backing resources (schema, table, indexes, ...) can be provisioned, so
/// the gateway provisioning (see <c>IGateway.ProvisionerAsync</c>) prepares the store
/// before the gateway is used — with the strategy the store's configuration declares
/// (assume it exists, validate it exists, or create it when missing).
/// </summary>
public interface IProvisionableStore
{
    /// <summary>
    /// Prepares the store's backing resources according to the strategy its configuration
    /// declares: does nothing when the store is assumed to exist, validates it exists, or
    /// creates it when missing.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>A <see cref="ValueTask"/> that completes when the store is provisioned.</returns>
    ValueTask ProvisionAsync(CancellationToken cancellationToken = default);
}
