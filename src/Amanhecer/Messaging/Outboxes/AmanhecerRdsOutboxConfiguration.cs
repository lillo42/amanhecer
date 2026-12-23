using System.Data;
using Amanhecer.Abstractions.Messaging;
using Amanhecer.Abstractions.Messaging.Outboxes;

namespace Amanhecer.Messaging.Outboxes;

/// <summary>
/// Configuration for an <see cref="AmanhecerRdsOutbox"/> stored in a relational database.
/// Inherits the publish polling behaviour and the cleanup of published outbox entries
/// from <see cref="OutboxConfiguration"/>, and adds the database connection and store
/// knobs.
/// </summary>
/// <param name="connectionString">The connection string used to connect to the database.</param>
public abstract class AmanhecerRdsOutboxConfiguration(string connectionString) : OutboxConfiguration
{
    /// <summary>
    /// Gets the connection string used to connect to the database.
    /// </summary>
    public string ConnectionString => connectionString;

    /// <summary>
    /// Gets or sets a value indicating whether the outbox creates its own transaction when
    /// none is ambient. Defaults to <c>true</c>.
    /// </summary>
    public bool CreateTransaction { get; set; } = true;

    /// <summary>
    /// Gets or sets the command timeout in seconds applied to the outbox commands.
    /// </summary>
    public int CommandTimeout { get; set; }

    /// <summary>
    /// Gets or sets the schema the outbox table lives in, if any.
    /// </summary>
    public string? Schema { get; set; }

    /// <summary>
    /// Gets or sets the name of the table the outbox entries are stored in.
    /// </summary>
    public string? Table { get; set; }

    /// <summary>
    /// Gets or sets the provisioner strategy the store applies when the gateway
    /// provisioning prepares it: assume it exists (no action), validate it exists (fail
    /// when missing) or create it when missing. Defaults to
    /// <see cref="StoreProvisionerStrategy.AssumeExists"/>, so no data definition runs
    /// unless it is asked for — create the store with the provider's provisioner or opt
    /// into <see cref="StoreProvisionerStrategy.CreateIfNotExists"/>.
    /// </summary>
    public StoreProvisionerStrategy ProvisionerStrategy { get; set; } = StoreProvisionerStrategy.AssumeExists;

    /// <summary>
    /// Gets or sets the isolation level the transaction manager begins database
    /// transactions at. Defaults to <see cref="IsolationLevel.ReadCommitted"/>.
    /// </summary>
    public IsolationLevel IsolationLevel { get; set; } = IsolationLevel.ReadCommitted;

    /// <summary>
    /// Gets or sets a value indicating whether the transaction manager enlists the
    /// connection in a <c>System.Transactions.TransactionScope</c> instead of beginning a
    /// command-bound database transaction, so handler code that expects
    /// <c>Transaction.Current</c> joins the same commit. Defaults to <c>false</c>. Note
    /// that enlisting a second connection in the same scope promotes it to a distributed
    /// transaction, which the database provider may reject.
    /// </summary>
    public bool UseTransactionScope { get; set; }
}
