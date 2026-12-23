using Amanhecer.Messaging.Inboxes;

namespace Amanhecer.Postgres.Inbox;

/// <summary>
/// Configuration for an <see cref="AmanhecerPostgresInbox"/> stored in PostgreSQL.
/// </summary>
/// <param name="connectionString">The connection string used to connect to PostgreSQL.</param>
public class AmanhecerPostgresInboxConfiguration(string connectionString)
    : AmanhecerRdsInboxConfiguration(connectionString);
