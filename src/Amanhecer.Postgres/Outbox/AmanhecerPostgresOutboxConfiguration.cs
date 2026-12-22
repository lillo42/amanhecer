using Amanhecer.Messaging.Outboxes;

namespace Amanhecer.Postgres.Outbox;

/// <summary>
/// Configuration for an <see cref="Amanhecer.Postgres.Outbox.AmanhecerPostgresOutbox"/>
/// stored in PostgreSQL.
/// </summary>
/// <param name="connectionString">The connection string used to connect to PostgreSQL.</param>
public class AmanhecerPostgresOutboxConfiguration(string connectionString)
    : AmanhecerRdsOutboxConfiguration(connectionString);
