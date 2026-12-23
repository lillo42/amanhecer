using Amanhecer.Messaging.Outboxes;

namespace Amanhecer.Sqlite.Outbox;

/// <summary>Configures an outbox stored in SQLite.</summary>
public class AmanhecerSqliteOutboxConfiguration(string connectionString)
    : AmanhecerRdsOutboxConfiguration(connectionString);
