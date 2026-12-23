using Amanhecer.Messaging.Outboxes;

namespace Amanhecer.MySql.Outbox;

/// <summary>Configures an outbox stored in MySQL.</summary>
public class AmanhecerMySqlOutboxConfiguration(string connectionString)
    : AmanhecerRdsOutboxConfiguration(connectionString);
