using Amanhecer.Messaging.Outboxes;

namespace Amanhecer.Db2.Outbox;

/// <summary>Configures an outbox stored in Db2 LUW.</summary>
public class AmanhecerDb2OutboxConfiguration(string connectionString)
    : AmanhecerRdsOutboxConfiguration(connectionString);
