using Amanhecer.Messaging.Outboxes;

namespace Amanhecer.Oracle.Outbox;

/// <summary>Configures an outbox stored in Oracle.</summary>
public class AmanhecerOracleOutboxConfiguration(string connectionString)
    : AmanhecerRdsOutboxConfiguration(connectionString);
