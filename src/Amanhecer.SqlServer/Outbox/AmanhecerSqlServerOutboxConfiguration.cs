using Amanhecer.Messaging.Outboxes;

namespace Amanhecer.SqlServer.Outbox;

/// <summary>Configures an outbox stored in SQL Server.</summary>
public class AmanhecerSqlServerOutboxConfiguration(string connectionString)
    : AmanhecerRdsOutboxConfiguration(connectionString);
