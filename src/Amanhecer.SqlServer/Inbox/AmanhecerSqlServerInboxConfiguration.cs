using Amanhecer.Messaging.Inboxes;

namespace Amanhecer.SqlServer.Inbox;

/// <summary>Configures an inbox stored in SQL Server.</summary>
public class AmanhecerSqlServerInboxConfiguration(string connectionString)
    : AmanhecerRdsInboxConfiguration(connectionString);
