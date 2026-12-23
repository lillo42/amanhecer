using Amanhecer.Messaging.Inboxes;

namespace Amanhecer.Oracle.Inbox;

/// <summary>Configures an inbox stored in Oracle.</summary>
public class AmanhecerOracleInboxConfiguration(string connectionString)
    : AmanhecerRdsInboxConfiguration(connectionString);
