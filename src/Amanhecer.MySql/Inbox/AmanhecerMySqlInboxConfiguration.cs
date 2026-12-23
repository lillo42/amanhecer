using Amanhecer.Messaging.Inboxes;

namespace Amanhecer.MySql.Inbox;

/// <summary>Configures an inbox stored in MySQL.</summary>
public class AmanhecerMySqlInboxConfiguration(string connectionString)
    : AmanhecerRdsInboxConfiguration(connectionString);
