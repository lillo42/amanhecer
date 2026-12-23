using Amanhecer.Messaging.Inboxes;

namespace Amanhecer.Sqlite.Inbox;

/// <summary>Configures an inbox stored in SQLite.</summary>
public class AmanhecerSqliteInboxConfiguration(string connectionString)
    : AmanhecerRdsInboxConfiguration(connectionString);
