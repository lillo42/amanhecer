using Amanhecer.Messaging.Inboxes;

namespace Amanhecer.Db2.Inbox;

/// <summary>Configures an inbox stored in Db2 LUW.</summary>
public class AmanhecerDb2InboxConfiguration(string connectionString)
    : AmanhecerRdsInboxConfiguration(connectionString);
