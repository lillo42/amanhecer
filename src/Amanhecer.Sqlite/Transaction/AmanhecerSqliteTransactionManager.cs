using System.Data;
using System.Data.Common;
using System.Threading.Tasks;
using Amanhecer.Messaging.Transactions;
using Microsoft.Data.Sqlite;

namespace Amanhecer.Sqlite.Transaction;

/// <summary>Opens SQLite connections and begins their transactions.</summary>
public class AmanhecerSqliteTransactionManager(
    string connectionString,
    bool createTransaction,
    IsolationLevel isolationLevel,
    bool useTransactionScope)
    : AmanhecerRdsTransactionManager(connectionString, createTransaction, isolationLevel, useTransactionScope)
{
    /// <inheritdoc/>
    protected override async Task<DbConnection> CreateConnectionAsync(string connectionString)
    {
        var connection = new SqliteConnection(connectionString);
        await connection.OpenAsync();
        return connection;
    }
}
