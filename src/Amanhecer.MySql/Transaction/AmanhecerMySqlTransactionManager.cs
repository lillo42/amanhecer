using System.Data;
using System.Data.Common;
using System.Threading.Tasks;
using Amanhecer.Messaging.Transactions;
using MySqlConnector;

namespace Amanhecer.MySql.Transaction;

/// <summary>Opens MySQL connections and begins their transactions.</summary>
public class AmanhecerMySqlTransactionManager(
    string connectionString, bool createTransaction, IsolationLevel isolationLevel, bool useTransactionScope)
    : AmanhecerRdsTransactionManager(connectionString, createTransaction, isolationLevel, useTransactionScope)
{
    /// <inheritdoc/>
    protected override async Task<DbConnection> CreateConnectionAsync(string connectionString)
    {
        var connection = new MySqlConnection(connectionString);
        await connection.OpenAsync();
        return connection;
    }
}
