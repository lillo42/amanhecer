using System.Data;
using System.Data.Common;
using System.Threading.Tasks;
using Amanhecer.Messaging.Transactions;
using Microsoft.Data.SqlClient;

namespace Amanhecer.SqlServer.Transaction;

/// <summary>Opens SQL Server connections and begins their transactions.</summary>
public class AmanhecerSqlServerTransactionManager(
    string connectionString,
    bool createTransaction,
    IsolationLevel isolationLevel,
    bool useTransactionScope)
    : AmanhecerRdsTransactionManager(connectionString, createTransaction, isolationLevel, useTransactionScope)
{
    /// <inheritdoc/>
    protected override async Task<DbConnection> CreateConnectionAsync(string connectionString)
    {
        var connection = new SqlConnection(connectionString);
        await connection.OpenAsync();
        return connection;
    }
}
