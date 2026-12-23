using System.Data;
using System.Data.Common;
using System.Threading.Tasks;
using Amanhecer.Messaging.Transactions;
using Oracle.ManagedDataAccess.Client;

namespace Amanhecer.Oracle.Transaction;

/// <summary>Opens Oracle connections and begins their transactions.</summary>
public class AmanhecerOracleTransactionManager(
    string connectionString, bool createTransaction, IsolationLevel isolationLevel, bool useTransactionScope)
    : AmanhecerRdsTransactionManager(connectionString, createTransaction, isolationLevel, useTransactionScope)
{
    /// <inheritdoc/>
    protected override async Task<DbConnection> CreateConnectionAsync(string connectionString)
    {
        var connection = new OracleConnection(connectionString);
        await connection.OpenAsync();
        return connection;
    }
}
