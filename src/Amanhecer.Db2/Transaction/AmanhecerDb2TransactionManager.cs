using System.Data;
using System.Data.Common;
using System.Threading.Tasks;
using Amanhecer.Messaging.Transactions;
using IBM.Data.Db2;

namespace Amanhecer.Db2.Transaction;

/// <summary>Opens Db2 connections and begins their transactions.</summary>
public class AmanhecerDb2TransactionManager(
    string connectionString, bool createTransaction, IsolationLevel isolationLevel, bool useTransactionScope)
    : AmanhecerRdsTransactionManager(connectionString, createTransaction, isolationLevel, useTransactionScope)
{
    /// <inheritdoc/>
    protected override async Task<DbConnection> CreateConnectionAsync(string connectionString)
    {
        var connection = new DB2Connection(connectionString);
        await connection.OpenAsync();
        return connection;
    }
}
