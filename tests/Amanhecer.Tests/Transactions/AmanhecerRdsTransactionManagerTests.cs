using System;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using Amanhecer.Messaging.Transactions;

namespace Amanhecer.Tests.Transactions;

public class AmanhecerRdsTransactionManagerTests
{
    [Test]
    [Arguments(IsolationLevel.ReadCommitted)]
    [Arguments(IsolationLevel.ReadUncommitted)]
    [Arguments(IsolationLevel.RepeatableRead)]
    [Arguments(IsolationLevel.Serializable)]
    public async Task When_A_Transaction_Is_Begun_Should_Begin_It_At_The_Configured_Isolation_Level(
        IsolationLevel isolationLevel)
    {
        var connection = new FakeDbConnection();
        var manager = new FakeTransactionManager("server=test", createTransaction: true, isolationLevel, connection);

        await manager.BeginAsync();

        await Assert.That(connection.BegunIsolationLevels).Count().IsEqualTo(1);
        await Assert.That(connection.BegunIsolationLevels[0]).IsEqualTo(isolationLevel);
    }

    [Test]
    public async Task When_The_Transaction_Is_Begun_Should_Expose_The_Connection_And_The_Underlying_Transaction()
    {
        var connection = new FakeDbConnection();
        var manager = new FakeTransactionManager("server=test", createTransaction: true, IsolationLevel.Serializable, connection);

        var transaction = await manager.BeginAsync();

        await Assert.That(transaction).IsTypeOf<AmanhecerRdsTransaction>();
        await Assert.That(((AmanhecerRdsTransaction)transaction).Connection).IsSameReferenceAs(connection);
        await Assert.That(((AmanhecerRdsTransaction)transaction).Transaction).IsNotNull();
    }

    [Test]
    public async Task When_Using_A_Transaction_Scope_Should_Enlist_The_Connection_And_Return_A_Scope_Transaction()
    {
        var connection = new FakeDbConnection();
        var manager = new FakeTransactionManager("server=test", createTransaction: false, IsolationLevel.Serializable, connection, useTransactionScope: true);

        var transaction = await manager.BeginAsync();

        await Assert.That(transaction).IsTypeOf<AmanhecerTransactionScope>();
        await Assert.That(connection.EnlistedTransactions).Count().IsEqualTo(1);
        await Assert.That(((AmanhecerTransactionScope)transaction).Connection).IsSameReferenceAs(connection);
        await Assert.That(((AmanhecerTransactionScope)transaction).Transaction).IsNull();
    }

    [Test]
    public async Task When_Using_A_Transaction_Scope_Should_Enlist_The_Connection_In_The_Captured_Ambient_Transaction()
    {
        var connection = new FakeDbConnection();
        var manager = new FakeTransactionManager("server=test", createTransaction: false, IsolationLevel.Serializable, connection, useTransactionScope: true);

        var transaction = (AmanhecerTransactionScope)await manager.BeginAsync();

        await Assert.That(transaction.Ambient).IsNotNull();
        await Assert.That(connection.EnlistedTransactions[0]).IsEqualTo(transaction.Ambient);
        await transaction.DisposeAsync();
    }

    [Test]
    public async Task When_CreateTransaction_Is_False_Should_Not_Begin_A_Database_Transaction()
    {
        var connection = new FakeDbConnection();
        var manager = new FakeTransactionManager("server=test", createTransaction: false, IsolationLevel.Serializable, connection);

        var transaction = await manager.BeginAsync();

        await Assert.That(connection.BegunIsolationLevels).IsEmpty();
        await Assert.That(((AmanhecerRdsTransaction)transaction).Transaction).IsNull();
    }

    [Test]
    public async Task When_CreateTransaction_Is_False_Should_Still_Open_The_Connection()
    {
        var connection = new FakeDbConnection();
        var manager = new FakeTransactionManager("server=test", createTransaction: false, IsolationLevel.ReadCommitted, connection);

        var transaction = await manager.BeginAsync();

        await Assert.That(((AmanhecerRdsTransaction)transaction).Connection).IsSameReferenceAs(connection);
    }

    /// <summary>
    /// A test transaction manager that returns a prepared fake connection, so the base
    /// class behaviour is exercised without a database.
    /// </summary>
    private sealed class FakeTransactionManager(
        string connectionString,
        bool createTransaction,
        IsolationLevel isolationLevel,
        FakeDbConnection connection,
        bool useTransactionScope = false)
        : AmanhecerRdsTransactionManager(connectionString, createTransaction, isolationLevel, useTransactionScope)
    {
        protected override Task<DbConnection> CreateConnectionAsync(string connectionString)
        {
            return Task.FromResult<DbConnection>(connection);
        }
    }

    /// <summary>
    /// A fake connection that records the isolation level of every begun transaction and
    /// every enlistment, instead of connecting to a database.
    /// </summary>
    private sealed class FakeDbConnection : DbConnection
    {
        public System.Collections.Generic.List<IsolationLevel> BegunIsolationLevels { get; } = [];

        public System.Collections.Generic.List<System.Transactions.Transaction?> EnlistedTransactions { get; } = [];

        [AllowNull]
        public override string ConnectionString
        {
            get => field ?? string.Empty;
            set => field = value;
        }

        public override string Database => "fake";

        public override string DataSource => "fake";

        public override string ServerVersion => "0.0";

        public override ConnectionState State => ConnectionState.Open;

        public override void ChangeDatabase(string databaseName) { }

        public override void Close() { }

        public override void Open() { }

        public override void EnlistTransaction(System.Transactions.Transaction? transaction)
        {
            EnlistedTransactions.Add(transaction);
        }

        protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel)
        {
            BegunIsolationLevels.Add(isolationLevel);
            return new FakeDbTransaction(this);
        }

        protected override DbCommand CreateDbCommand()
        {
            throw new NotSupportedException();
        }
    }

    private sealed class FakeDbTransaction(DbConnection connection) : DbTransaction
    {
        protected override DbConnection? DbConnection => connection;

        public override IsolationLevel IsolationLevel => IsolationLevel.ReadCommitted;

        public override void Commit() { }

        public override void Rollback() { }
    }
}
