using System;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;
using System.Transactions;
using Amanhecer.Messaging.Transactions;
using IsolationLevel = System.Data.IsolationLevel;

namespace Amanhecer.Tests.Transactions;

public class AmanhecerTransactionScopeTests
{
    [Test]
    public async Task When_Committed_Should_Complete_The_Scope_And_Commit_The_Transaction()
    {
        using var scope = BeginAmbientScope(out var committable);
        var transaction = new AmanhecerTransactionScope(new FakeDbConnection(), scope);
        var status = TrackCompletion(committable);

        await transaction.CommitAsync();
        transaction.Dispose();

        await Assert.That(await status).IsEqualTo(TransactionStatus.Committed);
    }

    [Test]
    public async Task When_Disposed_Without_Committing_Should_Roll_The_Transaction_Back()
    {
        using var scope = BeginAmbientScope(out var committable);
        var transaction = new AmanhecerTransactionScope(new FakeDbConnection(), scope);
        var status = TrackCompletion(committable);

        transaction.Dispose();

        await Assert.That(await status).IsEqualTo(TransactionStatus.Aborted);
    }

    [Test]
    public async Task When_Rolled_Back_Should_Never_Complete_The_Scope()
    {
        using var scope = BeginAmbientScope(out var committable);
        var transaction = new AmanhecerTransactionScope(new FakeDbConnection(), scope);
        var status = TrackCompletion(committable);

        await transaction.RollbackAsync();
        transaction.Dispose();

        await Assert.That(await status).IsEqualTo(TransactionStatus.Aborted);
    }

    [Test]
    public async Task When_Disposed_Asynchronously_Should_Dispose_The_Connection()
    {
        var connection = new FakeDbConnection();
        using var scope = BeginAmbientScope(out _);
        var transaction = new AmanhecerTransactionScope(connection, scope);

        await transaction.DisposeAsync();

        await Assert.That(connection.DisposeCalls).IsEqualTo(1);
    }

    [Test]
    public async Task When_Disposed_Synchronously_Should_Dispose_The_Connection()
    {
        var connection = new FakeDbConnection();
        using var scope = BeginAmbientScope(out _);
        var transaction = new AmanhecerTransactionScope(connection, scope);

        transaction.Dispose();

        await Assert.That(connection.DisposeCalls).IsEqualTo(1);
    }

    // Begins a root transaction scope, making its transaction ambient, and exposes it so
    // the completion event can be observed.
    private static TransactionScope BeginAmbientScope(out Transaction ambient)
    {
        var scope = new TransactionScope(
            TransactionScopeOption.Required,
            new TransactionOptions { IsolationLevel = System.Transactions.IsolationLevel.ReadCommitted },
            TransactionScopeAsyncFlowOption.Enabled);
        ambient = Transaction.Current!;
        return scope;
    }

    private static Task<TransactionStatus> TrackCompletion(Transaction transaction)
    {
        var completion = new TaskCompletionSource<TransactionStatus>(TaskCreationOptions.RunContinuationsAsynchronously);
        transaction.TransactionCompleted += (_, eventArgs) =>
            completion.TrySetResult(eventArgs.Transaction!.TransactionInformation.Status);
        return completion.Task.WaitAsync(TimeSpan.FromSeconds(5));
    }

    /// <summary>
    /// A fake connection that records disposals, instead of connecting to a database.
    /// </summary>
    private sealed class FakeDbConnection : DbConnection
    {
        public int DisposeCalls { get; private set; }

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

        public override void Close() => DisposeCalls++;

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                DisposeCalls++;
            }
        }

        public override void Open() { }

        protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel)
        {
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
