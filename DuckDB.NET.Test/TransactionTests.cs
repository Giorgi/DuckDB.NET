using DuckDB.NET.Data.Extensions;
using DuckDB.NET.Test.Helpers;

namespace DuckDB.NET.Test;

public class TransactionTests(DuckDBDatabaseFixture db) : DuckDBTestBase(db)
{
    [Fact]
    public void SimpleTransactionTest()
    {
        Command.CommandText = "CREATE TABLE transactionUsers (id INTEGER, name TEXT);";
        Command.ExecuteNonQuery();

        object rowsInTable;
        using (var transaction = Connection.BeginTransaction(IsolationLevel.Snapshot))
        {
            transaction.IsolationLevel.Should().Be(IsolationLevel.Snapshot);
            transaction.Connection.Should().Be(Connection);

            Command.CommandText = "INSERT INTO transactionUsers VALUES (1, 'user1'), (2, 'user2')";
            Command.ExecuteNonQuery();

            Command.CommandText = "SELECT count(*) FROM transactionUsers";
            rowsInTable = Command.ExecuteScalar();
            rowsInTable.Should().Be(2);
            transaction.Commit();
        }

        Command.CommandText = "SELECT count(*) FROM transactionUsers";
        rowsInTable = Command.ExecuteScalar();
        rowsInTable.Should().Be(2);

        using (Connection.BeginTransaction())
        {
            Command.CommandText = "INSERT INTO transactionUsers VALUES (3, 'user3'), (4, 'user4')";
            Command.ExecuteNonQuery();

            Command.CommandText = "SELECT count(*) FROM transactionUsers";
            rowsInTable = Command.ExecuteScalar();
            rowsInTable.Should().Be(4);
        }

        Command.CommandText = "SELECT count(*) FROM transactionUsers";
        rowsInTable = Command.ExecuteScalar();
        rowsInTable.Should().Be(2);
    }

    [Fact]
    public void ParallelTransactionsTest()
    {
        using (Connection.BeginTransaction())
        {
            Connection
                .Invoking(con => con.BeginTransaction())
                .Should().Throw<InvalidOperationException>();
        }
    }

    [Fact]
    public void CommitTransactionTwiceTest()
    {
        using (var transaction = Connection.BeginTransaction())
        {
            transaction.Commit();
            transaction.Invoking(tr => tr.Commit())
                .Should().Throw<InvalidOperationException>();
        }
    }

    [Fact]
    public void RollbackAndCommitTransactionTest()
    {
        using (var transaction = Connection.BeginTransaction())
        {
            transaction.Rollback();
            transaction.Invoking(tr => tr.Commit())
                .Should().Throw<InvalidOperationException>();
        }
    }

    [Fact]
    public void RollbackTransactionTwiceTest()
    {
        using (var transaction = Connection.BeginTransaction())
        {
            transaction.Rollback();
            transaction.Invoking(tr => tr.Rollback())
                .Should().Throw<InvalidOperationException>();
        }
    }

    [Fact]
    public async Task SavepointsAreNotSupportedTest()
    {
        using var transaction = Connection.BeginTransaction();

        transaction.SupportsSavepoints.Should().BeFalse();
        transaction.Invoking(tr => tr.Save("savepoint"))
            .Should().Throw<NotSupportedException>();
        transaction.Invoking(tr => tr.Rollback("savepoint"))
            .Should().Throw<NotSupportedException>();
        transaction.Invoking(tr => tr.Release("savepoint"))
            .Should().Throw<NotSupportedException>();
        await transaction.Invoking(async tr => await tr.SaveAsync("savepoint"))
            .Should().ThrowAsync<NotSupportedException>();
        await transaction.Invoking(async tr => await tr.RollbackAsync("savepoint"))
            .Should().ThrowAsync<NotSupportedException>();
        await transaction.Invoking(async tr => await tr.ReleaseAsync("savepoint"))
            .Should().ThrowAsync<NotSupportedException>();
    }

    [Fact]
    public void CommitAndRollbackTransactionTest()
    {
        using (var transaction = Connection.BeginTransaction())
        {
            transaction.Commit();
            transaction.Invoking(tr => tr.Rollback())
                .Should().Throw<InvalidOperationException>();
        }
    }

    [Fact]
    public void TransactionInvalidStateTest()
    {
        Connection.Close();
        Connection.Invoking(connection => connection.BeginTransaction()).Should().Throw<InvalidOperationException>();
        Connection.Open();

        Connection.Invoking(connection => connection.BeginTransaction(IsolationLevel.Serializable)).Should()
            .Throw<ArgumentException>();
    }

    [Fact]
    public void ClosingTheConnectionRollsBackTheTransaction()
    {
        using var file = DisposableFile.GenerateInTemp("db");
        using var other = new DuckDBConnection(file.ConnectionString);
        other.Open();
        other.ExecuteNonQuery("CREATE TABLE closedTransaction (id INTEGER)");

        using var connection = new DuckDBConnection(file.ConnectionString);
        connection.Open();
        var transaction = connection.BeginTransaction();
        connection.ExecuteNonQuery("INSERT INTO closedTransaction VALUES (1)");

        connection.Close();

        transaction.Invoking(tr => tr.Commit()).Should().Throw<InvalidOperationException>();
        other.QuerySingle<long>("SELECT count(*) FROM closedTransaction").Should().Be(0);
    }

    [Fact]
    public void TransactionCanBeStartedAfterReopeningTheConnection()
    {
        using var connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();
        connection.BeginTransaction();

        connection.Close();
        connection.Open();

        using var command = connection.CreateCommand();
        command.Transaction.Should().BeNull();

        connection.Invoking(con => con.BeginTransaction().Commit()).Should().NotThrow();
    }

    [Fact]
    public void TransactionOfAClosedConnectionDoesNotAffectTheReopenedOne()
    {
        using var connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();
        var closedTransaction = connection.BeginTransaction();

        connection.Close();
        connection.Open();

        connection.ExecuteNonQuery("BEGIN TRANSACTION");
        connection.ExecuteNonQuery("CREATE TABLE reopened (id INTEGER)");
        closedTransaction.Dispose();
        connection.ExecuteNonQuery("COMMIT");

        connection.QuerySingle<long>("SELECT count(*) FROM reopened").Should().Be(0);
    }

    [Fact(Skip = "Failing in nightly")]
    public void AbortedTransactionTest()
    {
        // This block of code is to make the transaction commit fail using a catalog limitation in duckdb
        // (https://github.com/duckdb/duckdb/issues/20570)
        Command.CommandText = "CREATE TABLE IF NOT EXISTS test_table (id INTEGER, col INTEGER);";
        Command.ExecuteNonQuery();
        Command.CommandText = "INSERT INTO test_table VALUES (1, 1);";
        Command.ExecuteNonQuery();

        using var tx2 = Connection.BeginTransaction();
        Command.Transaction = tx2;
        Command.CommandText = "UPDATE test_table SET id = 2;";
        Command.ExecuteNonQuery();

        Command.CommandText = "ALTER TABLE test_table DROP COLUMN id;";
        Command.ExecuteNonQuery();

        using (new FluentAssertions.Execution.AssertionScope())
        {
            // Check that when the transaction commit fails and the transaction
            // enters an aborted state, the transaction and connection objects
            // remain in the expected state.
            tx2.Invoking(tx2 => tx2.Commit()).Should().Throw<DuckDBException>().Where(ex => ex.ErrorType == Native.DuckDBErrorType.Transaction);
            tx2.Invoking(tx2 => tx2.Commit()).Should().Throw<InvalidOperationException>();
            tx2.Invoking(tx2 => tx2.Rollback()).Should().Throw<InvalidOperationException>();
            tx2.Invoking(tx2 => tx2.Dispose()).Should().NotThrow();

            Connection.Invoking(conn => conn.BeginTransaction().Dispose()).Should().NotThrow();
        }
    }
}
