using System.Data.Common;
using System.Threading;

namespace DuckDB.NET.Test;

public class DuckDBBatchTests(DuckDBDatabaseFixture db) : DuckDBTestBase(db)
{
    [Fact]
    public void ExecuteReaderUsesEachBatchCommandsParameters()
    {
        using var batch = Connection.CreateBatch();
        var first = batch.CreateBatchCommand();
        first.CommandText = "SELECT ? AS value";
        first.Parameters.Add(new DuckDBParameter((int?)11));
        batch.BatchCommands.Add(first);

        var second = batch.CreateBatchCommand();
        second.CommandText = "SELECT ? AS value";
        second.Parameters.Add(new DuckDBParameter((int?)22));
        batch.BatchCommands.Add(second);

        using var reader = batch.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.GetInt32(0).Should().Be(11);
        reader.NextResult().Should().BeTrue();
        reader.Read().Should().BeTrue();
        reader.GetInt32(0).Should().Be(22);
        reader.NextResult().Should().BeFalse();
    }

    [Fact]
    public void ExecuteReaderUsesNamedParameters()
    {
        using var batch = Connection.CreateBatch();
        var first = new DuckDBBatchCommand("SELECT $first_value AS value");
        first.Parameters.Add(new DuckDBParameter("first_value", 8));
        batch.BatchCommands.Add(first);

        var second = new DuckDBBatchCommand("SELECT $second_left, $second_right");
        second.Parameters.Add(new DuckDBParameter("second_left", 9));
        second.Parameters.Add(new DuckDBParameter("second_right", 10));
        batch.BatchCommands.Add(second);

        using var reader = batch.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.FieldCount.Should().Be(1);
        reader.GetInt32(0).Should().Be(8);
        reader.Read().Should().BeFalse();
        reader.NextResult().Should().BeTrue();
        reader.Read().Should().BeTrue();
        reader.FieldCount.Should().Be(2);
        reader.GetInt32(0).Should().Be(9);
        reader.GetInt32(1).Should().Be(10);
        reader.Read().Should().BeFalse();
        reader.NextResult().Should().BeFalse();
    }

    [Fact]
    public void BatchCommandMayContainMultipleStatementsWithNamedParameters()
    {
        using var batch = Connection.CreateBatch();
        var batchCommand = new DuckDBBatchCommand("SELECT $first_value; SELECT $second_value");
        batchCommand.Parameters.Add(new DuckDBParameter("first_value", 12));
        batchCommand.Parameters.Add(new DuckDBParameter("second_value", 34));
        batch.BatchCommands.Add(batchCommand);

        using var reader = batch.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.GetInt32(0).Should().Be(12);
        reader.NextResult().Should().BeTrue();
        reader.Read().Should().BeTrue();
        reader.GetInt32(0).Should().Be(34);
        reader.NextResult().Should().BeFalse();
    }

    [Fact]
    public void ExecuteNonQueryReturnsRowsAffectedAcrossBatchCommands()
    {
        using (var setup = Connection.CreateCommand())
        {
            setup.CommandText = "CREATE OR REPLACE TABLE batch_rows (value INTEGER)";
            setup.ExecuteNonQuery();
        }

        using var batch = Connection.CreateBatch();
        var first = batch.CreateBatchCommand();
        first.CommandText = "INSERT INTO batch_rows VALUES (?)";
        first.Parameters.Add(new DuckDBParameter((int?)1));
        batch.BatchCommands.Add(first);

        var second = batch.CreateBatchCommand();
        second.CommandText = "INSERT INTO batch_rows VALUES (?)";
        second.Parameters.Add(new DuckDBParameter((int?)2));
        batch.BatchCommands.Add(second);

        batch.ExecuteNonQuery().Should().Be(2);
        first.Rows.Should().Be(1UL);
        first.RecordsAffected.Should().Be(1);
        second.Rows.Should().Be(1UL);
        second.RecordsAffected.Should().Be(1);
    }

    [Fact]
    public void ReaderReportsRowsAndRecordsAffectedForEachBatchCommand()
    {
        using (var setup = Connection.CreateCommand())
        {
            setup.CommandText = "CREATE OR REPLACE TABLE batch_reader_counts (value INTEGER)";
            setup.ExecuteNonQuery();
        }

        using var batch = Connection.CreateBatch();
        batch.BatchCommands.Add(new DuckDBBatchCommand("INSERT INTO batch_reader_counts VALUES (1), (2)"));
        batch.BatchCommands.Add(new DuckDBBatchCommand("UPDATE batch_reader_counts SET value = 3 WHERE value = 2"));
        batch.BatchCommands.Add(new DuckDBBatchCommand("UPDATE batch_reader_counts SET value = 4 WHERE value = 99"));
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELECT value FROM batch_reader_counts"));
        batch.BatchCommands.Add(new DuckDBBatchCommand("DELETE FROM batch_reader_counts"));

        using var reader = batch.ExecuteReader();
        while (reader.Read()) { }
        while (reader.NextResult())
        {
            while (reader.Read()) { }
        }

        batch.BatchCommands[0].Rows.Should().Be(2UL);
        batch.BatchCommands[0].RecordsAffected.Should().Be(2);
        batch.BatchCommands[1].Rows.Should().Be(1UL);
        batch.BatchCommands[1].RecordsAffected.Should().Be(1);
        batch.BatchCommands[2].Rows.Should().Be(0UL);
        batch.BatchCommands[2].RecordsAffected.Should().Be(0);
        batch.BatchCommands[3].Rows.Should().Be(2UL);
        batch.BatchCommands[3].RecordsAffected.Should().Be(-1);
        batch.BatchCommands[4].Rows.Should().Be(2UL);
        batch.BatchCommands[4].RecordsAffected.Should().Be(2);
    }

    [Fact]
    public void ReaderSeparatesChangedRowsFromRowsReturnedBySelectInOneBatchCommand()
    {
        using (var setup = Connection.CreateCommand())
        {
            setup.CommandText = "CREATE OR REPLACE TABLE batch_mixed_counts (value INTEGER)";
            setup.ExecuteNonQuery();
        }

        using var batch = Connection.CreateBatch();
        batch.BatchCommands.Add(new DuckDBBatchCommand("INSERT INTO batch_mixed_counts VALUES (1); SELECT * FROM batch_mixed_counts"));

        using (var reader = batch.ExecuteReader())
        {
            while (reader.Read()) { }
            while (reader.NextResult())
            {
                while (reader.Read()) { }
            }
        }

        batch.BatchCommands[0].Rows.Should().Be(2UL);
        batch.BatchCommands[0].RecordsAffected.Should().Be(1);
    }

    [Fact]
    public void BatchCommandCanCreateParameter()
    {
        var batchCommand = new DuckDBBatchCommand();

        batchCommand.CanCreateParameter.Should().BeTrue();
        batchCommand.CreateParameter().Should().BeOfType<DuckDBParameter>();
    }

    [Fact]
    public void PrepareAllowsBatchExecution()
    {
        using var batch = Connection.CreateBatch();
        var batchCommand = batch.CreateBatchCommand();
        batchCommand.CommandText = "SELECT ? AS value";
        batchCommand.Parameters.Add(new DuckDBParameter((int?)33));
        batch.BatchCommands.Add(batchCommand);

        batch.Prepare();

        using var reader = batch.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.GetInt32(0).Should().Be(33);
    }

    [Fact]
    public async Task ExecuteReaderAsyncReturnsDuckDBReader()
    {
        await using var batch = Connection.CreateBatch();
        var batchCommand = batch.CreateBatchCommand();
        batchCommand.CommandText = "SELECT ? AS value";
        batchCommand.Parameters.Add(new DuckDBParameter((int?)44));
        batch.BatchCommands.Add(batchCommand);

        await using var reader = await batch.ExecuteReaderAsync();
        (await reader.ReadAsync()).Should().BeTrue();
        reader.GetInt32(0).Should().Be(44);
    }

    [Fact]
    public void BatchWithSingleCommandReturnsItsResult()
    {
        using var batch = Connection.CreateBatch();
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELECT 8"));

        using var reader = batch.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.FieldCount.Should().Be(1);
        reader.GetInt32(0).Should().Be(8);
        reader.Read().Should().BeFalse();
        reader.NextResult().Should().BeFalse();
    }

    [Fact]
    public void EmptyBatchReturnsNoResults()
    {
        using var batch = Connection.CreateBatch();
        using var reader = batch.ExecuteReader();

        reader.Read().Should().BeFalse();
        reader.NextResult().Should().BeFalse();
    }

    [Fact]
    public void BatchCommandMayContainMultipleStatements()
    {
        using var batch = Connection.CreateBatch();
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELECT 1; SELECT 2"));

        using var reader = batch.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.GetInt32(0).Should().Be(1);
        reader.NextResult().Should().BeTrue();
        reader.Read().Should().BeTrue();
        reader.GetInt32(0).Should().Be(2);
        reader.NextResult().Should().BeFalse();
    }

    [Fact]
    public void ExecuteScalarReturnsFirstValueAndIgnoresLaterSelects()
    {
        using var batch = Connection.CreateBatch();
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELECT 42"));
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELECT 99"));

        batch.ExecuteScalar().Should().Be(42);
    }

    [Fact]
    public void ExecuteScalarReturnsValueWhenSelectIsNotFirstBatchCommand()
    {
        using var batch = Connection.CreateBatch();
        batch.BatchCommands.Add(new DuckDBBatchCommand("CREATE OR REPLACE TABLE batch_scalar_order (value INTEGER)"));
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELECT 42"));
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELECT 99"));

        batch.ExecuteScalar().Should().Be(42);
    }

    [Fact]
    public void ExecuteScalarDrainsStreamingResultBeforeAdvancing()
    {
        using var batch = Connection.CreateBatch();
        batch.UseStreamingMode = true;
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELECT * FROM range(100000)"));
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELECT 42"));

        batch.ExecuteScalar().Should().Be(0L);
    }

    [Fact]
    public void ExecuteScalarExecutesRemainingStatements()
    {
        using (var setup = Connection.CreateCommand())
        {
            setup.CommandText = "CREATE OR REPLACE TABLE batch_scalar_rows (value INTEGER)";
            setup.ExecuteNonQuery();
        }

        using var batch = Connection.CreateBatch();
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELECT 42"));
        batch.BatchCommands.Add(new DuckDBBatchCommand("INSERT INTO batch_scalar_rows VALUES (1)"));

        batch.ExecuteScalar().Should().Be(42);

        using var verify = Connection.CreateCommand();
        verify.CommandText = "SELECT count(*) FROM batch_scalar_rows";
        verify.ExecuteScalar().Should().Be(1L);
    }

    [Fact]
    public async Task ExecuteScalarAsyncExecutesRemainingStatements()
    {
        using (var setup = Connection.CreateCommand())
        {
            setup.CommandText = "CREATE OR REPLACE TABLE batch_scalar_async_rows (value INTEGER)";
            setup.ExecuteNonQuery();
        }

        using var batch = Connection.CreateBatch();
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELECT 42"));
        batch.BatchCommands.Add(new DuckDBBatchCommand("INSERT INTO batch_scalar_async_rows VALUES (1)"));

        (await batch.ExecuteScalarAsync()).Should().Be(42);

        using var verify = Connection.CreateCommand();
        verify.CommandText = "SELECT count(*) FROM batch_scalar_async_rows";
        verify.ExecuteScalar().Should().Be(1L);
    }

    [Fact]
    public void ExecuteReaderErrorStopsLaterBatchCommands()
    {
        using (var setup = Connection.CreateCommand())
        {
            setup.CommandText = "CREATE OR REPLACE TABLE batch_error_rows (value INTEGER)";
            setup.ExecuteNonQuery();
        }

        using var batch = Connection.CreateBatch();
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELEC 1"));
        batch.BatchCommands.Add(new DuckDBBatchCommand("INSERT INTO batch_error_rows VALUES (1)"));

        batch.Invoking(b => b.ExecuteReader()).Should().Throw<DuckDBException>();

        using var verify = Connection.CreateCommand();
        verify.CommandText = "SELECT count(*) FROM batch_error_rows";
        verify.ExecuteScalar().Should().Be(0L);
    }

    [Fact]
    public void ExecuteReaderErrorAfterAResultStopsLaterBatchCommands()
    {
        using (var setup = Connection.CreateCommand())
        {
            setup.CommandText = "CREATE OR REPLACE TABLE batch_late_error_rows (value INTEGER)";
            setup.ExecuteNonQuery();
        }

        using var batch = Connection.CreateBatch();
        batch.BatchCommands.Add(new DuckDBBatchCommand("INSERT INTO batch_late_error_rows VALUES (1)"));
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELECT 1"));
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELEC 2"));
        batch.BatchCommands.Add(new DuckDBBatchCommand("INSERT INTO batch_late_error_rows VALUES (2)"));

        using var reader = batch.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.Invoking(r => r.NextResult()).Should().Throw<DuckDBException>();

        using var verify = Connection.CreateCommand();
        verify.CommandText = "SELECT count(*) FROM batch_late_error_rows";
        verify.ExecuteScalar().Should().Be(1L);
    }

    [Fact]
    public async Task ExecuteNonQueryAndScalarAsync()
    {
        using (var setup = Connection.CreateCommand())
        {
            setup.CommandText = "CREATE OR REPLACE TABLE batch_async_rows (value INTEGER)";
            setup.ExecuteNonQuery();
        }

        await using var insertBatch = Connection.CreateBatch();
        insertBatch.BatchCommands.Add(new DuckDBBatchCommand("INSERT INTO batch_async_rows VALUES (7)"));
        (await insertBatch.ExecuteNonQueryAsync()).Should().Be(1);

        await using var scalarBatch = Connection.CreateBatch();
        scalarBatch.BatchCommands.Add(new DuckDBBatchCommand("SELECT value FROM batch_async_rows"));
        (await scalarBatch.ExecuteScalarAsync()).Should().Be(7);
    }

    [Fact]
    public void CloseConnectionBehaviorClosesConnectionAfterReaderIsDisposed()
    {
        using var connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();
        using var batch = connection.CreateBatch();
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELECT 1"));

        using (var reader = batch.ExecuteReader(CommandBehavior.CloseConnection))
        {
            reader.Read().Should().BeTrue();
        }

        connection.State.Should().Be(ConnectionState.Closed);
    }

    [Fact]
    public void BatchPropertiesAreSharedWithDbBatchBaseProperties()
    {
        using var transaction = Connection.BeginTransaction();
        using var batch = new DuckDBBatch();
        DbBatch dbBatch = batch;

        batch.Timeout = 17;
        batch.UseStreamingMode = true;
        dbBatch.Connection = Connection;
        dbBatch.Transaction = transaction;

        batch.Timeout.Should().Be(17);
        batch.UseStreamingMode.Should().BeTrue();
        batch.Connection.Should().BeSameAs(Connection);
        batch.Transaction.Should().BeSameAs(transaction);
        dbBatch.BatchCommands.Should().BeSameAs(batch.BatchCommands);
        dbBatch.Connection.Should().BeSameAs(Connection);
        dbBatch.Transaction.Should().BeSameAs(transaction);
        dbBatch.CreateBatchCommand().Should().BeOfType<DuckDBBatchCommand>();
    }

    [Fact]
    public void BatchWithNoConnectionCannotPrepareOrExecute()
    {
        using var batch = new DuckDBBatch();

        batch.Invoking(b => b.Prepare()).Should().Throw<InvalidOperationException>();
        batch.Invoking(b => b.ExecuteReader()).Should().Throw<InvalidOperationException>();
        batch.Invoking(b => b.ExecuteNonQuery()).Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public async Task AsyncExecutionMethodsReturnFaultedTasksOnExecutionErrors()
    {
        using var batch = new DuckDBBatch();

        var readerTask = batch.ExecuteReaderAsync();
        readerTask.IsFaulted.Should().BeTrue();
        Func<Task> readerAction = () => readerTask;
        await readerAction.Should().ThrowAsync<InvalidOperationException>();

        var nonQueryTask = batch.ExecuteNonQueryAsync();
        nonQueryTask.IsFaulted.Should().BeTrue();
        Func<Task> nonQueryAction = () => nonQueryTask;
        await nonQueryAction.Should().ThrowAsync<InvalidOperationException>();

        var scalarTask = batch.ExecuteScalarAsync();
        scalarTask.IsFaulted.Should().BeTrue();
        Func<Task> scalarAction = () => scalarTask;
        await scalarAction.Should().ThrowAsync<InvalidOperationException>();

        var prepareTask = batch.PrepareAsync();
        prepareTask.IsFaulted.Should().BeTrue();
        Func<Task> prepareAction = () => prepareTask;
        await prepareAction.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public void ExecuteNonQueryReturnsMinusOneWhenNoRowsAreAffected()
    {
        using var batch = Connection.CreateBatch();

        batch.ExecuteNonQuery().Should().Be(-1);
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELECT 1"));
        batch.ExecuteNonQuery().Should().Be(-1);
    }

    [Fact]
    public void ExecuteScalarReturnsNullWhenBatchHasNoValue()
    {
        using var batch = Connection.CreateBatch();

        batch.ExecuteScalar().Should().BeNull();
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELECT 1 WHERE false"));
        batch.ExecuteScalar().Should().BeNull();
    }

    [Fact]
    public async Task PrepareAsyncPreparesEachBatchCommand()
    {
        using var batch = Connection.CreateBatch();
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELECT 12"));
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELECT 34"));

        await batch.PrepareAsync();

        using var reader = batch.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.GetInt32(0).Should().Be(12);
        reader.NextResult().Should().BeTrue();
        reader.Read().Should().BeTrue();
        reader.GetInt32(0).Should().Be(34);
        reader.NextResult().Should().BeFalse();
    }

    [Fact]
    public async Task DbBatchAsyncReaderUsesTheOverriddenReaderPath()
    {
        using var batch = Connection.CreateBatch();
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELECT 56"));
        DbBatch dbBatch = batch;

        await using var reader = await dbBatch.ExecuteReaderAsync(CommandBehavior.Default);

        (await reader.ReadAsync()).Should().BeTrue();
        reader.GetInt32(0).Should().Be(56);
    }

    [Fact]
    public async Task AsyncBatchMethodsHonorCanceledTokens()
    {
        using var batch = Connection.CreateBatch();
        var cancellationToken = new CancellationToken(canceled: true);

        await batch.Invoking(b => b.ExecuteReaderAsync(cancellationToken))
            .Should().ThrowAsync<OperationCanceledException>();
        await batch.Invoking(b => b.ExecuteReaderAsync(CommandBehavior.Default, cancellationToken))
            .Should().ThrowAsync<OperationCanceledException>();
        await ((DbBatch)batch).Invoking(b => b.ExecuteReaderAsync(CommandBehavior.Default, cancellationToken))
            .Should().ThrowAsync<OperationCanceledException>();
        await batch.Invoking(b => b.ExecuteNonQueryAsync(cancellationToken))
            .Should().ThrowAsync<OperationCanceledException>();
        await batch.Invoking(b => b.ExecuteScalarAsync(cancellationToken))
            .Should().ThrowAsync<OperationCanceledException>();
        await batch.Invoking(b => b.PrepareAsync(cancellationToken))
            .Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public void CancelCanBeCalledWithOrWithoutAConnection()
    {
        using var unconnectedBatch = new DuckDBBatch();
        unconnectedBatch.Cancel();

        using var connectedBatch = Connection.CreateBatch();
        connectedBatch.Cancel();
    }
}
