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
    public void ExecuteScalarReturnsFirstValue()
    {
        using var batch = Connection.CreateBatch();
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELECT 42"));
        batch.BatchCommands.Add(new DuckDBBatchCommand("SELECT 99"));

        batch.ExecuteScalar().Should().Be(42);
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
    public void ProviderFactoryCreatesBatchTypes()
    {
        using var batch = DuckDBClientFactory.Instance.CreateBatch();
        batch.Should().BeOfType<DuckDBBatch>();
        DuckDBClientFactory.Instance.CreateBatchCommand().Should().BeOfType<DuckDBBatchCommand>();
    }
}
