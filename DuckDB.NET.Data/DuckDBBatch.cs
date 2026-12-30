using DuckDB.NET.Data.PreparedStatement;
using System.Threading;
using System.Threading.Tasks;

namespace DuckDB.NET.Data;

public class DuckDBBatch : DbBatch
{
    private readonly DuckDBCommand command = new();
    private bool prepared;

    protected override DbBatchCommandCollection DbBatchCommands => BatchCommands;

    public new DuckDBBatchCommandCollection BatchCommands { get; }

    public override int Timeout
    {
        get => command.CommandTimeout;
        set => command.CommandTimeout = value;
    }

    public new DuckDBConnection? Connection
    {
        get => (DuckDBConnection?)command.Connection;
        set => command.Connection = value;
    }

    protected override DbConnection? DbConnection
    {
        get => Connection;
        set => Connection = (DuckDBConnection?)value;
    }

    public new DuckDBTransaction? Transaction
    {
        get => (DuckDBTransaction?)command.Transaction;
        set => command.Transaction = value;
    }

    protected override DbTransaction? DbTransaction
    {
        get => Transaction;
        set => Transaction = (DuckDBTransaction?)value;
    }

    public bool UseStreamingMode
    {
        get => command.UseStreamingMode;
        set => command.UseStreamingMode = value;
    }

    public DuckDBBatch(DuckDBConnection? connection = null, DuckDBTransaction? transaction = null)
    {
        BatchCommands = new DuckDBBatchCommandCollection();
        Connection = connection;
        Transaction = transaction;
    }

    protected override DbBatchCommand CreateDbBatchCommand() => CreateBatchCommand();

    public new DuckDBBatchCommand CreateBatchCommand() => new();

    protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior)
    {
        command.EnsureConnectionOpen();
        return new DuckDBDataReader(command, ExecuteStatements(), behavior);
    }

    public new DuckDBDataReader ExecuteReader(CommandBehavior behavior = CommandBehavior.Default)
        => (DuckDBDataReader)base.ExecuteReader(behavior);

    public new Task<DuckDBDataReader> ExecuteReaderAsync(CancellationToken cancellationToken = default)
        => ExecuteReaderAsync(CommandBehavior.Default, cancellationToken);

    public new Task<DuckDBDataReader> ExecuteReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken = default)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return Task.FromCanceled<DuckDBDataReader>(cancellationToken);
        }

        try
        {
            return Task.FromResult(ExecuteReader(behavior));
        }
        catch (Exception e)
        {
            return Task.FromException<DuckDBDataReader>(e);
        }
    }

    public override int ExecuteNonQuery()
    {
        command.EnsureConnectionOpen();

        var count = -1;
        foreach (var (result, statementType) in ExecuteStatements())
        {
            var current = result;
            try
            {
                if (DuckDBCommand.CountsRows(statementType))
                {
                    count = Math.Max(count, 0) + (int)DuckDBCommand.GetRowsAffected(ref current);
                }
            }
            finally
            {
                result.Close();
            }
        }

        return count;
    }

    public override object? ExecuteScalar()
    {
        using var reader = ExecuteReader();
        var value = reader.Read() ? reader.GetValue(0) : null;
        while (reader.Read()) { }
        while (reader.NextResult())
        {
            while (reader.Read()) { }
        }

        return value;
    }

    public override Task<int> ExecuteNonQueryAsync(CancellationToken cancellationToken = default)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return Task.FromCanceled<int>(cancellationToken);
        }

        try
        {
            return Task.FromResult(ExecuteNonQuery());
        }
        catch (Exception e)
        {
            return Task.FromException<int>(e);
        }
    }

    public override Task<object?> ExecuteScalarAsync(CancellationToken cancellationToken = default)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return Task.FromCanceled<object?>(cancellationToken);
        }

        try
        {
            return Task.FromResult(ExecuteScalar());
        }
        catch (Exception e)
        {
            return Task.FromException<object?>(e);
        }
    }

    protected override async Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken)
        => await ExecuteReaderAsync(behavior, cancellationToken).ConfigureAwait(false);

    public override Task PrepareAsync(CancellationToken cancellationToken = default)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            return Task.FromCanceled(cancellationToken);
        }

        try
        {
            Prepare();
            return Task.CompletedTask;
        }
        catch (Exception e)
        {
            return Task.FromException(e);
        }
    }

    public override void Prepare()
    {
        command.EnsureConnectionOpen();

        for (var index = 0; index < BatchCommands.Count; index++)
        {
            Connection!.PrepareStatement(BatchCommands[index].CommandText);
        }

        prepared = true;
    }

    public override void Cancel() => command.Cancel();

    private IEnumerable<StatementResult> ExecuteStatements()
    {
        for (var index = 0; index < BatchCommands.Count; index++)
        {
            BatchCommands[index].ResetRowsAffected();
        }

        for (var index = 0; index < BatchCommands.Count; index++)
        {
            var batchCommand = BatchCommands[index];

            foreach (var (result, statementType) in command.ExecuteBatchStatements(batchCommand.CommandText, batchCommand.parameters, prepared))
            {
                var current = result;
                var rowsAffected = DuckDBCommand.GetRowsAffected(ref current);
                batchCommand.AddRowsAffected((ulong)Math.Max(rowsAffected, 0), DuckDBCommand.CountsRows(statementType));

                yield return new StatementResult(result, statementType);
            }
        }
    }
}
