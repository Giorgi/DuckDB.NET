using System.Diagnostics.CodeAnalysis;

namespace DuckDB.NET.Data;

public sealed class DuckDBBatchCommand : DbBatchCommand
{
    private string commandText = string.Empty;
    internal DuckDBParameterCollection? parameters;
    private ulong changedRows;
    private bool countsRows;

    [AllowNull]
    public override string CommandText
    {
        get => commandText;
        set => commandText = value ?? string.Empty;
    }

    public override CommandType CommandType { get; set; } = CommandType.Text;

    protected override DbParameterCollection DbParameterCollection => Parameters;

    public new DuckDBParameterCollection Parameters => parameters ??= [];

    public override DuckDBParameter CreateParameter() => new();

    public override bool CanCreateParameter => true;

    public ulong Rows { get; internal set; }

    public override int RecordsAffected => !countsRows
        ? -1
        : changedRows > int.MaxValue
            ? throw new OverflowException($"The number of records affected exceeds int.MaxValue. Use {nameof(Rows)}.")
            : (int)changedRows;

    internal void ResetRowsAffected()
    {
        Rows = 0;
        changedRows = 0;
        countsRows = false;
    }

    internal void AddRowsAffected(ulong rows, bool reportsAffectedRows)
    {
        Rows = checked(Rows + rows);
        if (reportsAffectedRows)
        {
            changedRows = checked(changedRows + rows);
            countsRows = true;
        }
    }

    public DuckDBBatchCommand()
    { }

    public DuckDBBatchCommand(string commandText)
    {
        CommandText = commandText;
    }
}
