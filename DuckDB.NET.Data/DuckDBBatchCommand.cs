using System.Diagnostics.CodeAnalysis;

namespace DuckDB.NET.Data;

public sealed class DuckDBBatchCommand : DbBatchCommand
{
    private string commandText = string.Empty;
    private readonly DuckDBParameterCollection parameters = new();
    private bool countsRows;

    [AllowNull]
    public override string CommandText
    {
        get => commandText;
        set => commandText = value ?? string.Empty;
    }

    public override CommandType CommandType { get; set; } = CommandType.Text;

    protected override DbParameterCollection DbParameterCollection => Parameters;

    public new DuckDBParameterCollection Parameters => parameters;

    public override DuckDBParameter CreateParameter() => new();

    public override bool CanCreateParameter => true;

    public ulong Rows { get; internal set; }

    public override int RecordsAffected => !countsRows
        ? -1
        : Rows > int.MaxValue
            ? throw new OverflowException($"The number of records affected exceeds int.MaxValue. Use {nameof(Rows)}.")
            : (int)Rows;

    internal void ResetRowsAffected()
    {
        Rows = 0;
        countsRows = false;
    }

    internal void AddRowsAffected(ulong rows, bool reportsAffectedRows)
    {
        Rows = checked(Rows + rows);
        countsRows |= reportsAffectedRows;
    }

    public DuckDBBatchCommand()
    { }

    public DuckDBBatchCommand(string commandText)
    {
        CommandText = commandText;
    }
}
