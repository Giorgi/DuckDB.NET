using System.Data.Common;

namespace DuckDB.NET.Data;

public sealed class DuckDBBatchCommandCollection : DbBatchCommandCollection, IList<DuckDBBatchCommand>
{
    private readonly List<DuckDBBatchCommand> commands = [];

    public override int Count => commands.Count;

    public override bool IsReadOnly => false;

    IEnumerator<DuckDBBatchCommand> IEnumerable<DuckDBBatchCommand>.GetEnumerator() => commands.GetEnumerator();

    public override IEnumerator<DbBatchCommand> GetEnumerator() => commands.GetEnumerator();

    public void Add(DuckDBBatchCommand item) => commands.Add(item);

    public override void Add(DbBatchCommand item) => Add(Cast(item));

    public override void Clear() => commands.Clear();

    public bool Contains(DuckDBBatchCommand item) => commands.Contains(item);

    public override bool Contains(DbBatchCommand item) => Contains(Cast(item));

    public void CopyTo(DuckDBBatchCommand[] array, int arrayIndex) => commands.CopyTo(array, arrayIndex);

    public override void CopyTo(DbBatchCommand[] array, int arrayIndex)
    {
        for (var index = 0; index < commands.Count; index++)
        {
            array[arrayIndex + index] = commands[index];
        }
    }

    public int IndexOf(DuckDBBatchCommand item) => commands.IndexOf(item);

    public override int IndexOf(DbBatchCommand item) => IndexOf(Cast(item));

    public void Insert(int index, DuckDBBatchCommand item) => commands.Insert(index, item);

    public override void Insert(int index, DbBatchCommand item) => Insert(index, Cast(item));

    public bool Remove(DuckDBBatchCommand item) => commands.Remove(item);

    public override bool Remove(DbBatchCommand item) => Remove(Cast(item));

    public override void RemoveAt(int index) => commands.RemoveAt(index);

    public new DuckDBBatchCommand this[int index]
    {
        get => commands[index];
        set => commands[index] = value;
    }

    DuckDBBatchCommand IList<DuckDBBatchCommand>.this[int index]
    {
        get => commands[index];
        set => commands[index] = value;
    }

    protected override DbBatchCommand GetBatchCommand(int index) => commands[index];

    protected override void SetBatchCommand(int index, DbBatchCommand batchCommand) => commands[index] = Cast(batchCommand);

    private static DuckDBBatchCommand Cast(DbBatchCommand? batchCommand) =>
        batchCommand as DuckDBBatchCommand
        ?? throw new InvalidCastException($"The value \"{batchCommand}\" is not of type \"{nameof(DuckDBBatchCommand)}\" and cannot be used in this batch command collection.");
}
