using DuckDB.NET.Data.Common;

namespace DuckDB.NET.Data.DataChunk.Writer;

// When a list around this one grows, DuckDB moves this list's entries but not its items
// (Vector::FindResizeInfos stops at list buffers), and ResizeVector refreshes ItemWriter itself when this
// list's own items move. InitializeWriter also catches up with items DuckDB added on its own (AppendDefault).
internal sealed class ListVectorDataWriter : CollectionVectorDataWriter
{
    private ulong offset = 0;
    private ulong vectorReservedSize = DuckDBGlobalData.VectorSize;

    public unsafe ListVectorDataWriter(IntPtr vector, void* vectorData, DuckDBType columnType, DuckDBLogicalType logicalType)
        : base(vector, vectorData, columnType, NativeMethods.Vectors.DuckDBListVectorGetChild(vector), NativeMethods.LogicalType.DuckDBListTypeChildType(logicalType))
    {
    }

    internal override bool AppendCollection(ICollection value, ulong rowIndex)
    {
        var count = (ulong)value.Count;

        ResizeVector(rowIndex % DuckDBGlobalData.VectorSize, count);

        // Each list entry records where its items start, so the items can go at the running offset.
        var start = offset;

        WriteCollection(value, start);

        var result = AppendValueInternal(new DuckDBListEntry(start, count), rowIndex);

        offset += count;
        NativeMethods.Vectors.DuckDBListVectorSetSize(Vector, offset);

        return result;
    }

    // A default written by DuckDB adds its items after the ones written here, and may have moved them to a
    // bigger buffer. The next list starts after them, and the item writer, nested lists included, has to point
    // at the buffer they are in now.
    internal override void InitializeWriter()
    {
        base.InitializeWriter();

        offset = (ulong)NativeMethods.Vectors.DuckDBListVectorGetSize(Vector);
        vectorReservedSize = Math.Max(vectorReservedSize, offset);

        ItemWriter.InitializeWriter();
    }

    private void ResizeVector(ulong rowIndex, ulong count)
    {
        //Make sure that enough space is allocated for the list's items. Arrays don't need this, as DuckDB sizes their items for us.
        if (offset + count <= vectorReservedSize) return;

        var factor = 2d;

        if (rowIndex > DuckDBGlobalData.VectorSize * 0.25 && rowIndex < DuckDBGlobalData.VectorSize * 0.5)
        {
            factor = 1.75;
        }

        if (rowIndex > DuckDBGlobalData.VectorSize * 0.5 && rowIndex < DuckDBGlobalData.VectorSize * 0.75)
        {
            factor = 1.5;
        }

        if (rowIndex > DuckDBGlobalData.VectorSize * 0.75)
        {
            factor = 1.25;
        }

        vectorReservedSize = (ulong)Math.Max(vectorReservedSize * factor, offset + count);
        var state = NativeMethods.Vectors.DuckDBListVectorReserve(Vector, vectorReservedSize);

        if (!state.IsSuccess())
        {
            throw new DuckDBException($"Failed to reserve {vectorReservedSize} for the list vector");
        }

        ItemWriter.InitializeWriter();
    }
}
