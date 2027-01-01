using System.Runtime.CompilerServices;

namespace DuckDB.NET.Data.DataChunk.Writer;

/// <summary>
/// Writes a dictionary to a STRUCT vector: the mirror of StructVectorDataReader, which returns one by default and
/// matches names to fields ignoring case as well.
/// </summary>
internal sealed class StructVectorDataWriter : VectorDataWriterBase
{
    private readonly Dictionary<string, int> fieldIndexes;
    private readonly VectorDataWriterBase[] fieldWriters;

    // Kept until Dispose, because EnumVectorDataWriter reads the names of its values from the type later.
    private readonly DuckDBLogicalType[] fieldTypes;

    // Which fields the current dictionary has a key for. Kept, so that a row does not allocate it.
    private readonly bool[] writtenFields;

    public unsafe StructVectorDataWriter(IntPtr vector, void* vectorData, DuckDBType columnType, DuckDBLogicalType logicalType)
        : base(vector, vectorData, columnType)
    {
        var fieldCount = (int)NativeMethods.LogicalType.DuckDBStructTypeChildCount(logicalType);

        fieldIndexes = new Dictionary<string, int>(fieldCount, StringComparer.OrdinalIgnoreCase);
        fieldWriters = new VectorDataWriterBase[fieldCount];
        fieldTypes = new DuckDBLogicalType[fieldCount];
        writtenFields = new bool[fieldCount];

        try
        {
            for (var index = 0; index < fieldCount; index++)
            {
                var fieldType = NativeMethods.LogicalType.DuckDBStructTypeChildType(logicalType, index);
                fieldTypes[index] = fieldType;

                // The factory falls back to the numeric writer for these two, and their vectors have no memory for it.
                var innermostType = GetInnermostType(fieldType);
                if (innermostType is DuckDBType.Union or DuckDBType.Variant)
                {
                    throw UnsupportedField(innermostType);
                }

                // DuckDB ignores the case of ASCII letters only, so a struct can have both É and é, which are one key here.
                var fieldName = NativeMethods.LogicalType.DuckDBStructTypeChildName(logicalType, index);
                if (!fieldIndexes.TryAdd(fieldName, index))
                {
                    throw AmbiguousField(fieldName);
                }

                fieldWriters[index] = VectorDataWriterFactory.CreateWriter(NativeMethods.Vectors.DuckDBStructVectorGetChild(vector, index), fieldType);
            }
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    internal override bool AppendCollection(ICollection value, ulong rowIndex)
    {
        if (value is not IDictionary dictionary)
        {
            throw CannotWrite(value);
        }

        Array.Clear(writtenFields);

        var entries = dictionary.GetEnumerator();

        while (entries.MoveNext())
        {
            if (entries.Key is not string name || !fieldIndexes.TryGetValue(name, out var index))
            {
                throw UnknownField(entries.Key);
            }

            if (writtenFields[index])
            {
                throw DuplicateField(name);
            }

            writtenFields[index] = true;
            fieldWriters[index].WriteValue(entries.Value, rowIndex);
        }

        for (var index = 0; index < fieldWriters.Length; index++)
        {
            if (!writtenFields[index])
            {
                fieldWriters[index].WriteNull(rowIndex);
            }
        }

        return true;
    }

    // The fields are marked NULL too, for the reason given in ArrayVectorDataWriter.WriteNull: DuckDB would
    // otherwise read the header of a LIST field that was never written.
    public override void WriteNull(ulong rowIndex)
    {
        base.WriteNull(rowIndex);

        foreach (var fieldWriter in fieldWriters)
        {
            fieldWriter.WriteNull(rowIndex);
        }
    }

    // When a list around this struct grows, DuckDB moves the vectors of the fields too.
    internal override void InitializeWriter()
    {
        base.InitializeWriter();

        foreach (var fieldWriter in fieldWriters)
        {
            fieldWriter.InitializeWriter();
        }
    }

    public override void Dispose()
    {
        // The entries that a failed constructor did not reach are null.
        foreach (var fieldWriter in fieldWriters)
        {
            fieldWriter?.Dispose();
        }

        foreach (var fieldType in fieldTypes)
        {
            fieldType?.Dispose();
        }
    }

    // For a list or an array, at any depth, the type of its items, because their writer comes from the factory too.
    // A struct inside checks its own fields.
    private static DuckDBType GetInnermostType(DuckDBLogicalType type)
    {
        var typeId = NativeMethods.LogicalType.DuckDBGetTypeId(type);

        if (typeId is not (DuckDBType.List or DuckDBType.Array))
        {
            return typeId;
        }

        using var itemType = typeId == DuckDBType.List
            ? NativeMethods.LogicalType.DuckDBListTypeChildType(type)
            : NativeMethods.LogicalType.DuckDBArrayTypeChildType(type);

        return GetInnermostType(itemType);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static NotImplementedException UnsupportedField(DuckDBType fieldType)
    {
        return new NotImplementedException($"Writing {fieldType} to data chunk is not yet supported");
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private InvalidOperationException AmbiguousField(string name)
    {
        return new InvalidOperationException($"Cannot write to {ColumnType} column because the name of its field \"{name}\" differs from another one only in case");
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private InvalidOperationException CannotWrite(ICollection value)
    {
        return new InvalidOperationException($"Cannot write {value.GetType().Name} to {ColumnType} column");
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private InvalidOperationException UnknownField(object key)
    {
        return new InvalidOperationException($"Cannot write key \"{key}\" to {ColumnType} column because it has no field of that name. Its fields are: {string.Join(", ", fieldIndexes.Keys)}");
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private InvalidOperationException DuplicateField(string name)
    {
        return new InvalidOperationException($"Cannot write key \"{name}\" to {ColumnType} column because another key is for the same field. Case is ignored in field names");
    }
}
