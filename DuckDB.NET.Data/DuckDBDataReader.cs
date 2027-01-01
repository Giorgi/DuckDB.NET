using DuckDB.NET.Data.DataChunk.Reader;
using DuckDB.NET.Data.PreparedStatement;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.IO;
using System.Runtime.CompilerServices;

namespace DuckDB.NET.Data;

public sealed class DuckDBDataReader : DbDataReader
{
    private readonly DuckDBCommand command;
    private readonly CommandBehavior behavior;
    private readonly DuckDBNativeConnection nativeConnection;

    private DuckDBResult currentResult;
    private DuckDBDataChunk? currentChunk;

    private int fieldCount;

    private ulong currentChunkRowCount;
    private ulong rowsReadFromCurrentChunk;

    private bool closed;
    private int recordsAffected = -1;
    private bool hasRows;
    private bool streamingResult;
    private bool streamEnded;
    private long currentChunkIndex;

    private readonly IEnumerator<StatementResult> resultEnumerator;
    private VectorDataReaderBase[] vectorReaders = [];
    private Dictionary<string, int> columnMapping = [];

    internal DuckDBDataReader(DuckDBCommand command, IEnumerable<StatementResult> queryResults, CommandBehavior behavior)
    {
        this.command = command;
        this.behavior = behavior;
        nativeConnection = ((DuckDBConnection)command.Connection!).NativeConnection;
        resultEnumerator = queryResults.GetEnumerator();

        // The caller gets no reader when this throws, so release the result and statements here.
        try
        {
            InitNextReader();
        }
        catch
        {
            Close();
            throw;
        }
    }

    private bool InitNextReader()
    {
        while (resultEnumerator.MoveNext())
        {
            var (result, statementType) = resultEnumerator.Current;
            if (DuckDBCommand.CountsRows(statementType))
            {
                recordsAffected = Math.Max(recordsAffected, 0) + (int)DuckDBCommand.GetRowsAffected(ref result);
            }

            if (NativeMethods.Query.DuckDBResultReturnType(result) == DuckDBResultType.QueryResult)
            {
                // Release the previous result set before replacing it: nothing else holds it, and a materialized
                // result keeps all its rows. Its chunk points into the result's memory, so dispose the chunk first.
                foreach (var reader in vectorReaders)
                {
                    reader?.Dispose();
                }

                vectorReaders = [];

                currentChunk?.Dispose();
                currentChunk = null;
                currentResult.Close();

                currentChunkIndex = 0;
                streamEnded = false;
                currentResult = result;

                columnMapping = [];
                fieldCount = (int)NativeMethods.Query.DuckDBColumnCount(ref currentResult);
                streamingResult = NativeMethods.Types.DuckDBResultIsStreaming(currentResult) > 0;

                try
                {
                    hasRows = InitChunkData();
                }
                catch
                {
                    // The readers for this result were never built, so report no columns rather than index into them.
                    fieldCount = 0;
                    throw;
                }

                return true;
            }

            result.Close();
        }

        return false;
    }

    private bool InitChunkData()
    {
        // DuckDB closes a streaming result when a fetch reaches its end, and every later fetch then fails with a
        // "closed pending query result" error. Stop fetching after a clean end, so that error is not reported.
        if (streamEnded)
        {
            return false;
        }

        var canReuse = vectorReaders.Length > 0;

        // Reset before fetching: if the fetch throws, the readers still point into the chunk freed here,
        // and zero counters make CheckRowRead reject any value access instead of reading that memory.
        rowsReadFromCurrentChunk = 0;
        currentChunkRowCount = 0;

        currentChunk?.Dispose();
        currentChunk = streamingResult ? NativeMethods.StreamingResult.DuckDBStreamFetchChunk(currentResult) : NativeMethods.Types.DuckDBResultGetChunk(currentResult, currentChunkIndex);

        if (streamingResult && currentChunk.IsInvalid)
        {
            // No chunk and no error is the clean end of the stream; an error from producing the chunk still throws.
            currentResult.ThrowOnError(nativeConnection);
            streamEnded = true;
        }

        currentChunkRowCount = NativeMethods.DataChunks.DuckDBDataChunkGetSize(currentChunk);

        if (!canReuse)
        {
            vectorReaders = new VectorDataReaderBase[fieldCount];
        }

        for (int index = 0; index < fieldCount; index++)
        {
            var vector = NativeMethods.DataChunks.DuckDBDataChunkGetVector(currentChunk, index);

            if (canReuse)
            {
                vectorReaders[index].Reset(vector);
            }
            else
            {
                using var logicalType = NativeMethods.Query.DuckDBColumnLogicalType(ref currentResult, index);

                var columnName = NativeMethods.Query.DuckDBColumnName(ref currentResult, index);
                vectorReaders[index] = VectorDataReaderFactory.CreateReader(vector, logicalType, columnName);
            }
        }

        if (columnMapping.Count == 0)
        {
            for (var i = 0; i < vectorReaders.Length; i++)
            {
                columnMapping.TryAdd(vectorReaders[i].ColumnName, i);
            }
        }

        return currentChunkRowCount > 0;
    }

    public override bool GetBoolean(int ordinal)
    {
        return GetFieldValue<bool>(ordinal);
    }

    public override byte GetByte(int ordinal)
    {
        return GetFieldValue<byte>(ordinal);
    }

    /// <summary>
    /// IDataRecord.GetBytes: reads "from the specified column offset into the buffer as an array, starting at the given
    /// buffer offset", and "If you pass a buffer that is null, GetBytes returns the length of the row in bytes."
    /// </summary>
    public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length)
    {
        using var stream = GetStream(ordinal);
        if (buffer is null)
        {
            return stream.Length;
        }

        ValidateBufferArguments(dataOffset, buffer.Length, bufferOffset, length);
        if (dataOffset >= stream.Length)
        {
            return 0;
        }

        stream.Position = dataOffset;
        var count = (int)Math.Min(length, stream.Length - dataOffset);
        var read = 0;
        while (read < count)
        {
            var chunk = stream.Read(buffer, bufferOffset + read, count - read);
            if (chunk == 0)
            {
                break;
            }

            read += chunk;
        }

        return read;
    }

    public override char GetChar(int ordinal)
    {
        throw new NotSupportedException();
    }

    /// <summary>
    /// IDataRecord.GetChars: reads characters "from the specified column offset into the buffer as an array, starting at
    /// the given buffer offset", and "If you pass a buffer that is null, GetChars returns the length of the field in
    /// characters."
    /// </summary>
    public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length)
    {
        CheckRowRead();

        if (buffer != null)
        {
            ValidateBufferArguments(dataOffset, buffer.Length, bufferOffset, length);
        }

        if (vectorReaders[ordinal] is not StringVectorDataReader reader)
        {
            throw new NotSupportedException($"GetChars is not supported for {vectorReaders[ordinal].DuckDBType} columns");
        }

        return reader.GetChars(rowsReadFromCurrentChunk - 1, dataOffset, buffer, bufferOffset, length);
    }

    private static void ValidateBufferArguments(long dataOffset, int bufferLength, int bufferOffset, int length)
    {
        if (dataOffset < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(dataOffset), dataOffset, "The data offset cannot be negative.");
        }

        if (bufferOffset < 0 || bufferOffset > bufferLength)
        {
            throw new ArgumentOutOfRangeException(nameof(bufferOffset), bufferOffset, "The buffer offset must be within the buffer.");
        }

        if (length < 0 || length > bufferLength - bufferOffset)
        {
            throw new ArgumentOutOfRangeException(nameof(length), length, "The length must fit in the buffer after the buffer offset.");
        }
    }

    public override string GetDataTypeName(int ordinal)
    {
        return vectorReaders[ordinal].DuckDBType.ToString();
    }

    public override DateTime GetDateTime(int ordinal)
    {
        return GetFieldValue<DateTime>(ordinal);
    }

    public override decimal GetDecimal(int ordinal)
    {
        return GetFieldValue<decimal>(ordinal);
    }

    public override double GetDouble(int ordinal)
    {
        return GetFieldValue<double>(ordinal);
    }

    [return: DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicFields | DynamicallyAccessedMemberTypes.PublicProperties)]
    [UnconditionalSuppressMessage("Trimming", "IL2073", Justification = "The type is that of a column, and ADO.NET reads no members of it. Annotating the readers would keep the public members of every column type in the application, about 140 KB with Native AOT.")]
    public override Type GetFieldType(int ordinal)
    {
        return vectorReaders[ordinal].ClrType;
    }

    [return: DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicFields | DynamicallyAccessedMemberTypes.PublicProperties)]
    [UnconditionalSuppressMessage("Trimming", "IL2073", Justification = "As in GetFieldType.")]
    public override Type GetProviderSpecificFieldType(int ordinal)
    {
        return vectorReaders[ordinal].ProviderSpecificClrType;
    }

    public override float GetFloat(int ordinal)
    {
        return GetFieldValue<float>(ordinal);
    }

    public override Guid GetGuid(int ordinal)
    {
        return GetFieldValue<Guid>(ordinal);
    }

    public override short GetInt16(int ordinal)
    {
        return GetFieldValue<short>(ordinal);
    }

    public override int GetInt32(int ordinal)
    {
        return GetFieldValue<int>(ordinal);
    }

    public override long GetInt64(int ordinal)
    {
        return GetFieldValue<long>(ordinal);
    }

    public override string GetName(int ordinal)
    {
        return vectorReaders[ordinal].ColumnName;
    }

    public override int GetOrdinal(string name)
    {
        if (columnMapping.TryGetValue(name, out var index))
        {
            return index;
        }

        // IDataRecord.GetOrdinal: "performs a case-sensitive lookup first. If it fails, a second case-insensitive search
        // is made. GetOrdinal is kana-width insensitive. If the index of the named field is not found, an
        // IndexOutOfRangeException is thrown."
        var compareInfo = CultureInfo.InvariantCulture.CompareInfo;
        for (var i = 0; i < vectorReaders.Length; i++)
        {
            if (compareInfo.Compare(vectorReaders[i].ColumnName, name, CompareOptions.IgnoreCase | CompareOptions.IgnoreKanaType | CompareOptions.IgnoreWidth) == 0)
            {
                return i;
            }
        }

        throw new IndexOutOfRangeException($"Column with name {name} was not found.");
    }

    public override string GetString(int ordinal)
    {
        return GetFieldValue<string>(ordinal);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public override T GetFieldValue<T>(int ordinal)
    {
        if (typeof(T) == typeof(object))
        {
            return (T)GetValue(ordinal);
        }

        CheckRowRead();

        return vectorReaders[ordinal].GetValueStrict<T>(rowsReadFromCurrentChunk - 1);
    }

    public override object GetValue(int ordinal)
    {
        CheckRowRead();

        var offset = rowsReadFromCurrentChunk - 1;
        var reader = vectorReaders[ordinal];

        return reader.IsValid(offset) ? reader.GetValue(offset) : DBNull.Value;
    }

    public override object GetProviderSpecificValue(int ordinal)
    {
        CheckRowRead();

        var offset = rowsReadFromCurrentChunk - 1;
        var reader = vectorReaders[ordinal];

        return reader.IsValid(offset) ? reader.GetProviderSpecificValue(offset) : DBNull.Value;
    }

    public override int GetValues(object[] values)
    {
        ArgumentNullException.ThrowIfNull(values);
        CheckRowRead();

        var offset = rowsReadFromCurrentChunk - 1;

        // IDataRecord.GetValues: "You can pass an Object array that contains fewer than the number of columns that are
        // contained in the resulting row. Only the amount of data the Object array holds is copied to the array."
        var count = Math.Min(values.Length, FieldCount);

        for (var i = 0; i < count; i++)
        {
            var reader = vectorReaders[i];
            values[i] = reader.IsValid(offset) ? reader.GetValue(offset) : DBNull.Value;
        }

        return count;
    }

    public override Stream GetStream(int ordinal)
    {
        return GetFieldValue<Stream>(ordinal);
    }

    public override bool IsDBNull(int ordinal)
    {
        CheckRowRead();

        return !vectorReaders[ordinal].IsValid(rowsReadFromCurrentChunk - 1);
    }

    public override int FieldCount => fieldCount;

    public override object this[int ordinal] => GetValue(ordinal);

    public override object this[string name] => GetValue(GetOrdinal(name));

    /// <summary>
    /// The rows inserted, updated, deleted, or copied by the statements read so far; -1 when none of them reports an
    /// affected-row count. DbDataReader.RecordsAffected: "-1 for SELECT statements; 0 if no rows were affected".
    /// </summary>
    public override int RecordsAffected => recordsAffected;

    public override bool HasRows => hasRows;

    public override bool IsClosed => closed;

    public override bool NextResult()
    {
        return InitNextReader();
    }

    public override bool Read()
    {
        if (rowsReadFromCurrentChunk == currentChunkRowCount)
        {
            currentChunkIndex++;
            var hasData = InitChunkData();

            if (hasData)
            {
                rowsReadFromCurrentChunk++;
            }

            return hasData;
        }
        else
        {
            rowsReadFromCurrentChunk++;

            return true;
        }
    }

    public override int Depth { get; }

    public override IEnumerator GetEnumerator()
    {
        return new DbEnumerator(this, behavior == CommandBehavior.CloseConnection);
    }

    [UnconditionalSuppressMessage("ReflectionAnalysis", "IL2111", Justification = "The DataType column holds Type objects, and Type.TypeInitializer, which this reports, is not read by DataTable.")]
    public override DataTable GetSchemaTable()
    {
        var table = new DataTable
        {
            Columns =
            {
                { SchemaTableColumn.ColumnName, typeof(string) },
                { SchemaTableColumn.ColumnOrdinal, typeof(int) },
                { SchemaTableColumn.ColumnSize, typeof(int) },
                { SchemaTableColumn.NumericPrecision, typeof(byte)},
                { SchemaTableColumn.NumericScale, typeof(byte) },
                { SchemaTableColumn.DataType, typeof(Type) },
                { SchemaTableColumn.AllowDBNull, typeof(bool)  }
            }
        };

        var rowData = new object[7];

        for (var i = 0; i < FieldCount; i++)
        {
            rowData[0] = GetName(i);
            rowData[1] = i;
            rowData[2] = -1;
            rowData[5] = GetFieldType(i);
            rowData[6] = true;

            if (vectorReaders[i] is DecimalVectorDataReader decimalVectorDataReader)
            {
                rowData[4] = decimalVectorDataReader.Scale;
                rowData[3] = decimalVectorDataReader.Precision;
            }
            else
            {
                rowData[3] = rowData[4] = DBNull.Value;
            }

            table.Rows.Add(rowData);
        }

        return table;
    }

    public override void Close()
    {
        if (closed) return;

        foreach (var reader in vectorReaders)
        {
            reader?.Dispose();
        }

        currentChunk?.Dispose();
        currentResult.Close();

        // Finish the reader's own cleanup first, so an exception from closing the connection cannot skip it.
        closed = true;
        resultEnumerator.Dispose();

        if (behavior == CommandBehavior.CloseConnection)
        {
            command.CloseConnection();
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void CheckRowRead()
    {
        if (rowsReadFromCurrentChunk <= 0)
        {
            throw NoRowRead();
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static InvalidOperationException NoRowRead()
    {
        return new InvalidOperationException("No row has been read");
    }
}
