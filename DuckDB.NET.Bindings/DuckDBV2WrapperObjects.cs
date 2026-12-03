using DuckDB.NET.Native.V2;

namespace DuckDB.NET.Native;

// SafeHandles for the long-lived handles of the C API V2, over the generated bindings in NativeMethods/V2/Generated.
// Borrowed handles (vectors, chunks inside a callback, error infos) stay plain pointers: a SafeHandle would add a
// reference count to every call on the hot paths for no gain.

/// <summary>
/// A V2 handle that owns a <typeparamref name="T"/>. Every V2 destructor takes the handle by reference and sets it
/// to null.
/// </summary>
internal abstract unsafe class DuckDBV2SafeHandle<T> : SafeHandleZeroOrMinusOneIsInvalid where T : unmanaged
{
    protected DuckDBV2SafeHandle(T* pointer) : base(true) => SetHandle((IntPtr)pointer);

    /// <summary>
    /// The pointer to pass to a V2 call. The handle cannot be released, by Dispose or by the finalizer, until the
    /// lease is disposed. Throws <see cref="ObjectDisposedException"/> when the handle is already closed.
    /// </summary>
    public Lease Acquire() => new(this);

    protected abstract DUCKDB_V2_ERROR Destroy(T** pointer);

    protected override bool ReleaseHandle()
    {
        var pointer = (T*)handle;
        return Destroy(&pointer) == DUCKDB_V2_ERROR.NONE;
    }

    public readonly ref struct Lease : IDisposable
    {
        private readonly DuckDBV2SafeHandle<T> owner;

        internal Lease(DuckDBV2SafeHandle<T> owner)
        {
            var added = false;
            owner.DangerousAddRef(ref added);
            this.owner = owner;
            Pointer = (T*)owner.DangerousGetHandle();
        }

        public T* Pointer { get; }

        public void Dispose() => owner.DangerousRelease();
    }
}

/// <summary>
/// The root of the V2 API. Its destructor refuses while an instance created through it is still alive, so an
/// environment is best kept for the lifetime of the process.
/// </summary>
internal sealed unsafe class DuckDBV2Environment(_duckdb_v2_environment* pointer) : DuckDBV2SafeHandle<_duckdb_v2_environment>(pointer)
{
    protected override DUCKDB_V2_ERROR Destroy(_duckdb_v2_environment** pointer) => NativeMethodsV2.duckdb_v2_environment_destroy(pointer);
}

/// <summary>An instance, which holds the attached databases. Its connections keep it alive after it is destroyed.</summary>
internal sealed unsafe class DuckDBV2Instance(_duckdb_v2_instance* pointer) : DuckDBV2SafeHandle<_duckdb_v2_instance>(pointer)
{
    protected override DUCKDB_V2_ERROR Destroy(_duckdb_v2_instance** pointer) => NativeMethodsV2.duckdb_v2_instance_destroy(pointer);
}

internal sealed unsafe class DuckDBV2Connection(_duckdb_v2_connection* pointer) : DuckDBV2SafeHandle<_duckdb_v2_connection>(pointer)
{
    /// <summary>
    /// Where a C# function leaves the exception it threw while a statement of this connection ran. It is registered
    /// on the native connection as DuckDB connection state, which the function's callbacks look up through their
    /// context; they report only the message to DuckDB, and the command attaches the exception to the
    /// <c>DuckDBException</c> for the failure. Set from DuckDB's worker threads. A separate object, so that the
    /// state does not keep this handle, and with it the native connection, alive.
    /// </summary>
    internal readonly CallbackExceptionSlot CallbackErrors = new();

    protected override DUCKDB_V2_ERROR Destroy(_duckdb_v2_connection** pointer) => NativeMethodsV2.duckdb_v2_connection_destroy(pointer);
}

/// <summary>The exception a C# function threw, kept for the command (<see cref="DuckDBV2Connection.CallbackErrors"/>).</summary>
internal sealed class CallbackExceptionSlot
{
    internal Exception? Exception;
}

/// <summary>A result. Destroying it before its end aborts the statement.</summary>
internal sealed unsafe class DuckDBV2Result(_duckdb_v2_result* pointer) : DuckDBV2SafeHandle<_duckdb_v2_result>(pointer)
{
    protected override DUCKDB_V2_ERROR Destroy(_duckdb_v2_result** pointer) => NativeMethodsV2.duckdb_v2_result_destroy(pointer);
}

/// <summary>A data chunk fetched from a result. It stays valid after its result is destroyed; its vectors are borrowed from it.</summary>
internal sealed unsafe class DuckDBV2DataChunk(_duckdb_v2_data_chunk* pointer) : DuckDBV2SafeHandle<_duckdb_v2_data_chunk>(pointer)
{
    protected override DUCKDB_V2_ERROR Destroy(_duckdb_v2_data_chunk** pointer) => NativeMethodsV2.duckdb_v2_data_chunk_destroy(pointer);
}

/// <summary>The statements parsed from a command's text, handed out one at a time.</summary>
internal sealed unsafe class DuckDBV2StatementIterator(_duckdb_v2_statement_iterator* pointer) : DuckDBV2SafeHandle<_duckdb_v2_statement_iterator>(pointer)
{
    protected override DUCKDB_V2_ERROR Destroy(_duckdb_v2_statement_iterator** pointer) => NativeMethodsV2.duckdb_v2_statement_iterator_destroy(pointer);
}

/// <summary>One parsed statement. Executing it executes a copy, so it can be destroyed right after.</summary>
internal sealed unsafe class DuckDBV2SqlStatement(_duckdb_v2_sql_statement* pointer) : DuckDBV2SafeHandle<_duckdb_v2_sql_statement>(pointer)
{
    protected override DUCKDB_V2_ERROR Destroy(_duckdb_v2_sql_statement** pointer) => NativeMethodsV2.duckdb_v2_sql_statement_destroy(pointer);
}

/// <summary>An owned logical type, such as a copy a reader keeps to look up an enum's names.</summary>
internal sealed unsafe class DuckDBV2LogicalType(_duckdb_v2_logical_type* pointer) : DuckDBV2SafeHandle<_duckdb_v2_logical_type>(pointer)
{
    protected override DUCKDB_V2_ERROR Destroy(_duckdb_v2_logical_type** pointer) => NativeMethodsV2.duckdb_v2_logical_type_destroy(pointer);
}

/// <summary>An owned value, such as one bound to a parameter. A list or execution copies the values it is given.</summary>
internal sealed unsafe class DuckDBV2Value(_duckdb_v2_value* pointer) : DuckDBV2SafeHandle<_duckdb_v2_value>(pointer)
{
    protected override DUCKDB_V2_ERROR Destroy(_duckdb_v2_value** pointer) => NativeMethodsV2.duckdb_v2_value_destroy(pointer);
}

/// <summary>A statement prepared once and executed many times, with values bound per execution.</summary>
internal sealed unsafe class DuckDBV2PreparedStatement(_duckdb_v2_prepared_statement* pointer) : DuckDBV2SafeHandle<_duckdb_v2_prepared_statement>(pointer)
{
    protected override DUCKDB_V2_ERROR Destroy(_duckdb_v2_prepared_statement** pointer) => NativeMethodsV2.duckdb_v2_prepared_statement_destroy(pointer);
}

/// <summary>
/// A column data collection: chunks buffered in DuckDB's memory, which a statement can read as a table
/// (<c>statement_add_collection</c>). A statement or result that reads it must be destroyed before it.
/// </summary>
internal sealed unsafe class DuckDBV2ColumnDataCollection(_duckdb_v2_column_data_collection* pointer) : DuckDBV2SafeHandle<_duckdb_v2_column_data_collection>(pointer)
{
    protected override DUCKDB_V2_ERROR Destroy(_duckdb_v2_column_data_collection** pointer) => NativeMethodsV2.duckdb_v2_column_data_collection_destroy(pointer);
}

/// <summary>The state of appends to a column data collection; destroyed before the collection.</summary>
internal sealed unsafe class DuckDBV2CollectionAppendState(_duckdb_v2_column_data_collection_append_state* pointer) : DuckDBV2SafeHandle<_duckdb_v2_column_data_collection_append_state>(pointer)
{
    protected override DUCKDB_V2_ERROR Destroy(_duckdb_v2_column_data_collection_append_state** pointer) => NativeMethodsV2.duckdb_v2_column_data_collection_append_state_destroy(pointer);
}

/// <summary>A result that produces Arrow arrays (<c>statement_execute_arrow</c>). Destroying it before its end aborts the statement.</summary>
internal sealed unsafe class DuckDBV2ArrowResultHandle(_duckdb_v2_arrow_result* pointer) : DuckDBV2SafeHandle<_duckdb_v2_arrow_result>(pointer)
{
    protected override DUCKDB_V2_ERROR Destroy(_duckdb_v2_arrow_result** pointer) => NativeMethodsV2.duckdb_v2_arrow_result_destroy(pointer);
}
