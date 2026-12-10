namespace DuckDB.NET.Native;

public partial class NativeMethods
{
    public static partial class ReplacementScan
    {
        // Maybe [SuppressGCTransition]: new scan data + vector push — small allocation
        [LibraryImport(DuckDbLibrary, EntryPoint = "duckdb_add_replacement_scan")]
        [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
        public static unsafe partial void DuckDBAddReplacementScan(DuckDBDatabase database, delegate* unmanaged[Cdecl]<IntPtr, IntPtr, IntPtr, void> replacement, IntPtr extraData, delegate* unmanaged[Cdecl]<IntPtr, void> deleteCallback);

        // Maybe [SuppressGCTransition]: strdup of function name — one small allocation
        [LibraryImport(DuckDbLibrary, EntryPoint = "duckdb_replacement_scan_set_function_name", StringMarshalling = StringMarshalling.Utf8)]
        [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
        public static partial void DuckDBReplacementScanSetFunctionName(IntPtr info, string functionName);

        // Maybe [SuppressGCTransition]: new Value copy — one small allocation
        [LibraryImport(DuckDbLibrary, EntryPoint = "duckdb_replacement_scan_add_parameter")]
        [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
        public static partial void DuckDBReplacementScanAddParameter(IntPtr info, DuckDBValue parameter);

        // Maybe [SuppressGCTransition]: strdup error string — one small allocation
        [LibraryImport(DuckDbLibrary, EntryPoint = "duckdb_replacement_scan_set_error", StringMarshalling = StringMarshalling.Utf8)]
        [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
        public static partial void DuckDBReplacementScanSetError(IntPtr info, string error);
    }
}
