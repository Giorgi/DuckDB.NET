namespace DuckDB.NET.Native;

public partial class NativeMethods
{
    //https://duckdb.org/docs/stable/clients/c/connect
    public static partial class Startup
    {
        [LibraryImport(DuckDbLibrary, EntryPoint = "duckdb_open", StringMarshalling = StringMarshalling.Utf8)]
        [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
        public static partial DuckDBState DuckDBOpen(string? path, out DuckDBDatabase database);

        [LibraryImport(DuckDbLibrary, EntryPoint = "duckdb_open_ext", StringMarshalling = StringMarshalling.Utf8)]
        [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
        public static partial DuckDBState DuckDBOpen(string? path, out DuckDBDatabase database, DuckDBConfig config, [MarshalUsing(typeof(DuckDBCallerOwnedStringMarshaller))] out string error);

        [LibraryImport(DuckDbLibrary, EntryPoint = "duckdb_create_instance_cache")]
        [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
        public static partial DuckDBInstanceCache DuckDBCreateInstanceCache();

        [LibraryImport(DuckDbLibrary, EntryPoint = "duckdb_get_or_create_from_cache", StringMarshalling = StringMarshalling.Utf8)]
        [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
        public static partial DuckDBState DuckDBGetOrCreateFromCache(DuckDBInstanceCache instanceCache, string? path, out DuckDBDatabase database, DuckDBConfig config, [MarshalUsing(typeof(DuckDBCallerOwnedStringMarshaller))] out string error);

        [LibraryImport(DuckDbLibrary, EntryPoint = "duckdb_destroy_instance_cache")]
        [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
        public static partial void DuckDBDestroyInstanceCache(ref IntPtr instanceCache);

        [LibraryImport(DuckDbLibrary, EntryPoint = "duckdb_close")]
        [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
        public static partial void DuckDBClose(ref IntPtr database);

        [LibraryImport(DuckDbLibrary, EntryPoint = "duckdb_connect")]
        [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
        public static partial DuckDBState DuckDBConnect(DuckDBDatabase database, out DuckDBNativeConnection connection);

        // Maybe [SuppressGCTransition]: likely sets an atomic flag, but may signal across threads
        [LibraryImport(DuckDbLibrary, EntryPoint = "duckdb_interrupt")]
        [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
        public static partial void DuckDBInterrupt(DuckDBNativeConnection connection);

        // Maybe [SuppressGCTransition]: reads 3 atomic fields from shared context, no locks but uses concurrency primitives
        [LibraryImport(DuckDbLibrary, EntryPoint = "duckdb_query_progress")]
        [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
        public static partial DuckDBQueryProgress DuckDBQueryProgress(DuckDBNativeConnection connection);

        [LibraryImport(DuckDbLibrary, EntryPoint = "duckdb_disconnect")]
        [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
        public static partial void DuckDBDisconnect(ref IntPtr connection);

        [LibraryImport(DuckDbLibrary, EntryPoint = "duckdb_connection_get_client_context")]
        [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
        public static partial void DuckDBConnectionGetClientContext(DuckDBNativeConnection connection, out DuckDBClientContext outContext);

        [SuppressGCTransition]
        [LibraryImport(DuckDbLibrary, EntryPoint = "duckdb_client_context_get_connection_id")]
        [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
        public static partial ulong DuckDBClientContextGetConnectionId(DuckDBClientContext context);

        [LibraryImport(DuckDbLibrary, EntryPoint = "duckdb_destroy_client_context")]
        [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
        public static partial void DuckDBDestroyClientContext(ref IntPtr context);

        [SuppressGCTransition]
        [LibraryImport(DuckDbLibrary, EntryPoint = "duckdb_library_version")]
        [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
        [return: MarshalUsing(typeof(DuckDBOwnedStringMarshaller))]
        public static partial string DuckDBLibraryVersion();
    }
}
