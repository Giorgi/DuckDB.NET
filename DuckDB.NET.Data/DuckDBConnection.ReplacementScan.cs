using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using DuckDB.NET.Data.Connection;
using DuckDB.NET.Data.Execution;
using DuckDB.NET.Data.Extensions;
using DuckDB.NET.Data.Functions;
using DuckDB.NET.Data.PreparedStatement;
using DuckDB.NET.Native.V2;

namespace DuckDB.NET.Data;

/// <summary>
/// A call to a table function that a replacement scan puts in the place of a table that does not exist.
/// </summary>
/// <param name="FunctionName">
/// The name of the table function: <c>range</c>, for example, or one registered with <c>RegisterTableFunction</c>.
/// </param>
/// <param name="Parameters">
/// The arguments of the call. Each one goes to DuckDB as a value of its own type, or as text when its type has no
/// DuckDB type, so give the function arguments of the types it declares.
/// </param>
public record TableFunctionCall(string FunctionName, IReadOnlyList<object?> Parameters);

partial class DuckDBConnection
{
    /// <summary>
    /// Registers a replacement scan: a callback that DuckDB calls when a query reads a table that does not exist in
    /// the catalog. When the callback returns a call to a table function, DuckDB reads the table from that function.
    /// </summary>
    /// <param name="callback">
    /// Gets the name of the table, without its schema and catalog (<c>demo</c> for <c>main.demo</c>). It returns
    /// the call that replaces the table, or <see langword="null"/> to leave the table missing.
    /// </param>
    /// <remarks>
    /// <para>
    /// The replacement scan belongs to the database, not to this connection. Every connection in the process that
    /// opens the same file, or the same shared in-memory database, gets that database, so all of them use the scan
    /// until the database is closed. It cannot be removed, and every call adds one, so registering a scan on each
    /// connection that opens makes them pile up. Register it before other connections run queries: DuckDB does not
    /// make registering safe while another connection binds a query.
    /// </para>
    /// <para>
    /// An exception that the callback throws fails the query with a <see cref="DuckDBException"/> that carries its
    /// message, and has the exception as its <see cref="Exception.InnerException"/>.
    /// </para>
    /// <para>
    /// DuckDB calls the callback while it binds the query, so the callback must not run a statement on the same
    /// connection: the statement waits for the query, and the query for the callback.
    /// </para>
    /// <para>
    /// Queries that run at the same time call the callback at the same time, so it must be safe for that.
    /// </para>
    /// </remarks>
    public unsafe void RegisterReplacementScan(Func<string, TableFunctionCall?> callback)
    {
        EnsureConnectionOpen();

        // The scan is registered on the instance, which every connection to the database shares, and lives until the
        // instance is destroyed: when the last connection to the database is closed.
        using var instanceLease = connectionReference!.Instance.Acquire();
        _duckdb_v2_error_info* error = null;

        _duckdb_v2_factory* factory;
        NativeMethodsV2.duckdb_v2_instance_get_factory(instanceLease.Pointer, &factory, &error).ThrowIfFailed(ref error);

        _duckdb_v2_replacement_scan* scan = null;
        try
        {
            NativeMethodsV2.duckdb_v2_replacement_scan_create(factory, &scan, &error).ThrowIfFailed(ref error);
            NativeMethodsV2.duckdb_v2_replacement_scan_set_callback(scan, &ReplacementScan, &error).ThrowIfFailed(ref error);

            // From here DuckDB owns the callback, and frees its handle with the scan.
            var userData = new duckdb_v2_opaque { ptr = (void*)GCHandle.ToIntPtr(GCHandle.Alloc(callback)), destroy = &DestroyCallback };
            var userDataCode = NativeMethodsV2.duckdb_v2_replacement_scan_set_user_data(scan, &userData, &error);
            if (userDataCode != DUCKDB_V2_ERROR.NONE)
            {
                ((IntPtr)userData.ptr).FreeHandle();
                userDataCode.ThrowIfFailed(ref error);
            }

            NativeMethodsV2.duckdb_v2_instance_register_replacement_scan(instanceLease.Pointer, scan, &error).ThrowIfFailed(ref error);
        }
        finally
        {
            // The registered scan is not affected.
            NativeMethodsV2.duckdb_v2_replacement_scan_destroy(&scan);
        }
    }

    // A V1 replacement scan reported its error as "Error in replacement scan: ...", and V2 reports the text as it is
    // given, so the prefix is kept here.
    private const string ErrorPrefix = "Error in replacement scan: ";

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static unsafe void ReplacementScan(_duckdb_v2_replacement_scan_info* info, _duckdb_v2_context* context, _duckdb_v2_error_info** err)
    {
        try
        {
            _duckdb_v2_error_info* error = null;
            void* callbackHandle;
            NativeMethodsV2.duckdb_v2_replacement_scan_get_user_data(info, &callbackHandle, &error).ThrowIfFailed(ref error);

            var callback = (Func<string, TableFunctionCall?>)GCHandle.FromIntPtr((IntPtr)callbackHandle).Target!;
            var call = callback(GetTableName(info));

            if (call is null)
            {
                // Returning without a claim declines the name.
                return;
            }

            SetFunctionName(info, call.FunctionName);

            _duckdb_v2_factory* factory;
            NativeMethodsV2.duckdb_v2_context_get_factory(context, &factory, &error).ThrowIfFailed(ref error);

            foreach (var parameter in call.Parameters)
            {
                // DuckDB copies the value.
                using var value = ToValue((IntPtr)factory, parameter);
                NativeMethodsV2.duckdb_v2_replacement_scan_add_argument(info, (_duckdb_v2_value*)value.DangerousGetHandle(), &error).ThrowIfFailed(ref error);
            }
        }
        catch (Exception ex)
        {
            // Nothing in DuckDB catches a managed exception: it would end the process. An exception without a message
            // is reported by its type. The connection whose query failed gets the exception as its InnerException.
            UdfErrors.FunctionFailed(context, ex);
            var message = string.IsNullOrEmpty(ex.Message) ? ex.GetType().FullName! : ex.Message;
            ScalarFunctionRegistration.SetError(*err, ErrorPrefix + message);
        }
    }

    // The name as written in the query has its catalog and schema before it; the callback gets the last part.
    private static unsafe string GetTableName(_duckdb_v2_replacement_scan_info* info)
    {
        _duckdb_v2_error_info* error = null;
        _duckdb_v2_qname* name = null;
        try
        {
            NativeMethodsV2.duckdb_v2_replacement_scan_get_name(info, &name, &error).ThrowIfFailed(ref error);

            ulong count;
            NativeMethodsV2.duckdb_v2_qname_get_part_count(name, &count, &error).ThrowIfFailed(ref error);

            sbyte* part;
            ulong length;
            NativeMethodsV2.duckdb_v2_qname_get_part(name, count - 1, &part, &length, &error).ThrowIfFailed(ref error);

            return Encoding.UTF8.GetString((byte*)part, checked((int)length));
        }
        finally
        {
            NativeMethodsV2.duckdb_v2_qname_destroy(&name);
        }
    }

    private static unsafe void SetFunctionName(_duckdb_v2_replacement_scan_info* info, string functionName)
    {
        _duckdb_v2_error_info* error = null;
        _duckdb_v2_qname* name = null;
        try
        {
            using var text = DuckDBV2Utf8.FromManaged(functionName);
            fixed (byte* pointer = text.Bytes)
            {
                var part = (sbyte*)pointer;
                var length = (ulong)text.Length;
                NativeMethodsV2.duckdb_v2_qname_create(&part, &length, 1, &name, &error).ThrowIfFailed(ref error);
            }

            NativeMethodsV2.duckdb_v2_replacement_scan_set_function_name(info, name, &error).ThrowIfFailed(ref error);
        }
        finally
        {
            NativeMethodsV2.duckdb_v2_qname_destroy(&name);
        }
    }

    // The argument goes as a value of its own type, or as text when its type has none, like a parameter whose type
    // DuckDB cannot tell.
    private static DuckDBV2Value ToValue(IntPtr factory, object? parameter) => parameter.ToDuckDBValue(factory, IntPtr.Zero, DuckDBType.Invalid, DbType.Object);

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static unsafe void DestroyCallback(void* callbackHandle) => ((IntPtr)callbackHandle).FreeHandle();
}
