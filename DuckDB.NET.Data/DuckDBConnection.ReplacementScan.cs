using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.InteropServices.Marshalling;
using DuckDB.NET.Data.Extensions;
using DuckDB.NET.Data.PreparedStatement;
using DuckDB.NET.Native;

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
    /// connection that opens makes them pile up.
    /// </para>
    /// <para>
    /// An exception that the callback throws fails the query with a <see cref="DuckDBException"/> that carries its
    /// message.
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

        // An open connection holds a reference to the database, which is closed only when the last one is returned.
        var database = connectionReference!.FileReferenceCounter.Database!;

        // DuckDB keeps the callback until the database is closed, and calls the delete callback then.
        NativeMethods.ReplacementScan.DuckDBAddReplacementScan(database, &ReplacementScan, callback.ToHandle(), &DestroyCallback);
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static unsafe void ReplacementScan(IntPtr info, IntPtr tableName, IntPtr callbackHandle)
    {
        try
        {
            var callback = (Func<string, TableFunctionCall?>)GCHandle.FromIntPtr(callbackHandle).Target!;
            var call = callback(Utf8StringMarshaller.ConvertToManaged((byte*)tableName)!);

            if (call is null)
            {
                // Without a function name DuckDB goes on as it would without a replacement scan.
                return;
            }

            NativeMethods.ReplacementScan.DuckDBReplacementScanSetFunctionName(info, call.FunctionName);

            foreach (var parameter in call.Parameters)
            {
                // DuckDB copies the value.
                using var value = ToValue(parameter);
                NativeMethods.ReplacementScan.DuckDBReplacementScanAddParameter(info, value);
            }
        }
        catch (Exception ex)
        {
            // Nothing in DuckDB catches a managed exception: it would end the process. DuckDB only reports an error
            // that is not empty, so an exception without a message is reported by its type.
            var message = string.IsNullOrEmpty(ex.Message) ? ex.GetType().FullName! : ex.Message;
            NativeMethods.ReplacementScan.DuckDBReplacementScanSetError(info, message);
        }
    }

    // The argument goes as a value of its own type, or as text when its type has none, like a parameter whose type
    // DuckDB cannot tell. The logical type is not read without one.
    private static DuckDBValue ToValue(object? parameter) => parameter.ToDuckDBValue(null!, DuckDBType.Invalid, DbType.Object);

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static void DestroyCallback(IntPtr callbackHandle) => callbackHandle.FreeHandle();
}
