using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using DuckDB.NET.Native.V2;

namespace DuckDB.NET.Data.Connection;

// What the registration of functions (Functions/) does with the exception that a function throws, besides giving
// DuckDB its message: DuckDB.NET keeps it on the native connection that ran the statement
// (DuckDBV2Connection.CallbackErrors), so that the command throws a DuckDBException with it as the InnerException.
// Every native connection registers its slot as DuckDB connection state when it is opened (ConfigureConnection). A
// callback of a function receives the context of the statement, on whichever thread it runs, and finds the slot
// through it, only when the function failed (docs/V2-MIGRATION.md, stages 5 and 6).
internal static class UdfErrors
{
    private static ReadOnlySpan<byte> StateKey => "duckdbnet_callback_exception"u8;

    // Called when a native connection is created, before it runs anything.
    public static unsafe void ConfigureConnection(DuckDBV2Connection connection)
    {
        using var lease = connection.Acquire();

        // The init callback makes its own handle for the state; this one is only for the call.
        var slot = GCHandle.Alloc(connection.CallbackErrors);
        try
        {
            _duckdb_v2_error_info* error = null;
            fixed (byte* key = StateKey)
            {
                NativeMethodsV2.duckdb_v2_connection_get_or_create_state(lease.Pointer, (sbyte*)key, (ulong)StateKey.Length, &InitializeState,
                                                                        (void*)GCHandle.ToIntPtr(slot), null, &error).ThrowIfFailed(ref error);
            }
        }
        finally
        {
            slot.Free();
        }
    }

    // Called when a scalar function, or the bind, the init or a scan of a table function, throws. The context is the
    // one the callback was given.
    public static unsafe void FunctionFailed(_duckdb_v2_context* context, Exception exception)
    {
        // Without a context, or without the state, we still report the error message; only the InnerException is lost.
        if (context == null)
        {
            return;
        }

        try
        {
            bool found;
            void* data = null;
            fixed (byte* key = StateKey)
            {
                if (NativeMethodsV2.duckdb_v2_context_get_state(context, (sbyte*)key, (ulong)StateKey.Length, &found, &data, null) == DUCKDB_V2_ERROR.NONE &&
                    found && data != null && GCHandle.FromIntPtr((IntPtr)data).Target is CallbackExceptionSlot slot)
                {
                    slot.Exception = exception;
                }
            }
        }
        catch
        {
            // An exception must not leave a callback.
        }
    }

    // The state's user data is the slot. DuckDB frees its handle when the connection is destroyed, or right away if
    // the state is not kept.
    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static unsafe void InitializeState(_duckdb_v2_context* context, void* userData, _duckdb_v2_context_state* state, _duckdb_v2_error_info** err)
    {
        try
        {
            var slot = GCHandle.FromIntPtr((IntPtr)userData).Target;
            var data = new duckdb_v2_opaque { ptr = (void*)GCHandle.ToIntPtr(GCHandle.Alloc(slot)), destroy = &FreeHandle };
            if (NativeMethodsV2.duckdb_v2_context_state_set_user_data(state, &data, null) != DUCKDB_V2_ERROR.NONE)
            {
                GCHandle.FromIntPtr((IntPtr)data.ptr).Free();
            }
        }
        catch
        {
            // An exception must not leave a callback; the connection works without the InnerException.
        }
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static unsafe void FreeHandle(void* pointer) => GCHandle.FromIntPtr((IntPtr)pointer).Free();
}
