namespace DuckDB.NET.Data.Connection;

/// <summary>
/// Opens and closes the native connections of <see cref="DuckDBConnection"/>s.
/// </summary>
/// <remarks>
/// DuckDB's instance cache shares the databases: one per file, as DuckDB resolves its path, and one per named in-memory
/// database. It waits for a database that is closing before it opens the file again, and refuses a database that is
/// open with other options. Every open gets a database handle of its own, which is closed with its connection; DuckDB
/// closes the database once no handle, connection, statement or result uses it.
/// </remarks>
internal class ConnectionManager
{
    public static readonly ConnectionManager Default = new();

    // One for the process, never destroyed: two caches would open one file twice.
    private static readonly DuckDBInstanceCache InstanceCache = NativeMethods.Startup.DuckDBCreateInstanceCache();

    internal ConnectionReference GetConnectionReference(DuckDBConnectionString connectionString)
    {
        var database = OpenDatabase(connectionString);

        if (!NativeMethods.Startup.DuckDBConnect(database, out var nativeConnection).IsSuccess())
        {
            database.Dispose();
            throw new DuckDBException("DuckDBConnect failed");
        }

        return new ConnectionReference(connectionString.DataSource, database, nativeConnection);
    }

    internal void ReturnConnectionReference(ConnectionReference connectionReference)
    {
        connectionReference.NativeConnection.Dispose();
        connectionReference.Database.Dispose();
    }

    private static DuckDBDatabase OpenDatabase(DuckDBConnectionString connectionString)
    {
        NativeMethods.Configuration.DuckDBCreateConfig(out var config);

        using (config)
        {
            foreach (var (option, value) in connectionString.Configuration)
            {
                var state = NativeMethods.Configuration.DuckDBSetConfig(config, option, value);

                if (!state.IsSuccess())
                {
                    throw new DuckDBException($"Error setting '{option}' to '{value}'");
                }
            }

            var resultOpen = NativeMethods.Startup.DuckDBGetOrCreateFromCache(InstanceCache, connectionString.DatabasePath, out var database, config, out var error);

            if (!resultOpen.IsSuccess())
            {
                throw new DuckDBException($"DuckDBOpen failed: {error}");
            }

            return database;
        }
    }
}
