namespace DuckDB.NET.Data.Connection;

/// <summary>
/// The native objects of an open <see cref="DuckDBConnection"/>: its own handle to the database, and its connection.
/// </summary>
internal class ConnectionReference(string dataSource, DuckDBDatabase database, DuckDBNativeConnection nativeConnection)
{
    public DuckDBDatabase Database { get; } = database;
    public DuckDBNativeConnection NativeConnection { get; } = nativeConnection;

    public override string ToString() => dataSource;
}
