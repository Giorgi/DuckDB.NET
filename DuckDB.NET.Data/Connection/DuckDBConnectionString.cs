namespace DuckDB.NET.Data.Connection;

internal class DuckDBConnectionString(string dataSource, string? databasePath, IReadOnlyDictionary<string, string> configuration)
{
    public string DataSource { get; } = dataSource;

    /// <summary>The path DuckDB opens: a file, a named in-memory database (':memory:name'), or null for a private one.</summary>
    public string? DatabasePath { get; } = databasePath;

    public IReadOnlyDictionary<string, string> Configuration { get; } = configuration;
}
