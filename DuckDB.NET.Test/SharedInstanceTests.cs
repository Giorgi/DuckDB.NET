using DuckDB.NET.Data.Extensions;
using DuckDB.NET.Test.Helpers;
using System.Runtime.InteropServices;

namespace DuckDB.NET.Test;

// DuckDB's instance cache shares the databases: one per file, as DuckDB resolves its path, and one per named in-memory
// database.
public class SharedInstanceTests
{
    [Fact]
    public void TwoSpellingsOfOneFileShareTheDatabase()
    {
        using var file = DisposableFile.GenerateInTemp("db");
        var directory = Path.GetDirectoryName(file.FileName)!;
        var name = Path.GetFileName(file.FileName);

        using var first = Open(file.ConnectionString);
        first.ExecuteNonQuery("CREATE TABLE t AS SELECT 7 AS v");

        using var withDot = Open($"DataSource={Path.Combine(directory, ".", name)}");
        Scalar(withDot, "SELECT v FROM t").Should().Be(7);

        // GenerateInTemp puts the file in the current directory.
        using var relative = Open($"DataSource={name}");
        Scalar(relative, "SELECT v FROM t").Should().Be(7);
    }

    [Fact]
    public void FileNamesThatDifferInLetterCaseAreTwoFilesOnLinux()
    {
        using var file = DisposableFile.GenerateInTemp("db");
        using var upperFile = new DisposableFile(Path.Combine(Path.GetDirectoryName(file.FileName)!, Path.GetFileName(file.FileName).ToUpperInvariant()));

        using var lower = Open(file.ConnectionString);
        lower.ExecuteNonQuery("CREATE TABLE t AS SELECT 7 AS v");

        using var upper = Open(upperFile.ConnectionString);
        var tables = Scalar(upper, "SELECT count(*) FROM duckdb_tables()");

        tables.Should().Be(RuntimeInformation.IsOSPlatform(OSPlatform.Linux) ? 0L : 1L);
    }

    [Theory]
    [InlineData("threads=3", "threads=4")]
    [InlineData("threads=3", "memory_limit=1GB")]
    [InlineData("", "ACCESS_MODE=READ_ONLY")]
    public void AFileOpenWithOtherOptionsIsRefused(string options, string otherOptions)
    {
        using var file = DisposableFile.GenerateInTemp("db");
        using var first = Open($"{file.ConnectionString};{options}");

        using var refused = new DuckDBConnection($"{file.ConnectionString};{otherOptions}");
        refused.Invoking(c => c.Open()).Should().Throw<DuckDBException>().WithMessage("*different configuration*");
        refused.State.Should().Be(ConnectionState.Closed);
    }

    [Fact]
    public void AFileRefusedForItsOptionsOpensAfterTheOtherConnectionCloses()
    {
        using var file = DisposableFile.GenerateInTemp("db");
        using var connection = new DuckDBConnection($"{file.ConnectionString};threads=4");

        using (Open($"{file.ConnectionString};threads=3"))
        {
            connection.Invoking(c => c.Open()).Should().Throw<DuckDBException>();
        }

        connection.Open();
        Scalar(connection, "SELECT current_setting('threads')").Should().Be(4L);
    }

    [Fact]
    public void TheSameOptionsInAnotherOrderAndLetterCaseShareTheDatabase()
    {
        using var file = DisposableFile.GenerateInTemp("db");

        using var first = Open($"{file.ConnectionString};threads=3;memory_limit=1GB");
        first.ExecuteNonQuery("CREATE TABLE t AS SELECT 7 AS v");

        using var second = Open($"{file.ConnectionString};MEMORY_LIMIT=1GB;Threads=3");
        Scalar(second, "SELECT v FROM t").Should().Be(7);
    }

    [Fact]
    public void ASettingChangedWithSqlDoesNotKeepOtherConnectionsOut()
    {
        using var file = DisposableFile.GenerateInTemp("db");

        using var first = Open($"{file.ConnectionString};threads=3");
        first.ExecuteNonQuery("SET threads = 2");
        first.ExecuteNonQuery("SET memory_limit = '1GB'");

        using var second = Open($"{file.ConnectionString};threads=3");
        Scalar(second, "SELECT current_setting('threads')").Should().Be(2L);
    }

    [Fact]
    public void ADatabaseThatAResultStillUsesIsSharedAfterItsLastConnectionCloses()
    {
        using var file = DisposableFile.GenerateInTemp("db");

        var first = Open(file.ConnectionString);
        first.ExecuteNonQuery("CREATE TABLE t AS SELECT range AS v FROM range(1000000)");

        using var command = first.CreateCommand();
        command.CommandText = "SELECT v FROM t";
        command.UseStreamingMode = true;

        using (var reader = command.ExecuteReader())
        {
            reader.Read().Should().BeTrue();
            first.Close();

            using var second = Open(file.ConnectionString);
            second.ExecuteNonQuery("CREATE TABLE written AS SELECT 7 AS v");
        }

        using var third = Open(file.ConnectionString);
        Scalar(third, "SELECT v FROM written").Should().Be(7);
        Scalar(third, "SELECT count(*) FROM t").Should().Be(1000000L);
    }

    [Fact]
    public void AClosedFileIsReleased()
    {
        using var file = DisposableFile.GenerateInTemp("db");

        using (var connection = Open(file.ConnectionString))
        {
            connection.ExecuteNonQuery("CREATE TABLE t AS SELECT 7 AS v");
        }

        using (var connection = Open(file.ConnectionString))
        {
            Scalar(connection, "SELECT v FROM t").Should().Be(7);
        }

        File.Delete(file.FileName);
        File.Exists(file.FileName).Should().BeFalse();
    }

    [Fact]
    public void AFailedOpenDoesNotBlockTheNextOne()
    {
        using var file = DisposableFile.GenerateInTemp("db");
        File.WriteAllText(file.FileName, new string('x', 10000));

        using var connection = new DuckDBConnection(file.ConnectionString);
        connection.Invoking(c => c.Open()).Should().Throw<DuckDBException>();

        File.Delete(file.FileName);

        connection.Open();
        Scalar(connection, "SELECT 7").Should().Be(7);
    }

    [Fact]
    public void ANamedInMemoryDatabaseIsSharedByName()
    {
        var name = $":memory:shared_{Guid.NewGuid():N}";

        using var first = Open($"DataSource={name}");
        first.ExecuteNonQuery("CREATE TABLE t AS SELECT 7 AS v");

        // The prefix is recognized in any letter case.
        using var second = Open($"DataSource={name.Replace(":memory:", ":Memory:")}");
        Scalar(second, "SELECT v FROM t").Should().Be(7);

        using var other = Open($"DataSource=:memory:other_{Guid.NewGuid():N}");
        other.Invoking(c => Scalar(c, "SELECT v FROM t")).Should().Throw<DuckDBException>().WithMessage("*t does not exist*");
    }

    [Fact]
    public void ANamedInMemoryDatabaseIsGoneAfterItsLastConnection()
    {
        var connectionString = $"DataSource=:memory:gone_{Guid.NewGuid():N}";

        using (var connection = Open(connectionString))
        {
            connection.ExecuteNonQuery("CREATE TABLE t AS SELECT 7 AS v");
        }

        using var again = Open(connectionString);
        again.Invoking(c => Scalar(c, "SELECT v FROM t")).Should().Throw<DuckDBException>().WithMessage("*t does not exist*");
    }

    [Fact]
    public void TheSharedInMemoryFormIsMatchedInAnyLetterCase()
    {
        // The shared in-memory database is the whole test run's, and MultipleInMemoryConnectionsSharedDatabases
        // counts its tables while other classes run, so this test creates a macro of its own instead of a table.
        var macro = $"m_{Guid.NewGuid():N}";

        using var lower = Open("DataSource=:memory:?cache=shared");
        lower.ExecuteNonQuery($"CREATE MACRO {macro}() AS 7");

        using var upper = Open("DataSource=:MEMORY:?CACHE=SHARED");
        Scalar(upper, $"SELECT {macro}()").Should().Be(7);

        lower.ExecuteNonQuery($"DROP MACRO {macro}");
    }

    [Fact]
    public void AReplacementScanOutlivesTheConnectionThatRegisteredIt()
    {
        using var file = DisposableFile.GenerateInTemp("db");

        using var first = Open(file.ConnectionString);
        using var second = Open(file.ConnectionString);

        first.RegisterReplacementScan(name => name == "replaced" ? new TableFunctionCall("range", [5L]) : null);
        first.Close();

        Scalar(second, "SELECT count(*) FROM replaced").Should().Be(5L);
    }

    private static DuckDBConnection Open(string connectionString)
    {
        var connection = new DuckDBConnection(connectionString);
        connection.Open();
        return connection;
    }

    private static object Scalar(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        return command.ExecuteScalar();
    }
}
