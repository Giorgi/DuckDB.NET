using System.Runtime.CompilerServices;
using DuckDB.NET.Data.Extensions;
using DuckDB.NET.Test.Helpers;

namespace DuckDB.NET.Test;

public class ReplacementScanTests(DuckDBDatabaseFixture db) : DuckDBTestBase(db)
{
    // A replacement scan cannot be removed, so a test gets a database of its own instead of the fixture's.
    private static DuckDBConnection OpenConnection()
    {
        var connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();
        return connection;
    }

    [Fact]
    public void RegisterReplacementScanRequiresAnOpenConnection()
    {
        using var connection = new DuckDBConnection("DataSource=:memory:");

        var act = () => connection.RegisterReplacementScan(_ => null);

        act.Should().Throw<InvalidOperationException>().WithMessage("*requires an open connection*");
    }

    [Fact]
    public void ReplacementScanCallsARegisteredTableFunctionWithTheTableName()
    {
        using var connection = OpenConnection();
        connection.RegisterTableFunction<string>("words", parameters =>
            new TableFunction([new("word", typeof(string))], parameters[0].GetValue<string>().Split('_')),
            (item, writers, rowIndex) => writers[0].WriteValue((string)item, rowIndex));

        connection.RegisterReplacementScan(table => new TableFunctionCall("words", [table]));

        connection.Query<string>("SELECT * FROM one_two").Should().BeEquivalentTo("one", "two");
    }

    [Fact]
    public void ReplacementScanCallsABuiltInTableFunctionWithSeveralParameters()
    {
        using var connection = OpenConnection();
        connection.RegisterReplacementScan(table => long.TryParse(table, out var count) ? new TableFunctionCall("range", [count, count + 3]) : null);

        connection.Query<long>("SELECT * FROM \"5\"").Should().BeEquivalentTo([5L, 6L, 7L]);
    }

    [Fact]
    public void ReplacementScanPassesArgumentsOfSeveralTypes()
    {
        using var connection = OpenConnection();
        var moment = new DateTime(2024, 11, 6, 12, 30, 0);
        var key = Guid.NewGuid();

        connection.RegisterTableFunction("record",
            (DateTime at, Guid id, decimal amount, string name) => new[] { new { at, id, amount, name } },
            r => new { r.at, r.id, r.amount, r.name });

        connection.RegisterReplacementScan(_ => new TableFunctionCall("record", [moment, key, 12.5m, null]));

        connection.Query<(DateTime, Guid, decimal, string)>("SELECT * FROM any_table").Should().ContainSingle().Which.Should().Be((moment, key, 12.5m, (string)null));
    }

    [Theory]
    [InlineData("SELECT * FROM \"MixedCase\"", "MixedCase")]
    [InlineData("SELECT * FROM MixedCase", "MixedCase")]
    [InlineData("SELECT * FROM main.demo", "demo")]
    [InlineData("SELECT * FROM memory.main.demo", "demo")]
    public void ReplacementScanGetsTheTableNameWithoutItsSchema(string query, string expectedName)
    {
        using var connection = OpenConnection();
        string name = null;
        connection.RegisterReplacementScan(table =>
        {
            name = table;
            return null;
        });

        var act = () => connection.Query<int>(query);

        act.Should().Throw<DuckDBException>();
        name.Should().Be(expectedName);
    }

    [Fact]
    public void ReplacementScanThatReturnsNullLeavesTheTableMissing()
    {
        using var connection = OpenConnection();
        connection.RegisterReplacementScan(_ => null);

        var act = () => connection.Query<int>("SELECT * FROM missing_table");

        act.Should().Throw<DuckDBException>().WithMessage("*Table with name missing_table does not exist*");
    }

    [Fact]
    public void ExceptionOfAReplacementScanFailsTheQueryWithItsMessage()
    {
        using var connection = OpenConnection();
        connection.RegisterReplacementScan(_ => throw new InvalidOperationException("custom replacement scan error"));

        var act = () => connection.Query<int>("SELECT * FROM missing_table");

        act.Should().Throw<DuckDBException>().WithMessage("*Error in replacement scan: custom replacement scan error*");
    }

    [Fact]
    public void ExceptionOfAReplacementScanIsTheInnerExceptionOfTheFailedQuery()
    {
        using var connection = OpenConnection();
        var thrown = new InvalidOperationException("custom replacement scan error");
        connection.RegisterReplacementScan(_ => throw thrown);

        var act = () => connection.Query<int>("SELECT * FROM missing_table");

        act.Should().Throw<DuckDBException>().Which.InnerException.Should().BeSameAs(thrown);
    }

    [Fact]
    public void ExceptionOfAReplacementScanWithoutAMessageFailsTheQueryWithItsType()
    {
        using var connection = OpenConnection();
        connection.RegisterReplacementScan(_ => throw new InvalidOperationException(""));

        var act = () => connection.Query<int>("SELECT * FROM missing_table");

        act.Should().Throw<DuckDBException>().WithMessage("*Error in replacement scan: System.InvalidOperationException*");
    }

    [Fact]
    public void ExceptionWithoutAMessageAfterArgumentsWereAddedFailsTheQuery()
    {
        using var connection = OpenConnection();
        // The second argument throws when DuckDB.NET converts it, after the first one was added to the call.
        connection.RegisterReplacementScan(_ => new TableFunctionCall("range", [3L, new ArgumentWithoutAMessage()]));

        var act = () => connection.Query<long>("SELECT * FROM missing_table");

        act.Should().Throw<DuckDBException>().WithMessage("*Error in replacement scan: System.Exception*");
    }

    private class ArgumentWithoutAMessage
    {
        public override string ToString() => throw new Exception("");
    }

    [Fact]
    public void ReplacementScanIsNotUsedForATableThatExists()
    {
        using var connection = OpenConnection();
        var calls = 0;
        connection.ExecuteNonQuery("CREATE TABLE demo(i INTEGER); INSERT INTO demo VALUES (1), (2);");
        connection.RegisterReplacementScan(_ =>
        {
            calls++;
            return new TableFunctionCall("range", [10L]);
        });

        connection.Query<int>("SELECT i FROM demo ORDER BY rowid").Should().BeEquivalentTo([1, 2]);
        calls.Should().Be(0);
    }

    [Fact]
    public void ReplacementScanBelongsToTheDatabase()
    {
        using var file = DisposableFile.GenerateInTemp("db");
        using var first = new DuckDBConnection(file.ConnectionString);
        using var second = new DuckDBConnection(file.ConnectionString);
        first.Open();
        second.Open();

        first.RegisterReplacementScan(_ => new TableFunctionCall("range", [2L]));

        // Another connection to the same database uses it, also after the connection that registered it is closed.
        second.Query<long>("SELECT * FROM any_table").Should().BeEquivalentTo([0L, 1L]);

        first.Close();
        second.Query<long>("SELECT * FROM any_table").Should().BeEquivalentTo([0L, 1L]);

        // Closing the last connection closes the database, and the replacement scan with it.
        second.Close();
        second.Open();

        var act = () => second.Query<long>("SELECT * FROM any_table");

        act.Should().Throw<DuckDBException>().WithMessage("*Table with name any_table does not exist*");
    }

    [Fact]
    public void ReplacementScanCallbackIsReleasedWhenTheDatabaseIsClosed()
    {
        var (connection, callbackReference) = RegisterCallback();

        using (connection)
        {
            GC.Collect();
            callbackReference.IsAlive.Should().BeTrue("an open database keeps its replacement scans");
        }

        GC.Collect();
        callbackReference.IsAlive.Should().BeFalse("a closed database releases its replacement scans");
    }

    // The callback captures a variable, so the compiler makes a new delegate for it instead of caching one. The
    // method has returned when its caller checks, so the database is the only one left that can keep the delegate.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (DuckDBConnection Connection, WeakReference CallbackReference) RegisterCallback()
    {
        var size = 2L;
        var callback = (Func<string, TableFunctionCall>)(_ => new TableFunctionCall("range", [size]));

        var connection = OpenConnection();
        connection.RegisterReplacementScan(callback);

        return (connection, new WeakReference(callback));
    }
}
