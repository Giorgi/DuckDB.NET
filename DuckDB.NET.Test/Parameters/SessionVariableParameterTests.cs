using DuckDB.NET.Data.Extensions;

namespace DuckDB.NET.Test.Parameters;

// Since DuckDB 2.0, $name without a bound value is filled from the session variable of that name.
// https://github.com/Giorgi/DuckDB.NET/issues/425
public class SessionVariableParameterTests(DuckDBDatabaseFixture db) : DuckDBTestBase(db)
{
    private DuckDBCommand CreateCommand(string query, bool prepare, params DuckDBParameter[] parameters)
    {
        var command = Connection.CreateCommand();
        command.CommandText = query;
        command.Parameters.AddRange(parameters);

        if (prepare)
        {
            command.Prepare();
        }

        return command;
    }

    [Theory]
    [InlineData("SELECT $session_year", false)]
    [InlineData("SELECT $session_year", true)]
    [InlineData("SELECT $\"session_year\"", false)]
    [InlineData("SELECT $\"session_year\"", true)]
    [InlineData("SELECT max(range)::INTEGER + 1 FROM range($session_year)", false)]
    [InlineData("SELECT max(range)::INTEGER + 1 FROM range($session_year)", true)]
    public void ParameterWithoutAValueIsReadFromTheVariable(string query, bool prepare)
    {
        Connection.ExecuteNonQuery("SET VARIABLE session_year = 2026");

        using var command = CreateCommand(query, prepare);

        command.ExecuteScalar().Should().Be(2026);

        command.UseStreamingMode = true;
        command.ExecuteScalar().Should().Be(2026);
    }

    [Fact]
    public void VariableSetEarlierInTheSameCommand()
    {
        using var command = CreateCommand("SET VARIABLE session_same_text = 42; SELECT $session_same_text", false);

        command.ExecuteScalar().Should().Be(42);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ExecuteNonQueryReadsTheVariable(bool prepare)
    {
        Connection.ExecuteNonQuery("CREATE OR REPLACE TABLE session_variable_rows (id INTEGER)");
        Connection.ExecuteNonQuery("SET VARIABLE session_id = 7");

        using var command = CreateCommand("INSERT INTO session_variable_rows VALUES ($session_id)", prepare);

        command.ExecuteNonQuery().Should().Be(1);
        Connection.Query<int>("SELECT id FROM session_variable_rows").Should().Equal(7);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void NamedValueAndVariableInOneStatement(bool prepare)
    {
        Connection.ExecuteNonQuery("SET VARIABLE session_first = 1");

        using var command = CreateCommand("SELECT $session_first * 10 + $second", prepare, new DuckDBParameter("second", 2));

        command.ExecuteScalar().Should().Be(12);
    }

    // The value given to the command wins, and the variable is read again on each execution, with its current type.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void EachExecutionTakesTheGivenValueOrTheCurrentVariable(bool prepare)
    {
        Connection.ExecuteNonQuery("SET VARIABLE session_changing = 1");

        using var command = CreateCommand("SELECT $session_changing", prepare);
        command.ExecuteScalar().Should().Be(1);

        Connection.ExecuteNonQuery("SET VARIABLE session_changing = 'text'");
        command.ExecuteScalar().Should().Be("text");

        command.Parameters.Add(new DuckDBParameter("session_changing", 1.5));
        command.ExecuteScalar().Should().Be(1.5);

        command.Parameters.Clear();
        command.ExecuteScalar().Should().Be("text");

        Connection.ExecuteNonQuery("RESET VARIABLE session_changing");
        command.Invoking(c => c.ExecuteScalar()).Should().Throw<DuckDBException>().WithMessage("*not provided*session_changing*");
    }

    [Theory]
    [InlineData("SELECT $session_undefined", "session_undefined", false)]
    [InlineData("SELECT $session_undefined", "session_undefined", true)]
    [InlineData("SELECT ?::INTEGER, ?::INTEGER", "2", false)]
    [InlineData("SELECT ?::INTEGER, ?::INTEGER", "2", true)]
    public void DuckDBReportsAParameterWithNeitherAValueNorAVariable(string query, string missing, bool prepare)
    {
        using var command = CreateCommand(query, prepare);

        if (missing == "2")
        {
            command.Parameters.Add(new DuckDBParameter(1));
        }

        command.Invoking(c => c.ExecuteScalar()).Should().Throw<DuckDBException>().WithMessage($"*not provided*: {missing}");
    }
}
