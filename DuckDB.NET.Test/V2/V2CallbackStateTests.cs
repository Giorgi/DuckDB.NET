using System.Runtime.CompilerServices;

namespace DuckDB.NET.Test.V2;

// The exception of a C# function reaches its command through DuckDB connection state: every native connection
// registers a slot when it is opened, and a failing callback finds it through the context it was given (UdfErrors).
public class V2CallbackStateTests
{
    [Fact]
    public void ConnectionsThatFailAtTheSameTimeEachGetTheirOwnException()
    {
        var dataSource = $"DataSource=:memory:callback_state_{Guid.NewGuid():N}";
        using var first = Open(dataSource);
        using var second = Open(dataSource);
        first.RegisterScalarFunction<int, int>("fails_with", (int x) => throw new InvalidOperationException($"from {x}"));

        Parallel.For(0, 2, index =>
        {
            var connection = index == 0 ? first : second;
            for (var round = 0; round < 50; round++)
            {
                // Over enough rows that the function runs on DuckDB's worker threads.
                var error = connection.Invoking(c => Scalar(c, $"SELECT sum(fails_with(({index} + i * 0)::INTEGER)) FROM range(100000) t(i)"))
                                      .Should().Throw<DuckDBException>().Which;
                error.InnerException.Should().BeOfType<InvalidOperationException>().Which.Message.Should().Be($"from {index}");
            }
        });
    }



    [Fact]
    public void AConnectionThatIsNeverDisposedIsStillCollected()
    {
        // The state holds the connection's exception slot, not the connection, so it does not keep the connection
        // alive; once the native connection is destroyed, the state lets go of the slot too.
        var (connection, slot) = OpenAndFailWithoutDisposing();

        for (var attempt = 0; attempt < 10 && (connection.IsAlive || slot.IsAlive); attempt++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }

        connection.IsAlive.Should().BeFalse("nothing but the finalizer refers to the native connection");
        slot.IsAlive.Should().BeFalse("destroying the native connection frees the state's handle to the slot");
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (WeakReference Connection, WeakReference Slot) OpenAndFailWithoutDisposing()
    {
        var connection = Open("DataSource=:memory:");
        connection.RegisterScalarFunction<int, int>("always_fails", (int x) => throw new InvalidOperationException("from the function"));
        connection.Invoking(c => Scalar(c, "SELECT always_fails(1)")).Should().Throw<DuckDBException>()
                  .Which.InnerException.Should().BeOfType<InvalidOperationException>();

        var native = connection.V2Connection;
        return (new WeakReference(native), new WeakReference(native.CallbackErrors));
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
