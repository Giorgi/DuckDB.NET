#if ARROW_APPENDER
using Apache.Arrow;
using Apache.Arrow.Ipc;
using BenchmarkDotNet.Attributes;
using DuckDB.NET.Data;

namespace DuckDB.NET.Benchmarks;

// Loads Arrow batches that are already in memory into a table: with DuckDBArrowAppender, and value by value with
// DuckDBAppender, which was the only appender for Arrow data before 2.0. The data is the first million rows of the
// Dutch railway services of 2023: 17 columns of BIGINT, VARCHAR, BOOLEAN, TIMESTAMP and DATE, with NULLs.
// The file is 323 MB. Download it once and set RAILWAY_PARQUET to its path; without the variable DuckDB reads the rows
// it needs over HTTP in GlobalSetup, which is not measured.
// The batches go through an Arrow IPC stream first, so their buffers are what a caller gets from ArrowStreamReader.
// They have up to 2048 rows, the size in which DuckDB returns a result.
[MemoryDiagnoser]
public class ArrowRailwayBenchmark
{
    private const string Url = "https://blobs.duckdb.org/nl-railway/services-2023.parquet";

    private DuckDBConnection connection = null!;
    private RecordBatch[] batches = null!;

    [Params(1_000_000)]
    public int RowCount { get; set; }

    [GlobalSetup]
    public void Setup()
    {
        connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();

        LoadedLibrary.Print(connection);

        var file = Environment.GetEnvironmentVariable("RAILWAY_PARQUET") ?? Url;
        var rows = $"FROM '{file.Replace("'", "''")}' LIMIT";

        using var command = connection.CreateCommand();
        command.CommandText = $"CREATE TABLE empty_services AS {rows} 0";
        command.ExecuteNonQuery();

        var ipc = new MemoryStream();
        command.CommandText = $"{rows} {RowCount}";

        using (var stream = command.ExecuteArrowStream())
        using (var writer = new ArrowStreamWriter(ipc, stream.Schema, leaveOpen: true))
        {
            while (stream.ReadNextRecordBatchAsync().AsTask().GetAwaiter().GetResult() is { } batch)
            {
                using (batch)
                {
                    writer.WriteRecordBatch(batch);
                }
            }

            writer.WriteEnd();
        }

        ipc.Position = 0;
        using var reader = new ArrowStreamReader(ipc);
        var list = new List<RecordBatch>();

        while (reader.ReadNextRecordBatch() is { } batch)
        {
            list.Add(batch);
        }

        batches = list.ToArray();
        Console.WriteLine($"// {batches.Sum(b => (long)b.Length)} rows in {batches.Length} batches");
    }

    [GlobalCleanup]
    public void Cleanup() => connection.Dispose();

    [IterationSetup]
    public void CreateTable()
    {
        using var command = connection.CreateCommand();
        command.CommandText = "CREATE OR REPLACE TABLE bench AS FROM empty_services";
        command.ExecuteNonQuery();
    }

    [Benchmark]
    public void AppendBatches()
    {
        using var appender = connection.CreateArrowAppender("bench");

        foreach (var batch in batches)
        {
            appender.AppendBatch(batch);
        }
    }

    [Benchmark]
    public void AppendRows()
    {
        using var appender = connection.CreateAppender("bench");

        foreach (var batch in batches)
        {
            var columns = new Columns(batch);

            for (var i = 0; i < batch.Length; i++)
            {
                appender.AppendRow((columns, i), static (row, state) => state.columns.Append(row, state.i));
            }
        }
    }

    // The columns of a batch, each cast once per batch and not once per value.
    private sealed class Columns(RecordBatch batch)
    {
        private readonly Int64Array serviceId = (Int64Array)batch.Column(0);
        private readonly Date32Array date = (Date32Array)batch.Column(1);
        private readonly StringArray type = (StringArray)batch.Column(2);
        private readonly StringArray company = (StringArray)batch.Column(3);
        private readonly Int64Array trainNumber = (Int64Array)batch.Column(4);
        private readonly BooleanArray completelyCancelled = (BooleanArray)batch.Column(5);
        private readonly BooleanArray partlyCancelled = (BooleanArray)batch.Column(6);
        private readonly Int64Array maximumDelay = (Int64Array)batch.Column(7);
        private readonly Int64Array stopId = (Int64Array)batch.Column(8);
        private readonly StringArray stationCode = (StringArray)batch.Column(9);
        private readonly StringArray stationName = (StringArray)batch.Column(10);
        private readonly TimestampArray arrival = (TimestampArray)batch.Column(11);
        private readonly Int64Array arrivalDelay = (Int64Array)batch.Column(12);
        private readonly BooleanArray arrivalCancelled = (BooleanArray)batch.Column(13);
        private readonly TimestampArray departure = (TimestampArray)batch.Column(14);
        private readonly Int64Array departureDelay = (Int64Array)batch.Column(15);
        private readonly BooleanArray departureCancelled = (BooleanArray)batch.Column(16);

        public void Append(IDuckDBAppenderRow row, int i) => row
            .AppendValue(serviceId.GetValue(i))
            .AppendValue(date.GetDateOnly(i))
            .AppendValue(type.GetString(i))
            .AppendValue(company.GetString(i))
            .AppendValue(trainNumber.GetValue(i))
            .AppendValue(completelyCancelled.GetValue(i))
            .AppendValue(partlyCancelled.GetValue(i))
            .AppendValue(maximumDelay.GetValue(i))
            .AppendValue(stopId.GetValue(i))
            .AppendValue(stationCode.GetString(i))
            .AppendValue(stationName.GetString(i))
            .AppendValue(arrival.GetTimestamp(i)?.DateTime)
            .AppendValue(arrivalDelay.GetValue(i))
            .AppendValue(arrivalCancelled.GetValue(i))
            .AppendValue(departure.GetTimestamp(i)?.DateTime)
            .AppendValue(departureDelay.GetValue(i))
            .AppendValue(departureCancelled.GetValue(i));
    }
}
#endif
