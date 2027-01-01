using System.Globalization;
using System.Reflection;
using DuckDB.NET.Data.Common;
using FluentAssertions.Common;

namespace DuckDB.NET.Test;

public class DuckDBManagedAppenderTests(DuckDBDatabaseFixture db) : DuckDBTestBase(db)
{
    [Fact]
    public void CommonTypes()
    {
        var table = "CREATE TABLE managedAppenderTest(a BOOLEAN, b TINYINT, c SMALLINT, d INTEGER, e BIGINT, f UTINYINT, " +
                          "g USMALLINT, h UINTEGER, i UBIGINT, j REAL, k DOUBLE, l VARCHAR, m TIMESTAMP, n Date, o HugeInt, p UHugeInt, q decimal(9, 4));";
        Command.CommandText = table;
        Command.ExecuteNonQuery();

        var rows = 10;
        var date = DateTime.Today;
        using (var appender = Connection.CreateAppender("managedAppenderTest"))
        {
            for (var i = 0; i < rows; i++)
            {
                var row = appender.CreateRow();
                row
                    .AppendValue(i % 2 == 0)
                    .AppendValue((sbyte?)i)
                    .AppendValue((short?)i)
                    .AppendValue((int?)i)
                    .AppendValue((long?)i)
                    .AppendValue((byte?)i)
                    .AppendValue((ushort?)i)
                    .AppendValue((uint?)i)
                    .AppendValue((ulong?)i)
                    .AppendValue((float)i)
                    .AppendValue((double)i)
                    .AppendValue($"{i}")
                    .AppendValue(date.AddDays(i))
                    .AppendNullValue()
                    .AppendValue(new BigInteger(ulong.MaxValue) + i)
                    .AppendValue(new BigInteger(ulong.MaxValue) * 2 + i)
                    .AppendValue(i + i / 100m)
                    .EndRow();
            }
        }

        Command.CommandText = "SELECT * FROM managedAppenderTest";
        using (var reader = Command.ExecuteReader())
        {
            var readRowIndex = 0;
            while (reader.Read())
            {
                var booleanCell = (bool)reader[0];
                var dateTimeCell = (DateTime)reader[12];

                booleanCell.Should().Be(readRowIndex % 2 == 0);
                dateTimeCell.Should().Be(date.AddDays(readRowIndex));

                for (int columnIndex = 1; columnIndex < 12; columnIndex++)
                {
                    var cell = (IConvertible)reader[columnIndex];
                    cell.ToInt32(CultureInfo.InvariantCulture).Should().Be(readRowIndex);
                }

                reader.IsDBNull(13).Should().BeTrue();
                reader.GetFieldValue<BigInteger>(14).Should().Be(new BigInteger(ulong.MaxValue) + readRowIndex);
                reader.GetFieldValue<BigInteger>(15).Should().Be(new BigInteger(ulong.MaxValue) * 2 + readRowIndex);
                reader.GetDecimal(16).Should().Be(readRowIndex + readRowIndex / 100m);

                readRowIndex++;
            }
            readRowIndex.Should().Be(rows);
        }
    }

    [Fact]
    public void UnicodeTests()
    {
        var words = new List<string> { "hello", "안녕하세요", "Ø3mm CHAIN", null, "" };
        Command.CommandText = "CREATE TABLE UnicodeAppenderTestTable (index INTEGER, words VARCHAR);";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("UnicodeAppenderTestTable"))
        {
            for (int i = 0; i < words.Count; i++)
            {
                var row = appender.CreateRow();
                row.AppendValue(i).AppendValue(words[i]);

                row.EndRow();
            }

            appender.Close();
        }

        Command.CommandText = "SELECT * FROM UnicodeAppenderTestTable";
        using (var reader = Command.ExecuteReader())
        {
            var results = new List<string>();
            while (reader.Read())
            {
                var text = reader.IsDBNull(1) ? null : reader.GetString(1);
                results.Add(text);
            }

            results.Should().BeEquivalentTo(words);
        }
    }

    [Fact]
    public void ByteArray()
    {
        Command.CommandText = "CREATE TABLE blobAppenderTest(a Integer, b blob)";
        Command.ExecuteNonQuery();

        var bytes = new byte[10];
        var bytes2 = new byte[10];
        Random.Shared.NextBytes(bytes);

        var span = new Span<byte>(bytes2);
        Random.Shared.NextBytes(span);

        using (var appender = Connection.CreateAppender("blobAppenderTest"))
        {
            appender.CreateRow().AppendValue((int?)1).AppendValue(bytes).EndRow();
            appender.CreateRow().AppendValue((int?)10).AppendValue(span).EndRow();
            appender.CreateRow().AppendValue((int?)2).AppendValue((byte[])null).EndRow();
        }

        Command.CommandText = "Select b from blobAppenderTest";
        using var dataReader = Command.ExecuteReader();
        dataReader.Read();

        var stream = dataReader.GetStream(0);
        var memoryStream = new MemoryStream();
        stream.CopyTo(memoryStream);
        memoryStream.ToArray().Should().BeEquivalentTo(bytes);

        dataReader.Read();

        stream = dataReader.GetStream(0);
        memoryStream = new MemoryStream();
        stream.CopyTo(memoryStream);
        memoryStream.ToArray().Should().BeEquivalentTo(bytes2);

        dataReader.Read();
        dataReader.IsDBNull(0).Should().BeTrue();
    }

    [Fact]
    public void EmptyByteArrayIsEmptyBlobAndDefaultSpanIsNull()
    {
        // Only a BLOB column, ordered by rowid: an integer literal such as AppendValue(1) binds to the sbyte? overload,
        // which the low-level appender would write into one byte of an INTEGER slot.
        Command.CommandText = "CREATE TABLE blobAppenderEmptyTest(b blob)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("blobAppenderEmptyTest"))
        {
            appender.CreateRow().AppendValue(Array.Empty<byte>()).EndRow();
            appender.CreateRow().AppendValue(new Span<byte>(Array.Empty<byte>())).EndRow();
            appender.CreateRow().AppendValue(default(Span<byte>)).EndRow();
        }

        var results = Connection.Query<(bool IsNull, long? Length)>(
            "SELECT b IS NULL, octet_length(b) FROM blobAppenderEmptyTest ORDER BY rowid").ToList();

        results.Should().Equal((false, 0L), (false, 0L), (true, null));
    }

    [Fact]
    public void UnsignedHugeIntAboveSignedHugeIntRange()
    {
        // Only UHUGEINT columns, ordered by rowid: the low-level appender does no type checking.
        Command.CommandText = "CREATE TABLE uhugeintAppenderTest(a UHUGEINT, b UHUGEINT[])";
        Command.ExecuteNonQuery();

        BigInteger?[] values =
        [
            BigInteger.Zero,
            DuckDBHugeInt.HugeIntMaxValue,
            BigInteger.Pow(2, 127) + 42,
            DuckDBUHugeInt.HugeIntMaxValue,
        ];

        using (var appender = Connection.CreateAppender("uhugeintAppenderTest"))
        {
            foreach (var value in values)
            {
                appender.CreateRow().AppendValue(value).AppendValue(new List<BigInteger> { value.Value, value.Value }).EndRow();
            }
        }

        Command.CommandText = "SELECT a, b, a::VARCHAR FROM uhugeintAppenderTest ORDER BY rowid";
        using var reader = Command.ExecuteReader();

        foreach (var value in values)
        {
            reader.Read().Should().BeTrue();
            reader.GetFieldValue<BigInteger>(0).Should().Be(value.Value);
            reader.GetFieldValue<List<BigInteger>>(1).Should().Equal(value.Value, value.Value);
            reader.GetString(2).Should().Be(value.Value.ToString());
        }

        reader.Read().Should().BeFalse();
    }

    [Fact]
    public void UnsignedHugeIntRejectsValuesOutOfRange()
    {
        Command.CommandText = "CREATE TABLE uhugeintAppenderRangeTest(a UHUGEINT)";
        Command.ExecuteNonQuery();

        BigInteger? negative = BigInteger.MinusOne;
        BigInteger? tooLarge = DuckDBUHugeInt.HugeIntMaxValue + 1;
        BigInteger? valid = BigInteger.Pow(2, 127);

        using (var appender = Connection.CreateAppender("uhugeintAppenderRangeTest"))
        {
            var row = appender.CreateRow();

            row.Invoking(r => r.AppendValue(negative)).Should().Throw<ArgumentOutOfRangeException>();
            row.Invoking(r => r.AppendValue(tooLarge)).Should().Throw<ArgumentOutOfRangeException>();

            row.AppendValue(valid).EndRow();
        }

        Command.CommandText = "SELECT a::VARCHAR FROM uhugeintAppenderRangeTest";
        using var reader = Command.ExecuteReader();

        reader.Read().Should().BeTrue();
        reader.GetString(0).Should().Be(valid.Value.ToString());
        reader.Read().Should().BeFalse();
    }

    [Fact]
    public void Decimals()
    {
        Command.CommandText = "CREATE TABLE managedAppenderDecimals(a INTEGER, b decimal(3, 1), c decimal (9, 4), d decimal (18, 6), e decimal(38, 12));";
        Command.ExecuteNonQuery();

        var rows = 20;
        using (var appender = Connection.CreateAppender("managedAppenderDecimals"))
        {
            for (int i = 0; i < rows; i++)
            {
                appender.CreateRow()
                    .AppendValue(i)
                    .AppendValue(i * (i % 2 == 0 ? 1m : -1m) + i / 10m)
                    .AppendValue(i * (i % 2 == 0 ? 1m : -1m) + i / 1000m)
                    .AppendValue(i * (i % 2 == 0 ? 1m : -1m) + i / 100000m)
                    .AppendValue(i * (i % 2 == 0 ? 10000000000m : -10000000000m) + i / 100000000000m)
                    .EndRow();
            }
        }

        Command.CommandText = "SELECT * FROM managedAppenderDecimals";
        using (var reader = Command.ExecuteReader())
        {
            var i = 0;
            while (reader.Read())
            {
                reader.GetDecimal(1).Should().Be(i * (i % 2 == 0 ? 1m : -1m) + i / 10m);
                reader.GetDecimal(2).Should().Be(i * (i % 2 == 0 ? 1m : -1m) + i / 1000m);
                reader.GetDecimal(3).Should().Be(i * (i % 2 == 0 ? 1m : -1m) + i / 100000m);
                reader.GetDecimal(4).Should().Be(i * (i % 2 == 0 ? 10000000000m : -10000000000m) + i / 100000000000m);
                i++;
            }
        }
    }

    [Fact]
    public void DecimalsTruncateExcessScale()
    {
        // Writing a .NET decimal with more fractional digits than the column's scale
        // should truncate the extra digits. Tests all internal storage types.
        TruncationTests("DECIMAL(4, 1)", // SmallInt internal type (width ≤ 4)
        [
            (1.19m, 1.1m),
            (-3.75m, -3.7m),
            (0.999m, 0.9m),
        ]);

        TruncationTests("DECIMAL(9, 2)", // Integer internal type (width 5-9)
        [
            (1.123m, 1.12m),
            (-999.987m, -999.98m),
            (0.005m, 0.00m),
        ]);

        TruncationTests("DECIMAL(18, 3)", // BigInt internal type (width 10-18)
        [
            (1.12345m, 1.123m),
            (-99999.99999m, -99999.999m),
            (0.0001m, 0.000m),
        ]);

        TruncationTests("DECIMAL(38, 2)", // HugeInt internal type (width > 18)
        [
            (1.123m, 1.12m),
            (-1.987m, -1.98m),
            (0.999m, 0.99m),
            (0.005m, 0.00m),
            (123456789012345678.009m, 123456789012345678.00m),
        ]);

        void TruncationTests(string columnType, (decimal input, decimal expected)[] testCases)
        {
            Command.CommandText = $"CREATE TABLE truncTest(value {columnType})";
            Command.ExecuteNonQuery();

            using (var appender = Connection.CreateAppender("truncTest"))
            {
                foreach (var (input, _) in testCases)
                {
                    appender.CreateRow().AppendValue(input).EndRow();
                }
            }

            Command.CommandText = "SELECT value FROM truncTest ORDER BY rowid";
            using (var reader = Command.ExecuteReader())
            {
                foreach (var (input, expected) in testCases)
                {
                    reader.Read().Should().BeTrue();
                    reader.GetDecimal(0).Should().Be(expected, $"for input {input} in {columnType}");
                }
            }

            Command.CommandText = "DROP TABLE truncTest";
            Command.ExecuteNonQuery();
        }
    }

    [Fact]
    public void HighScaleDecimals()
    {
        // Scale 30 exceeds .NET decimal's max scale (28), exercising the 128-bit rescaling
        // path in DecimalVectorDataWriter. Before the fix, this would crash with IndexOutOfRangeException.
        Command.CommandText = "CREATE TABLE managedAppenderHighScaleDecimals(value DECIMAL(38, 30))";
        Command.ExecuteNonQuery();

        decimal[] values = [1.5m, -1.5m, 0m, 123.456m, 0.000000001m];

        using (var appender = Connection.CreateAppender("managedAppenderHighScaleDecimals"))
        {
            foreach (var value in values)
            {
                appender.CreateRow().AppendValue(value).EndRow();
            }
        }

        Command.CommandText = "SELECT value FROM managedAppenderHighScaleDecimals ORDER BY rowid";
        using (var reader = Command.ExecuteReader())
        {
            foreach (var expected in values)
            {
                reader.Read().Should().BeTrue();
                reader.GetDecimal(0).Should().Be(expected);
            }
        }
    }

    [Fact]
    public void GuidValues()
    {
        Command.CommandText = "CREATE TABLE managedAppenderGuids(a UUID);";
        Command.ExecuteNonQuery();

        var guids = GetRandomList<Guid?>(faker => faker.Random.Guid(), 5000);
        guids.Add(null);

        using (var appender = Connection.CreateAppender("managedAppenderGuids"))
        {
            foreach (var guid in guids)
            {
                appender.CreateRow().AppendValue(guid).EndRow();
            }
        }

        var result = Connection.Query<Guid?>("SELECT * FROM managedAppenderGuids");
        result.Should().BeEquivalentTo(guids);
    }

    [Fact]
    public void IntervalValues()
    {
        Command.CommandText = "CREATE TABLE managedAppenderInterval(a INTERVAL);";
        Command.ExecuteNonQuery();

        //DuckDB's precision for Interval is MicroSeconds so results will be rounded down to the nearest 10th.
        var timeSpans = GetRandomList(faker =>
        {
            var timespan = faker.Date.Timespan();

            return TimeSpan.FromTicks(timespan.Ticks - timespan.Ticks % 10);
        });

        using (var appender = Connection.CreateAppender("managedAppenderInterval"))
        {
            foreach (var timeSpan in timeSpans)
            {
                appender.CreateRow().AppendValue(timeSpan).EndRow();
            }
        }

        var result = Connection.Query<TimeSpan>("SELECT * FROM managedAppenderInterval");

        result.Should().BeEquivalentTo(timeSpans);
    }

    [Fact]
    public void TemporalValues()
    {
        Command.CommandText = "CREATE TABLE managedAppenderTemporal(a Date, b TimeStamp, c TIMESTAMP_NS, d TIMESTAMP_MS, e TIMESTAMP_S, f TIMESTAMPTZ, g TIMETZ, h Time, i TIMESTAMPTZ);";
        Command.ExecuteNonQuery();

        var dates = Enumerable.Range(0, 20).Select(i => new DateTime(1900, 1, 1).AddDays(Random.Shared.Next(1, 50000))
                                                        .AddSeconds(Random.Shared.Next(3600 * 2, 3600 * 24))).ToList();

        using (var appender = Connection.CreateAppender("managedAppenderTemporal"))
        {
            foreach (var value in dates)
            {
                appender.CreateRow()
                                .AppendValue((DateOnly?)DateOnly.FromDateTime(value))
                                .AppendValue(value).AppendValue(value.AddTicks(1))
                                .AppendValue(value).AppendValue(value).AppendValue(value)
                                .AppendValue(value.ToDateTimeOffset(TimeSpan.FromHours(1)))
                                .AppendValue((TimeOnly?)TimeOnly.FromDateTime(value))
                                .AppendValue(new DateTimeOffset(value, TimeSpan.Zero))
                        .EndRow();
            }
        }

        var result = Connection.Query<(DateOnly, DateTime, DateTime nanos, DateTime, DateTime, DateTime, DateTimeOffset, TimeOnly, DateTimeOffset)>("SELECT a, b, c, d, e, f, g, h, i FROM managedAppenderTemporal").ToList();

        result.Select(tuple => tuple.Item1).Should().BeEquivalentTo(dates.Select(DateOnly.FromDateTime));
        result.Select(tuple => tuple.Item2).Should().BeEquivalentTo(dates);
        result.Select(tuple => tuple.nanos).Should().BeEquivalentTo(dates.Select(time => time.AddTicks(1)));
        result.Select(tuple => tuple.Item4).Should().BeEquivalentTo(dates);
        result.Select(tuple => tuple.Item5).Should().BeEquivalentTo(dates);
        result.Select(tuple => tuple.Item6).Should().BeEquivalentTo(dates);
        result.Select(tuple => tuple.Item7).Should().BeEquivalentTo(dates.Select(time => time.ToDateTimeOffset(TimeSpan.FromHours(1))));
        result.Select(tuple => tuple.Item8).Should().BeEquivalentTo(dates.Select(TimeOnly.FromDateTime));

        Command.CommandText = "Select i from managedAppenderTemporal";
        using var reader = Command.ExecuteReader();

        int index = -1;
        while (reader.Read())
        {
            index++;
            reader.GetFieldValue<DateTimeOffset>(0).Should().Be(new DateTimeOffset(dates[index], TimeSpan.Zero));
        }
    }

    // Pins that a DateOnly, TimeOnly, DuckDBDateOnly or DuckDBTimeOnly argument, nullable or not, compiles through the
    // row interface (the DuckDB types convert only explicitly to DateOnly and TimeOnly, so each binds to its own
    // overload) and that each stores the right value. Which conversion path a value takes cannot be seen from the
    // values it stores, except for a value DateOnly or TimeOnly cannot hold: an infinity and 24:00:00 would throw if
    // they went through the conversion.
    [Fact]
    public void DateAndTimeValuesThroughTheRowInterface()
    {
        Command.CommandText = "CREATE TABLE managedAppenderDateTimeOnly(a DATE, b TIME, c DATE, d TIME)";
        Command.ExecuteNonQuery();

        var date = new DateOnly(2024, 2, 29);
        var time = new TimeOnly(13, 14, 15, 123);
        DuckDBDateOnly duckDBDate = new DateOnly(1969, 7, 20);
        DuckDBTimeOnly duckDBTime = new TimeOnly(20, 17, 40);
        DateOnly? nullDate = null;
        TimeOnly? nullTime = null;
        DuckDBDateOnly? nullDuckDBDate = null;
        DuckDBTimeOnly? nullDuckDBTime = null;

        using (var appender = Connection.CreateAppender("managedAppenderDateTimeOnly"))
        {
            // The calls go through the interface, which is what CreateRow returns.
            IDuckDBAppenderRow row = appender.CreateRow();
            row.AppendValue(date).AppendValue(time).AppendValue(duckDBDate).AppendValue(duckDBTime).EndRow();

            row = appender.CreateRow();
            row.AppendValue((DateOnly?)date).AppendValue((TimeOnly?)time)
               .AppendValue((DuckDBDateOnly?)duckDBDate).AppendValue((DuckDBTimeOnly?)duckDBTime).EndRow();

            row = appender.CreateRow();
            row.AppendValue(nullDate).AppendValue(nullTime).AppendValue(nullDuckDBDate).AppendValue(nullDuckDBTime).EndRow();

            row = appender.CreateRow();
            row.AppendValue(date).AppendValue(time).AppendValue(DuckDBDateOnly.PositiveInfinity)
               .AppendValue(new DuckDBTimeOnly(24, 0, 0)).EndRow();
        }

        Command.CommandText = "SELECT a, b, c, d FROM managedAppenderDateTimeOnly ORDER BY rowid";
        using var reader = Command.ExecuteReader();

        for (var i = 0; i < 2; i++)
        {
            reader.Read().Should().BeTrue();
            reader.GetFieldValue<DateOnly>(0).Should().Be(date);
            reader.GetFieldValue<TimeOnly>(1).Should().Be(time);
            reader.GetFieldValue<DateOnly>(2).Should().Be(new DateOnly(1969, 7, 20));
            reader.GetFieldValue<TimeOnly>(3).Should().Be(new TimeOnly(20, 17, 40));
        }

        reader.Read().Should().BeTrue();
        for (var column = 0; column < 4; column++)
        {
            reader.IsDBNull(column).Should().BeTrue();
        }

        reader.Read().Should().BeTrue();
        reader.GetFieldValue<DuckDBDateOnly>(2).IsPositiveInfinity.Should().BeTrue();
        reader.GetFieldValue<DuckDBTimeOnly>(3).Should().Be(new DuckDBTimeOnly(24, 0, 0));

        reader.Read().Should().BeFalse();
    }

    // An implicit conversion from DuckDBDateOnly to DateOnly, or from DuckDBTimeOnly to TimeOnly, would make
    // AppendValue(DateOnly?) and AppendValue(DuckDBDateOnly?) ambiguous for a non-nullable argument, and it can throw.
    [Fact]
    public void DuckDBDateAndTimeConvertOnlyExplicitlyToDateOnlyAndTimeOnly()
    {
        static IEnumerable<string> Operators(Type from, Type to) =>
            from.GetMethods().Where(m => m.Name.StartsWith("op_") && m.ReturnType == to && m.GetParameters().Single().ParameterType == from).Select(m => m.Name);

        Operators(typeof(DuckDBDateOnly), typeof(DateOnly)).Should().Equal("op_Explicit");
        Operators(typeof(DuckDBTimeOnly), typeof(TimeOnly)).Should().Equal("op_Explicit");
    }

    // The stored values cannot show which overload a call reached: a DateOnly sent to AppendValue(DuckDBDateOnly?)
    // stores the same date, only through the slower conversion. A recording row shows the overload itself.
    [Fact]
    public void DateAndTimeValuesReachTheOverloadOfTheirOwnType()
    {
        var row = DispatchProxy.Create<IDuckDBAppenderRow, RecordingAppenderRow>();
        var recording = (RecordingAppenderRow)(object)row;

        row.AppendValue(new DateOnly(2024, 2, 29));
        row.AppendValue(new TimeOnly(13, 14, 15));
        row.AppendValue(new DuckDBDateOnly(2024, 2, 29));
        row.AppendValue(new DuckDBTimeOnly(13, 14, 15));

        recording.ParameterTypes.Should().Equal(typeof(DateOnly?), typeof(TimeOnly?), typeof(DuckDBDateOnly?), typeof(DuckDBTimeOnly?));
    }

    public class RecordingAppenderRow : DispatchProxy
    {
        public List<Type> ParameterTypes { get; } = [];

        protected override object Invoke(MethodInfo targetMethod, object[] args)
        {
            ParameterTypes.Add(targetMethod.GetParameters().Single().ParameterType);
            return this;
        }
    }

    [Fact]
    public void EnumValues()
    {
        Command.CommandText = GetCreateEnumTypeSql("test_enum1", "test", 3);
        Command.ExecuteNonQuery();

        Command.CommandText = GetCreateEnumTypeSql("test_enum2", "test", 1000);
        Command.ExecuteNonQuery();

        Command.CommandText = GetCreateEnumTypeSql("test_enum3", "test", 100000);
        Command.ExecuteNonQuery();

        Command.CommandText = "CREATE TABLE managedAppenderEnum(a test_enum1, b test_enum1, c test_enum1, d test_enum1, e test_enum1, f test_enum2, g test_enum2, h test_enum3, i test_enum3);";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderEnum"))
        {
            appender
                .CreateRow()
                .AppendNullValue()
                .AppendNullValue()
                .AppendValue("test1")
                .AppendValue(TestEnum1.Test2)
                .AppendValue(TestEnum1.Test3)
                .AppendValue("test327")
                .AppendValue(TestEnum2.Test1000)
                .AppendValue("test100000")
                .AppendValue(TestEnum3.Test6699)
                .EndRow();
        }

        var queryResult = Connection.Query<(string, TestEnum1?, TestEnum1, string, TestEnum1, TestEnum2, string, string, TestEnum3)>("SELECT a, b, c, d, e, f, g, h, i FROM managedAppenderEnum").ToList();
        var result = queryResult[0];
        result.Item1.Should().BeNull();
        result.Item2.Should().BeNull();
        result.Item3.Should().Be(TestEnum1.Test1);
        result.Item4.Should().Be("test2");
        result.Item5.Should().Be(TestEnum1.Test3);
        result.Item6.Should().Be(TestEnum2.Test327);
        result.Item7.Should().Be("test1000");
        result.Item8.Should().Be("test100000");
        result.Item9.Should().Be(TestEnum3.Test6699);
    }

    [Fact]
    public void IncompleteRowThrowsException()
    {
        var table = "CREATE TABLE managedAppenderIncompleteTest(a BOOLEAN, b TINYINT, c INTEGER);";
        Command.CommandText = table;
        Command.ExecuteNonQuery();

        Connection.Invoking(dbConnection =>
        {
            using var appender = dbConnection.CreateAppender("managedAppenderIncompleteTest");
            var row = appender.CreateRow();
            row
                .AppendValue(true)
                .AppendValue((byte)1)
                .EndRow();
        }).Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void TableDoesNotExistsThrowsException()
    {
        Connection.Invoking(dbConnection =>
        {
            using var appender = dbConnection.CreateAppender("managedAppenderMissingTableTest");
            var row = appender.CreateRow();
            row
                .AppendValue(true)
                .AppendValue((byte)1)
                .EndRow();
        }).Should().Throw<DuckDBException>();
    }

    [Fact]
    public void TooManyAppendValueThrowsException()
    {
        var table = "CREATE TABLE managedAppenderManyValuesTest(a BOOLEAN, b TINYINT);";
        Command.CommandText = table;
        Command.ExecuteNonQuery();

        Connection.Invoking(dbConnection =>
        {
            using var appender = dbConnection.CreateAppender("managedAppenderManyValuesTest");
            var row = appender.CreateRow();
            row
                .AppendValue(true)
                .AppendValue((byte)1)
                .AppendValue("test")
                .EndRow();

        }).Should().Throw<IndexOutOfRangeException>();
    }

    [Fact]
    public void WrongTypesThrowException()
    {
        var table = "CREATE TABLE managedAppenderWrongTypeTest(a BOOLEAN, c Date, b TINYINT);";
        Command.CommandText = table;
        Command.ExecuteNonQuery();

        Connection.Invoking(dbConnection =>
        {
            using var appender = dbConnection.CreateAppender("managedAppenderWrongTypeTest");
            var row = appender.CreateRow();
            row
                .AppendValue(false)
                .AppendValue((sbyte?)1)
                .AppendValue(Guid.NewGuid())
                .EndRow();
        }).Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void ClosedAppenderRejectsFurtherOperations()
    {
        var table = "CREATE TABLE managedAppenderClosedAdapterTest(a BOOLEAN, c Date, b TINYINT);";
        Command.CommandText = table;
        Command.ExecuteNonQuery();

        using var appender = Connection.CreateAppender("managedAppenderClosedAdapterTest");
        appender.Close();

        appender.Invoking(value => value.CreateRow())
            .Should().Throw<InvalidOperationException>()
            .WithMessage("Appender is already closed");
        appender.Invoking(value => value.AppendRow(row => row.AppendValue(false).AppendNullValue().AppendNullValue()))
            .Should().Throw<InvalidOperationException>()
            .WithMessage("Appender is already closed");
        appender.Invoking(value => value.Clear())
            .Should().Throw<InvalidOperationException>()
            .WithMessage("Appender is already closed");
        appender.Invoking(value => value.Close())
            .Should().Throw<InvalidOperationException>()
            .WithMessage("Appender is already closed");
        appender.Invoking(value => value.Dispose()).Should().NotThrow();
    }

    [Fact]
    public void EnumNotValidValueThrowException()
    {
        Command.CommandText = GetCreateEnumTypeSql("enum_not_valid_value_test_enum", "test", 100);
        Command.ExecuteNonQuery();

        var table = "CREATE TABLE managedAppenderEnumNotValidValueTest(a enum_not_valid_value_test_enum);";
        Command.CommandText = table;
        Command.ExecuteNonQuery();

        Connection.Invoking(dbConnection =>
        {
            using var appender = dbConnection.CreateAppender("managedAppenderEnumNotValidValueTest");
            appender
                .CreateRow()
                .AppendValue("test12345")
                .EndRow();
        }).Should().Throw<InvalidOperationException>();

        Connection.Invoking(dbConnection =>
        {
            using var appender = dbConnection.CreateAppender("managedAppenderEnumNotValidValueTest");
            appender
                .CreateRow()
                .AppendValue(EnumNotValidValueTestEnum.NotValid)
                .EndRow();
        }).Should().Throw<InvalidOperationException>();
    }

    [Fact]
    public void TableWithSchema()
    {
        var schema = "CREATE SCHEMA managedAppenderTestSchema";
        Command.CommandText = schema;
        Command.ExecuteNonQuery();

        using (var duckDbCommand = Connection.CreateCommand())
        {
            var table = "CREATE TABLE managedAppenderTestSchema.managedAppenderTest(a BOOLEAN, b TINYINT, c SMALLINT, d INTEGER, e BIGINT, f UTINYINT, g USMALLINT, h UINTEGER, i UBIGINT, j REAL, k DOUBLE, l VARCHAR, m Date);";
            duckDbCommand.CommandText = table;
            duckDbCommand.ExecuteNonQuery();
        }

        var rows = 10;
        using (var appender = Connection.CreateAppender("managedAppenderTestSchema", "managedAppenderTest"))
        {
            for (var i = 0; i < rows; i++)
            {
                var row = appender.CreateRow();
                row
                    .AppendValue(i % 2 == 0)
                    .AppendValue((sbyte?)i)
                    .AppendValue((short?)i)
                    .AppendValue((int?)i)
                    .AppendValue((long?)i)
                    .AppendValue((byte?)i)
                    .AppendValue((ushort?)i)
                    .AppendValue((uint?)i)
                    .AppendValue((ulong?)i)
                    .AppendValue((float)i)
                    .AppendValue((double)i)
                    .AppendValue($"{i}")
                    .AppendNullValue()
                    .EndRow();
            }
        }

        Command.CommandText = "SELECT * FROM managedAppenderTestSchema.managedAppenderTest";
        using (var reader = Command.ExecuteReader())
        {
            var readRowIndex = 0;
            while (reader.Read())
            {
                var booleanCell = (bool)reader[0];

                booleanCell.Should().Be(readRowIndex % 2 == 0);

                for (int columnIndex = 1; columnIndex < 12; columnIndex++)
                {
                    var cell = (IConvertible)reader[columnIndex];
                    cell.ToInt32(CultureInfo.InvariantCulture).Should().Be(readRowIndex);
                }

                readRowIndex++;
            }
            readRowIndex.Should().Be(rows);
        }
    }

    [Fact]
    public void ManagedAppenderOnTableAndColumns()
    {
        var table = "CREATE TABLE managedAppenderTest2(a INTEGER, b VARCHAR, c DateTime);";
        Command.CommandText = table;
        Command.ExecuteNonQuery();

        var rows = 5000;
        var date = DateTime.Today;

        var categories = Enumerable.Range(0, rows)
            .Select(i => new { id = i, name = Faker.Lorem.Word().OrNull(Faker), date = date.AddDays(i) })
            .ToList();

        using (var appender = Connection.CreateAppender("managedAppenderTest2"))
        {
            foreach (var item in categories)
            {
                var row = appender.CreateRow();
                row
                    .AppendValue(item.id)
                    .AppendValue(item.name)
                    .AppendValue(item.date)
                    .EndRow();
            }
        }

        var list = Connection.Query<(int id, string name, DateTime date)>("SELECT a, b, c FROM managedAppenderTest2").Select(tuple => new { tuple.id, tuple.name, tuple.date }).ToList();

        list.Should().HaveCount(rows);
        list.Should().BeEquivalentTo(categories);
    }

    [Theory]
    [InlineData("")]
    [InlineData("MY # SÇHËMÁ")]
    public void ManagedAppenderOnTableAndColumnsWithSpecialCharacters(string schemaName)
    {
        if (!string.IsNullOrWhiteSpace(schemaName))
        {
            var schema = $"CREATE SCHEMA {GetQualifiedObjectName(schemaName)}";
            Command.CommandText = schema;
            Command.ExecuteNonQuery();
        }

        var specialTableName = "SPÉçÏÃL - TÁBLÈ_";
        var specialColumnName = "SPÉçÏÃL @ CÓlümn";
        var specialStringValues = new[] { "Válüe 1", "Öthér V@L", "Lãst" };

        Command.CommandText = $"CREATE TABLE {GetQualifiedObjectName(schemaName, specialTableName)} ({GetQualifiedObjectName(specialColumnName)} TEXT)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender(schemaName, specialTableName))
        {
            foreach (var spValue in specialStringValues)
            {
                var row = appender.CreateRow();
                row.AppendValue(spValue);
                row.EndRow();
            }
        }

        Command.CommandText = $"SELECT {GetQualifiedObjectName(specialTableName, specialColumnName)} FROM {GetQualifiedObjectName(schemaName, specialTableName)}";
        using (var reader = Command.ExecuteReader())
        {
            var colOrdinal = reader.GetOrdinal(specialColumnName);
            colOrdinal.Should().Be(0);

            var valueIdx = 0;
            while (reader.Read())
            {
                var expected = specialStringValues[valueIdx];
                reader.GetString(colOrdinal).Should().BeEquivalentTo(expected);
                valueIdx++;
            }
        }
    }

    [Fact]
    public void ManagedAppenderAppendToAttachedDatabase()
    {
        Command.CommandText = "ATTACH 'append_to_other.db'";
        Command.ExecuteNonQuery();

        Command.CommandText = "CREATE OR REPLACE TABLE append_to_other.tbl(i INTEGER)";
        Command.ExecuteNonQuery();

        var appender = Connection.CreateAppender("append_to_other", "main", "tbl");
        {
            for (int i = 0; i < 200; i++)
            {
                appender.CreateRow().AppendValue((int?)2).EndRow();
            }
            appender.Close();
        }

        var sum = Connection.QuerySingle<int>("SELECT sum(i)::BIGINT FROM append_to_other.main.tbl");
        sum.Should().Be(400);
    }

    [Fact]
    public void AppendDefault()
    {
        Command.CommandText = "CREATE OR REPLACE TABLE tbl (i INT DEFAULT 4, j INT, k INT DEFAULT 30)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("tbl"))
        {
            appender.CreateRow().AppendValue((int?)2).AppendValue((int?)2).AppendDefault().EndRow();
            appender.CreateRow().AppendDefault().AppendValue((int?)2).AppendDefault().EndRow();
        }

        Command.CommandText = "Select * from tbl";
        using var reader = Command.ExecuteReader();
        reader.Read();

        reader.GetInt32(0).Should().Be(2);
        reader.GetInt32(2).Should().Be(30);
        reader.Read();

        reader.GetInt32(0).Should().Be(4);
        reader.GetInt32(2).Should().Be(30);
    }

    [Fact]
    public void CreateRowReturnsIndependentRows()
    {
        Command.CommandText = "CREATE TABLE managedAppenderRowLifetime(a INTEGER, b INTEGER)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderRowLifetime"))
        {
            var completed = appender.CreateRow();
            completed.AppendValue((int?)10).AppendValue((int?)11).EndRow();

            var current = appender.CreateRow();

            completed.Should().NotBeSameAs(current);
            completed.Invoking(row => row.AppendValue((int?)99)).Should().Throw<IndexOutOfRangeException>();
            current.AppendValue((int?)20).AppendValue((int?)21).EndRow();
        }

        Command.CommandText = "SELECT a, b FROM managedAppenderRowLifetime ORDER BY a";
        using var reader = Command.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.GetInt32(0).Should().Be(10);
        reader.GetInt32(1).Should().Be(11);
        reader.Read().Should().BeTrue();
        reader.GetInt32(0).Should().Be(20);
        reader.GetInt32(1).Should().Be(21);
        reader.Read().Should().BeFalse();
    }

    [Fact]
    public void AppendRowStateOverloadWritesRows()
    {
        Command.CommandText = "CREATE TABLE managedAppenderScopedRow(a INTEGER, b VARCHAR)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderScopedRow"))
        {
            for (var i = 0; i < 3; i++)
            {
                appender.AppendRow((Id: i, Name: $"row-{i}"), static (row, value) =>
                {
                    row.AppendValue(value.Id).AppendValue(value.Name);
                });
            }
        }

        Command.CommandText = "SELECT a, b FROM managedAppenderScopedRow ORDER BY a";
        using var reader = Command.ExecuteReader();
        for (var i = 0; i < 3; i++)
        {
            reader.Read().Should().BeTrue();
            reader.GetInt32(0).Should().Be(i);
            reader.GetString(1).Should().Be($"row-{i}");
        }

        reader.Read().Should().BeFalse();
    }

    [Fact]
    public void AppendRowActionOverloadWritesCompleteRow()
    {
        Command.CommandText = "CREATE TABLE managedAppenderActionRow(a INTEGER, b VARCHAR)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderActionRow"))
        {
            appender.AppendRow(row => row.AppendValue((int?)42).AppendValue("answer"));
        }

        Command.CommandText = "SELECT a, b FROM managedAppenderActionRow";
        using var reader = Command.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.GetInt32(0).Should().Be(42);
        reader.GetString(1).Should().Be("answer");
        reader.Read().Should().BeFalse();
    }

    [Fact]
    public void AppendRowActionOverloadRejectsNullCallback()
    {
        Command.CommandText = "CREATE TABLE managedAppenderNullAction(a INTEGER)";
        Command.ExecuteNonQuery();

        using var appender = Connection.CreateAppender("managedAppenderNullAction");
        appender.Invoking(value => value.AppendRow((Action<IDuckDBAppenderRow>)null!))
            .Should().Throw<ArgumentNullException>()
            .WithParameterName("writeRow");
    }

    [Fact]
    public void AppendRowStateOverloadRejectsNullCallback()
    {
        Command.CommandText = "CREATE TABLE managedAppenderNullStateAction(a INTEGER)";
        Command.ExecuteNonQuery();

        using var appender = Connection.CreateAppender("managedAppenderNullStateAction");
        appender.Invoking(value => value.AppendRow(1, (Action<IDuckDBAppenderRow, int>)null!))
            .Should().Throw<ArgumentNullException>()
            .WithParameterName("writeRow");
    }

    [Fact]
    public void IncompleteAppendRowDiscardsFailedRowAndFaultsAppender()
    {
        Command.CommandText = "CREATE TABLE managedAppenderIncompleteScopedRow(a INTEGER, b INTEGER)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderIncompleteScopedRow"))
        {
            appender.Invoking(value => value.AppendRow(1, static (row, state) => row.AppendValue(state)))
                .Should().Throw<InvalidOperationException>()
                .WithMessage("*specified only 1 values");

            appender.Invoking(value => value.AppendRow((2, 3), static (row, state) =>
                    row.AppendValue(state.Item1).AppendValue(state.Item2)))
                .Should().Throw<InvalidOperationException>()
                .WithMessage("*cannot be reused*");
        }

        Command.CommandText = "SELECT a, b FROM managedAppenderIncompleteScopedRow";
        using var reader = Command.ExecuteReader();
        reader.Read().Should().BeFalse();
    }

    // https://github.com/Giorgi/DuckDB.NET/issues/355
    // A row from CreateRow counts toward the chunk as soon as it is created, so an unfinished row
    // was flushed on Dispose with its unwritten slots uninitialised. A VARCHAR slot holds a garbage
    // string pointer, which crashes the process; a fixed-width slot is written as junk.

    [Fact]
    public void CreateRowWithFailedWriteIsNotWrittenOnDispose()
    {
        Command.CommandText = "CREATE TABLE managedAppenderCreateRowFailedWrite(a VARCHAR, b INTEGER)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderCreateRowFailedWrite"))
        {
            appender.CreateRow().AppendValue("completed").AppendValue((int?)1).EndRow();

            var row = appender.CreateRow();
            row.Invoking(r => r.AppendValue(DateTime.UtcNow))
                .Should().Throw<InvalidOperationException>()
                .WithMessage("Cannot write DateTime to Varchar column");
        }

        VerifyOnlyCompletedRowWritten("managedAppenderCreateRowFailedWrite");
    }

    [Fact]
    public void NumericValueForNonNumericColumnThrows()
    {
        Command.CommandText = "CREATE TABLE managedAppenderNumericToVarchar(a VARCHAR, b INTEGER)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderNumericToVarchar"))
        {
            appender.CreateRow().AppendValue("completed").AppendValue((int?)1).EndRow();

            var row = appender.CreateRow();
            row.Invoking(r => r.AppendValue((int?)5))
                .Should().Throw<InvalidOperationException>()
                .WithMessage("Cannot write Int32 to Varchar column");

            row.Invoking(r => r.AppendValue((double?)5))
                .Should().Throw<InvalidOperationException>()
                .WithMessage("Cannot write Double to Varchar column");
        }

        VerifyOnlyCompletedRowWritten("managedAppenderNumericToVarchar");
    }

    [Fact]
    public void CreateRowWithoutValuesIsNotWrittenOnDispose()
    {
        Command.CommandText = "CREATE TABLE managedAppenderCreateRowNoValues(a VARCHAR, b INTEGER)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderCreateRowNoValues"))
        {
            appender.CreateRow().AppendValue("completed").AppendValue((int?)1).EndRow();

            appender.CreateRow();
        }

        VerifyOnlyCompletedRowWritten("managedAppenderCreateRowNoValues");
    }

    [Fact]
    public void CreateRowWithMissingValuesIsNotWrittenOnDispose()
    {
        Command.CommandText = "CREATE TABLE managedAppenderCreateRowMissingValues(a VARCHAR, b INTEGER)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderCreateRowMissingValues"))
        {
            appender.CreateRow().AppendValue("completed").AppendValue((int?)1).EndRow();

            appender.CreateRow().AppendValue("partial");
        }

        VerifyOnlyCompletedRowWritten("managedAppenderCreateRowMissingValues");
    }

    // A failed write leaves the column unwritten, so the caller can catch the error and finish the row.
    [Fact]
    public void CreateRowFinishedAfterFailedWriteIsWritten()
    {
        Command.CommandText = "CREATE TABLE managedAppenderCreateRowRetry(a VARCHAR, b INTEGER)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderCreateRowRetry"))
        {
            var row = appender.CreateRow();
            row.Invoking(r => r.AppendValue(DateTime.UtcNow))
                .Should().Throw<InvalidOperationException>()
                .WithMessage("Cannot write DateTime to Varchar column");

            row.AppendValue("completed").AppendValue((int?)1).EndRow();
        }

        VerifyOnlyCompletedRowWritten("managedAppenderCreateRowRetry");
    }

    // A collection that fails part way has already marked its earlier NULL items NULL, and retrying it
    // writes the same items again, so the retried values must not read back as NULL.
    [Theory]
    [InlineData("INTEGER[2]")]
    [InlineData("INTEGER[]")]
    public void CollectionFinishedAfterFailedWriteHasNoNullItems(string columnType)
    {
        var table = columnType.EndsWith("[]") ? "managedAppenderListRetry" : "managedAppenderArrayRetry";
        Command.CommandText = $"CREATE TABLE {table}(a {columnType}, b VARCHAR)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender(table))
        {
            var row = appender.CreateRow();
            row.Invoking(r => r.AppendValue(new List<object> { null, "bad" })).Should().Throw<InvalidOperationException>();

            row.AppendValue(new List<int> { 1, 2 }).AppendValue("retried").EndRow();
        }

        Command.CommandText = $"SELECT a, b FROM {table}";
        using var reader = Command.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.GetFieldValue<List<int?>>(0).Should().Equal(1, 2);
        reader.GetString(1).Should().Be("retried");
        reader.Read().Should().BeFalse();
    }

    // Same as above one level down: a NULL inner list or array, whose array items are marked NULL too.
    [Theory]
    [InlineData("INTEGER[][]")]
    [InlineData("INTEGER[2][2]")]
    public void NestedCollectionFinishedAfterFailedWriteHasNoNullItems(string columnType)
    {
        var table = columnType == "INTEGER[][]" ? "managedAppenderNestedListRetry" : "managedAppenderNestedArrayRetry";
        Command.CommandText = $"CREATE TABLE {table}(a {columnType}, b VARCHAR)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender(table))
        {
            var row = appender.CreateRow();
            row.Invoking(r => r.AppendValue(new List<object> { null, "bad" })).Should().Throw<InvalidOperationException>();

            row.AppendValue(new List<List<int>> { new() { 1, 2 }, new() { 3, 4 } }).AppendValue("retried").EndRow();
        }

        Command.CommandText = $"SELECT a, b FROM {table}";
        using var reader = Command.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.GetFieldValue<List<List<int?>>>(0).Should().BeEquivalentTo(
            new List<List<int?>> { new() { 1, 2 }, new() { 3, 4 } }, options => options.WithStrictOrdering());
        reader.GetString(1).Should().Be("retried");
        reader.Read().Should().BeFalse();
    }

    // A retry with more items than a list has room for grows the list's items. DuckDB keeps the NULLs the
    // failed attempt marked, so the retried values must still clear them after the list has grown.
    [Fact]
    public void ListFinishedAfterFailedWriteHasNoNullItemsAfterListGrows()
    {
        Command.CommandText = "CREATE TABLE managedAppenderListRetryGrows(a INTEGER[], b VARCHAR)";
        Command.ExecuteNonQuery();

        var items = Enumerable.Range(1, 3000).ToList();

        using (var appender = Connection.CreateAppender("managedAppenderListRetryGrows"))
        {
            var row = appender.CreateRow();
            row.Invoking(r => r.AppendValue(new List<object> { null, "bad" })).Should().Throw<InvalidOperationException>();

            row.AppendValue(items).AppendValue("retried").EndRow();
        }

        Command.CommandText = "SELECT a, b FROM managedAppenderListRetryGrows";
        using var reader = Command.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.GetFieldValue<List<int?>>(0).Should().Equal(items.Select(item => (int?)item));
        reader.GetString(1).Should().Be("retried");
        reader.Read().Should().BeFalse();
    }

    // Same for a list of arrays: growing the list also refreshes the array writer and its item writer.
    [Fact]
    public void ListOfArraysFinishedAfterFailedWriteHasNoNullItemsAfterListGrows()
    {
        Command.CommandText = "CREATE TABLE managedAppenderListOfArraysRetryGrows(a INTEGER[2][], b VARCHAR)";
        Command.ExecuteNonQuery();

        var items = Enumerable.Range(1, 3000).Select(item => new List<int> { item, item }).ToList();

        using (var appender = Connection.CreateAppender("managedAppenderListOfArraysRetryGrows"))
        {
            var row = appender.CreateRow();
            row.Invoking(r => r.AppendValue(new List<object> { null, "bad" })).Should().Throw<InvalidOperationException>();

            row.AppendValue(items).AppendValue("retried").EndRow();
        }

        Command.CommandText = "SELECT a, b FROM managedAppenderListOfArraysRetryGrows";
        using var reader = Command.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.GetFieldValue<List<List<int?>>>(0).Should().BeEquivalentTo(
            items.Select(item => item.Select(value => (int?)value).ToList()), options => options.WithStrictOrdering());
        reader.GetString(1).Should().Be("retried");
        reader.Read().Should().BeFalse();
    }

    // A caller that catches a failed write and moves on without finishing the row leaves it incomplete.
    // Creating the next row discards it and faults the appender, so the skipped row never reaches the
    // table, even with only fixed-width columns where it would not crash.
    [Fact]
    public void CreateRowAfterIncompleteRowFaultsAppender()
    {
        Command.CommandText = "CREATE TABLE managedAppenderSkippedRow(a INTEGER, b INTEGER)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderSkippedRow"))
        {
            appender.CreateRow().AppendValue((int?)1).AppendValue((int?)10).EndRow();

            var row = appender.CreateRow().AppendValue((int?)2);
            row.Invoking(r => r.AppendValue("bad")).Should().Throw<InvalidOperationException>();

            appender.Invoking(a => a.CreateRow()).Should().Throw<InvalidOperationException>()
                .WithMessage("The previous row has only 1 of 2 values*");

            appender.Invoking(a => a.CreateRow()).Should().Throw<InvalidOperationException>()
                .WithMessage("*cannot be reused*");
        }

        ReadIntegerPairs("managedAppenderSkippedRow").Should().Equal((1, 10));
    }

    [Fact]
    public void AppendRowAfterIncompleteRowFaultsAppender()
    {
        Command.CommandText = "CREATE TABLE managedAppenderAppendRowAfterIncomplete(a VARCHAR, b INTEGER)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderAppendRowAfterIncomplete"))
        {
            appender.CreateRow().AppendValue("completed").AppendValue((int?)1).EndRow();

            appender.CreateRow().AppendValue("discarded");

            appender.Invoking(a => a.AppendRow(row => row.AppendValue("after").AppendValue((int?)2)))
                .Should().Throw<InvalidOperationException>()
                .WithMessage("The previous row has only 1 of 2 values*");
        }

        VerifyOnlyCompletedRowWritten("managedAppenderAppendRowAfterIncomplete");
    }

    [Fact]
    public void DiscardedRowCannotBeWrittenTo()
    {
        Command.CommandText = "CREATE TABLE managedAppenderDiscardedRowReference(a VARCHAR, b INTEGER)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderDiscardedRowReference"))
        {
            appender.CreateRow().AppendValue("completed").AppendValue((int?)1).EndRow();

            var discarded = appender.CreateRow().AppendValue("discarded");

            appender.Invoking(a => a.CreateRow()).Should().Throw<InvalidOperationException>();

            discarded.Invoking(r => r.AppendValue((int?)2)).Should().Throw<IndexOutOfRangeException>();
        }

        VerifyOnlyCompletedRowWritten("managedAppenderDiscardedRowReference");
    }

    // Clear drops every row that has not been written yet, so an incomplete row is simply gone and the
    // appender stays usable.
    [Fact]
    public void ClearDiscardsIncompleteRowWithoutFault()
    {
        Command.CommandText = "CREATE TABLE managedAppenderClearIncomplete(a VARCHAR, b INTEGER)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderClearIncomplete"))
        {
            appender.CreateRow().AppendValue("discarded");

            appender.Clear();

            appender.CreateRow().AppendValue("completed").AppendValue((int?)1).EndRow();
        }

        VerifyOnlyCompletedRowWritten("managedAppenderClearIncomplete");
    }

    // The incomplete row is dropped on Dispose even when it sits in the last slot of a full chunk.
    [Fact]
    public void IncompleteRowInLastSlotOfChunkIsNotWritten()
    {
        Command.CommandText = "CREATE TABLE managedAppenderIncompleteLastSlot(a INTEGER, b VARCHAR)";
        Command.ExecuteNonQuery();

        var chunkSize = checked((int)DuckDBGlobalData.VectorSize);

        using (var appender = Connection.CreateAppender("managedAppenderIncompleteLastSlot"))
        {
            for (var index = 0; index < chunkSize - 1; index++)
            {
                appender.CreateRow().AppendValue((int?)index).AppendValue(index.ToString()).EndRow();
            }

            appender.CreateRow().AppendValue((int?)-1);
        }

        Command.CommandText = "SELECT a, b FROM managedAppenderIncompleteLastSlot ORDER BY rowid";
        using var reader = Command.ExecuteReader();

        for (var index = 0; index < chunkSize - 1; index++)
        {
            reader.Read().Should().BeTrue();
            reader.GetInt32(0).Should().Be(index);
            reader.GetString(1).Should().Be(index.ToString());
        }

        reader.Read().Should().BeFalse();
    }

    // The next row must check the incomplete row before taking a slot: with the incomplete row in the last
    // slot, taking a slot first would see a full chunk and flush it, incomplete row included.
    [Fact]
    public void CreateRowAfterIncompleteRowInLastSlotOfChunkDoesNotFlushIt()
    {
        Command.CommandText = "CREATE TABLE managedAppenderIncompleteLastSlotNextRow(a INTEGER, b VARCHAR)";
        Command.ExecuteNonQuery();

        var chunkSize = checked((int)DuckDBGlobalData.VectorSize);

        using (var appender = Connection.CreateAppender("managedAppenderIncompleteLastSlotNextRow"))
        {
            for (var index = 0; index < chunkSize - 1; index++)
            {
                appender.CreateRow().AppendValue((int?)index).AppendValue(index.ToString()).EndRow();
            }

            appender.CreateRow().AppendValue((int?)-1);

            appender.Invoking(a => a.CreateRow()).Should().Throw<InvalidOperationException>()
                .WithMessage("The previous row has only 1 of 2 values*");
        }

        Command.CommandText = "SELECT count(*), count(*) FILTER (WHERE a = -1) FROM managedAppenderIncompleteLastSlotNextRow";
        using var reader = Command.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.GetInt64(0).Should().Be(chunkSize - 1);
        reader.GetInt64(1).Should().Be(0);
    }

    // The incomplete row wrote part of a list before failing, which leaves unused items in the list's
    // child vector; DuckDB only reads the items that the written rows point to.
    [Fact]
    public void IncompleteRowWithPartialListIsNotWrittenOnDispose()
    {
        Command.CommandText = "CREATE TABLE managedAppenderIncompleteList(a INTEGER[], b VARCHAR)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderIncompleteList"))
        {
            appender.CreateRow().AppendValue(new List<int> { 1 }).AppendValue("completed").EndRow();

            var row = appender.CreateRow();
            row.Invoking(r => r.AppendValue(new List<object> { 5, "bad" })).Should().Throw<InvalidOperationException>();
        }

        Command.CommandText = "SELECT a, b FROM managedAppenderIncompleteList";
        using var reader = Command.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.GetFieldValue<List<int>>(0).Should().Equal(1);
        reader.GetString(1).Should().Be("completed");
        reader.Read().Should().BeFalse();
    }

    [Fact]
    public void IncompleteRowWithPartialArrayIsNotWrittenOnDispose()
    {
        Command.CommandText = "CREATE TABLE managedAppenderIncompleteArray(a INTEGER[2], b VARCHAR)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderIncompleteArray"))
        {
            appender.CreateRow().AppendValue(new List<int> { 1, 2 }).AppendValue("completed").EndRow();

            var row = appender.CreateRow();
            row.Invoking(r => r.AppendValue(new List<object> { null, "bad" })).Should().Throw<InvalidOperationException>();
        }

        Command.CommandText = "SELECT a, b FROM managedAppenderIncompleteArray";
        using var reader = Command.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.GetFieldValue<List<int>>(0).Should().Equal(1, 2);
        reader.GetString(1).Should().Be("completed");
        reader.Read().Should().BeFalse();
    }

    // EndRow only checks the row, so a row with every value is written even without it.
    [Fact]
    public void CompleteRowWithoutEndRowIsWritten()
    {
        Command.CommandText = "CREATE TABLE managedAppenderWithoutEndRow(a INTEGER, b INTEGER)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderWithoutEndRow"))
        {
            appender.CreateRow().AppendValue((int?)1).AppendValue((int?)10);
            appender.CreateRow().AppendValue((int?)2).AppendValue((int?)20);
        }

        ReadIntegerPairs("managedAppenderWithoutEndRow").Should().Equal((1, 10), (2, 20));
    }

    private List<(int, int)> ReadIntegerPairs(string table)
    {
        Command.CommandText = $"SELECT a, b FROM {table} ORDER BY rowid";
        using var reader = Command.ExecuteReader();

        var rows = new List<(int, int)>();
        while (reader.Read())
        {
            rows.Add((reader.GetInt32(0), reader.GetInt32(1)));
        }

        return rows;
    }

    private void VerifyOnlyCompletedRowWritten(string table)
    {
        Command.CommandText = $"SELECT a, b FROM {table} ORDER BY rowid";
        using var reader = Command.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.GetString(0).Should().Be("completed");
        reader.GetInt32(1).Should().Be(1);
        reader.Read().Should().BeFalse();
    }

    [Fact]
    public void AppendRowFailureDiscardsFailedRowAndCommitsCompletedRowsOnClose()
    {
        Command.CommandText = "CREATE TABLE managedAppenderThrownScopedRow(a INTEGER, b INTEGER[])";
        Command.ExecuteNonQuery();

        IDuckDBAppenderRow failedRow = null!;

        using (var appender = Connection.CreateAppender("managedAppenderThrownScopedRow"))
        {
            appender.AppendRow(row => row.AppendValue((int?)1).AppendValue(new[] { 1, 2 }));

            appender.Invoking(value => value.AppendRow(row =>
                {
                    failedRow = row;
                    row.AppendValue((int?)2).AppendValue(new[] { 3, 4 });
                    throw new InvalidOperationException("callback failed");
                }))
                .Should().Throw<InvalidOperationException>()
                .WithMessage("callback failed");

            failedRow.Should().NotBeNull();
            failedRow.Invoking(row => row.AppendValue((int?)99)).Should().Throw<IndexOutOfRangeException>();

            appender.Invoking(value => value.AppendRow(row => row.AppendValue((int?)3).AppendValue(new[] { 5, 6 })))
                .Should().Throw<InvalidOperationException>()
                .WithMessage("*cannot be reused*");

            appender.Invoking(value => value.CreateRow())
                .Should().Throw<InvalidOperationException>()
                .WithMessage("*cannot be reused*");

            appender.Invoking(value => value.Clear())
                .Should().Throw<InvalidOperationException>()
                .WithMessage("*cannot be reused*");

            // Close is still allowed on a faulted appender: it commits the rows completed before
            // the failure (the failed row was discarded).
            appender.Invoking(value => value.Close()).Should().NotThrow();
        }

        Command.CommandText = "SELECT a, b FROM managedAppenderThrownScopedRow ORDER BY a";
        using var reader = Command.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.GetInt32(0).Should().Be(1);
        reader.GetFieldValue<List<int>>(1).Should().Equal(1, 2);
        reader.Read().Should().BeFalse();
    }

    [Fact]
    public void AppendRowFailureSurfacesCompletedRowCommitErrorAtClose()
    {
        Command.CommandText = "CREATE TABLE managedAppenderFailedFinalization(a INTEGER UNIQUE)";
        Command.ExecuteNonQuery();
        Command.CommandText = "INSERT INTO managedAppenderFailedFinalization VALUES (1)";
        Command.ExecuteNonQuery();

        using var appender = Connection.CreateAppender("managedAppenderFailedFinalization");

        // This completed row duplicates the existing key; it stays buffered (uncommitted).
        appender.AppendRow(row => row.AppendValue((int?)1));

        // The failing row is dropped and the appender faults. The callback exception propagates
        // on its own - the failure itself does not commit anything.
        appender.Invoking(value => value.AppendRow(row =>
            {
                row.AppendValue((int?)2);
                throw new InvalidOperationException("callback failed");
            }))
            .Should().Throw<InvalidOperationException>()
            .WithMessage("callback failed");

        // Committing the completed row happens at Close, and that is where the constraint
        // violation surfaces.
        appender.Invoking(value => value.Close())
            .Should().Throw<DuckDBException>()
            .Which.ErrorType.Should().Be(DuckDBErrorType.Constraint);

        // Close already tore the appender down, so the using-block dispose is a no-op.
        appender.Invoking(value => value.Dispose()).Should().NotThrow();

        Command.CommandText = "SELECT count(*) FROM managedAppenderFailedFinalization";
        Command.ExecuteScalar().Should().Be(1);
    }

    [Fact]
    public void AppendRowFailureFlushesCompletedRowsAcrossDataChunks()
    {
        Command.CommandText = "CREATE TABLE managedAppenderFailedAcrossChunks(a INTEGER)";
        Command.ExecuteNonQuery();

        var completedRowCount = checked((int)DuckDBGlobalData.VectorSize + 3);

        using (var appender = Connection.CreateAppender("managedAppenderFailedAcrossChunks"))
        {
            for (var i = 0; i < completedRowCount; i++)
            {
                appender.AppendRow(i, static (row, value) => row.AppendValue(value));
            }

            appender.Invoking(value => value.AppendRow(completedRowCount, static (row, failedValue) =>
                {
                    row.AppendValue(failedValue);
                    throw new InvalidOperationException("callback failed");
                }))
                .Should().Throw<InvalidOperationException>()
                .WithMessage("callback failed");
        }

        Command.CommandText = """
                              SELECT count(*)::BIGINT, min(a), max(a), sum(a)::BIGINT
                              FROM managedAppenderFailedAcrossChunks
                              """;
        using var reader = Command.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.GetInt64(0).Should().Be(completedRowCount);
        reader.GetInt32(1).Should().Be(0);
        reader.GetInt32(2).Should().Be(completedRowCount - 1);
        reader.GetInt64(3).Should().Be((long)(completedRowCount - 1) * completedRowCount / 2);
    }

    [Fact]
    public void AppendRowFailureLeavesCompletedRowsInCallerTransaction()
    {
        Command.CommandText = "CREATE TABLE managedAppenderFailedTransaction(a INTEGER)";
        Command.ExecuteNonQuery();

        using (var transaction = Connection.BeginTransaction())
        {
            using (var appender = Connection.CreateAppender("managedAppenderFailedTransaction"))
            {
                appender.AppendRow(row => row.AppendValue((int?)1));

                appender.Invoking(value => value.AppendRow(row =>
                    {
                        row.AppendValue((int?)2);
                        throw new InvalidOperationException("callback failed");
                    }))
                    .Should().Throw<InvalidOperationException>()
                    .WithMessage("callback failed");
            }

            Command.CommandText = "SELECT count(*) FROM managedAppenderFailedTransaction";
            Command.ExecuteScalar().Should().Be(1);

            transaction.Rollback();
        }

        Command.CommandText = "SELECT count(*) FROM managedAppenderFailedTransaction";
        Command.ExecuteScalar().Should().Be(0);
    }

    [Fact]
    public void FlushFailureDoesNotAppendTheRefusedChunkOnDispose()
    {
        Command.CommandText = "CREATE TABLE managedAppenderFailedFlush(i INTEGER PRIMARY KEY)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderFailedFlush"))
        {
            // DuckDB checks the key when the appender flushes, every 204,800 rows, and a failed flush
            // drops every row appended since the previous flush. The second row repeats the first key.
            appender.Invoking(value =>
                {
                    for (var i = 0; i <= 300_000; i++)
                    {
                        value.AppendRow(i == 1 ? 0 : i, static (row, key) => row.AppendValue((int?)key));
                    }
                })
                .Should().Throw<DuckDBException>()
                .Which.ErrorType.Should().Be(DuckDBErrorType.Constraint);
        }

        Command.CommandText = "SELECT count(*) FROM managedAppenderFailedFlush";
        Command.ExecuteScalar().Should().Be(0);
    }

    [Fact]
    public void ClearAfterFlushFailureKeepsAppenderUsable()
    {
        Command.CommandText = "CREATE TABLE managedAppenderClearFailedFlush(i INTEGER PRIMARY KEY)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderClearFailedFlush"))
        {
            appender.Invoking(value =>
                {
                    for (var i = 0; i <= 300_000; i++)
                    {
                        value.AppendRow(i == 1 ? 0 : i, static (row, key) => row.AppendValue((int?)key));
                    }
                })
                .Should().Throw<DuckDBException>();

            appender.Clear();
            appender.AppendRow(row => row.AppendValue((int?)-1));
        }

        Command.CommandText = "SELECT i FROM managedAppenderClearFailedFlush";
        using var reader = Command.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.GetInt32(0).Should().Be(-1);
        reader.Read().Should().BeFalse();
    }

    [Fact]
    public void AppendRowWritesListValue()
    {
        Command.CommandText = "CREATE TABLE managedAppenderScopedListRow(a INTEGER, b INTEGER[])";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderScopedListRow"))
        {
            appender.AppendRow(row => row.AppendValue((int?)1).AppendValue(new[] { 1, 2 }));
        }

        Command.CommandText = "SELECT a, b FROM managedAppenderScopedListRow";
        using var reader = Command.ExecuteReader();
        reader.Read().Should().BeTrue();
        reader.GetInt32(0).Should().Be(1);
        reader.GetFieldValue<List<int>>(1).Should().Equal(1, 2);
        reader.Read().Should().BeFalse();
    }

    [Fact]
    public void AppendRowRejectsReentrantAppenderUseAndFaultsAppender()
    {
        Command.CommandText = "CREATE TABLE managedAppenderReentrantScopedRow(a INTEGER)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("managedAppenderReentrantScopedRow"))
        {
            appender.Invoking(value => value.AppendRow(row =>
                {
                    row.AppendValue((int?)1);
                    value.AppendRow(nested => nested.AppendValue((int?)2));
                }))
                .Should().Throw<InvalidOperationException>()
                .WithMessage("*inside an AppendRow callback");

            appender.Invoking(value => value.AppendRow(row => row.AppendValue((int?)3)))
                .Should().Throw<InvalidOperationException>()
                .WithMessage("*cannot be reused*");
        }

        Command.CommandText = "SELECT a FROM managedAppenderReentrantScopedRow";
        using var reader = Command.ExecuteReader();
        reader.Read().Should().BeFalse();
    }

    [Fact]
    public void ClearAppender()
    {
        Command.CommandText = "CREATE OR REPLACE TABLE tbl_empty (i INT DEFAULT 4, j INT, k INT DEFAULT 30)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("tbl_empty"))
        {
            for (int i = 0; i < 10_000; i++)
            {
                appender.CreateRow().AppendValue((int?)2).AppendValue((int?)2).AppendDefault().EndRow();
            }

            appender.Clear();
        }

        Command.CommandText = "Select count(*) from tbl_empty";
        var count = Command.ExecuteScalar();
        count.Should().Be(0);
    }


    [Fact]
    public void ClearAppenderAddMoreData()
    {
        Command.CommandText = "CREATE OR REPLACE TABLE tbl_empty (i INT DEFAULT 4, j INT, k INT DEFAULT 30)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("tbl_empty"))
        {
            for (int i = 0; i < 10_000; i++)
            {
                appender.CreateRow().AppendValue((int?)2).AppendValue((int?)2).AppendDefault().EndRow();
            }

            appender.Clear();

            for (int i = 0; i < 5_000; i++)
            {
                appender.CreateRow().AppendValue((int?)3).AppendValue((int?)3).AppendDefault().EndRow();
            }
        }

        Command.CommandText = "Select count(*) from tbl_empty";
        var count = Command.ExecuteScalar();
        count.Should().Be(5000);
    }

    [Fact]
    public void AppenderWithEnum()
    {
        Command.CommandText = "CREATE TYPE mood AS ENUM ('happy', 'sad', 'neutral');";
        Command.ExecuteNonQuery();

        Command.CommandText = "CREATE TABLE managedAppenderEnumChunkBoundary (id INTEGER, feeling mood);";
        Command.ExecuteNonQuery();

        var moods = new[] { "happy", "sad", "neutral" };

        // Append more than 2048 rows (VectorSize) to trigger writer recreation across the chunk boundary
        const int rows = 2049;
        using (var appender = Connection.CreateAppender("managedAppenderEnumChunkBoundary"))
        {
            for (int i = 0; i < rows; i++)
            {
                appender.CreateRow()
                    .AppendValue(i)
                    .AppendValue(moods[i % moods.Length])
                    .EndRow();
            }
        }

        Command.CommandText = "SELECT id, feeling::VARCHAR FROM managedAppenderEnumChunkBoundary ORDER BY id";
        using var reader = Command.ExecuteReader();

        for (int i = 0; i < rows; i++)
        {
            reader.Read().Should().BeTrue();
            reader.GetInt32(0).Should().Be(i);
            reader.GetString(1).Should().Be(moods[i % moods.Length]);
        }

        reader.Read().Should().BeFalse();
    }

    private static string GetCreateEnumTypeSql(string enumName, string enumValueNamePrefix, int count)
    {
        var stringBuilder = new StringBuilder();
        stringBuilder.AppendFormat(CultureInfo.InvariantCulture, "CREATE TYPE {0} AS ENUM(", enumName);

        for (int i = 1; i <= count; i++)
        {
            if (i > 1)
            {
                stringBuilder.Append(',');
            }

            stringBuilder.Append('\'');
            stringBuilder.Append(enumValueNamePrefix);
            stringBuilder.Append(i);
            stringBuilder.Append('\'');
        }

        stringBuilder.Append(");");
        return stringBuilder.ToString();
    }

    private static string GetQualifiedObjectName(params string[] parts) =>
        string.Join('.', parts.
            Where(p => !string.IsNullOrWhiteSpace(p)).
            Select(p => '"' + p + '"')
        );

    private enum TestEnum1
    {
        Test1 = 0,
        Test2 = 1,
        Test3 = 2,
    }

    private enum TestEnum2 : short
    {
        Test327 = 326,
        Test1000 = 999,
    }

    private enum TestEnum3 : ulong
    {
        Test6699 = 6698,
        Test100000 = 99999,
    }

    private enum EnumNotValidValueTestEnum
    {
        NotValid = 12345,
    }

    // Each date or timestamp used to allocate several hundred bytes, because the infinity checks compared structs
    // through ValueType.Equals.
    [Fact]
    public void AppendingDatesAndTimestampsDoesNotAllocatePerValue()
    {
        Command.CommandText = "CREATE TABLE managedAppenderDateAllocations(a TIMESTAMP, b DATE, c DATE, d TIMESTAMPTZ)";
        Command.ExecuteNonQuery();

        const int rows = 20_000;
        var dateTime = new DateTime(2024, 1, 15, 12, 30, 45);
        var state = (DateTime: (DateTime?)dateTime, DateOnly: (DateOnly?)DateOnly.FromDateTime(dateTime), Offset: (DateTimeOffset?)new DateTimeOffset(dateTime, TimeSpan.Zero));

        using var appender = Connection.CreateAppender("managedAppenderDateAllocations");

        long Append()
        {
            var before = GC.GetAllocatedBytesForCurrentThread();

            for (var i = 0; i < rows; i++)
            {
                appender.AppendRow(state, static (row, value) => row.AppendValue(value.DateTime).AppendValue(value.DateTime).AppendValue(value.DateOnly).AppendValue(value.Offset));
            }

            return GC.GetAllocatedBytesForCurrentThread() - before;
        }

        // The first pass pays for one-time allocations such as the cached delegate.
        Append();

        // Before the fix this was about 2,400 bytes per row. A Release build allocates nothing; a Debug build
        // boxes each value once in WriteValue, about 100 bytes per row here, so the limit leaves room for that.
        Append().Should().BeLessThan(rows * 500);
    }
}
