using DuckDB.NET.Data.Common;

namespace DuckDB.NET.Test;

// A STRUCT is appended from a dictionary. The expected values are SQL literals that DuckDB casts to the type of the
// column and compares itself, so that nothing here depends on how the reader reads a struct.
public class DuckDBManagedAppenderStructTests(DuckDBDatabaseFixture db) : DuckDBTestBase(db)
{
    private static readonly int BatchSize = (int)DuckDBGlobalData.VectorSize;

    [Fact]
    public void KeysInAnotherOrder()
    {
        VerifyRows("struct_key_order", "STRUCT(a INTEGER, b VARCHAR)",
            [new() { ["b"] = "one", ["a"] = 1 }, new() { ["a"] = 2, ["b"] = "two" }],
            "{'a': 1, 'b': 'one'}", "{'a': 2, 'b': 'two'}");
    }

    [Fact]
    public void KeysInAnotherCase()
    {
        VerifyRows("struct_key_case", "STRUCT(First INTEGER, second VARCHAR)",
            [new() { ["fIRST"] = 1, ["SECOND"] = "one" }],
            "{'First': 1, 'second': 'one'}");
    }

    [Fact]
    public void AMissingKeyIsNull()
    {
        VerifyRows("struct_missing_key", "STRUCT(a INTEGER, b VARCHAR, c INTEGER[])",
            [new() { ["a"] = 1 }, new() { ["b"] = "two", ["c"] = new List<int> { 2 } }, new()],
            "{'a': 1, 'b': NULL, 'c': NULL}", "{'a': NULL, 'b': 'two', 'c': [2]}", "{'a': NULL, 'b': NULL, 'c': NULL}");
    }

    [Fact]
    public void ANullValueIsNull()
    {
        VerifyRows("struct_null_value", "STRUCT(a INTEGER, b VARCHAR)",
            [new() { ["a"] = null, ["b"] = "one" }, new() { ["a"] = 2, ["b"] = null }],
            "{'a': NULL, 'b': 'one'}", "{'a': 2, 'b': NULL}");
    }

    [Fact]
    public void ANullDictionaryIsANullStruct()
    {
        VerifyRows("struct_null_dictionary", "STRUCT(a INTEGER, b VARCHAR)",
            [new() { ["a"] = 1, ["b"] = "one" }, null, new() { ["a"] = 3, ["b"] = "three" }],
            "{'a': 1, 'b': 'one'}", "NULL", "{'a': 3, 'b': 'three'}");
    }

    [Fact]
    public void AppendNullValueIsANullStruct()
    {
        CreateTable("struct_append_null", "STRUCT(a INTEGER, b VARCHAR)");

        using (var appender = Connection.CreateAppender("struct_append_null"))
        {
            appender.CreateRow().AppendNullValue().EndRow();
            appender.CreateRow().AppendValue(new Dictionary<string, object> { ["a"] = 2, ["b"] = "two" }).EndRow();
        }

        VerifyTable("struct_append_null", "STRUCT(a INTEGER, b VARCHAR)", "NULL", "{'a': 2, 'b': 'two'}");
    }

    [Fact]
    public void TheFieldsOfANullStructAreNull()
    {
        CreateTable("struct_null_fields", "STRUCT(a INTEGER, l INTEGER[], n STRUCT(x VARCHAR), f INTEGER[2])");

        using (var appender = Connection.CreateAppender("struct_null_fields"))
        {
            appender.CreateRow().AppendNullValue().EndRow();
            appender.CreateRow().AppendValue((Dictionary<string, object>)null).EndRow();
        }

        QueryScalar<long>("SELECT count(*) FROM struct_null_fields WHERE s IS NULL AND s.a IS NULL AND s.l IS NULL AND s.n IS NULL AND s.n.x IS NULL AND s.f IS NULL AND s.f[1] IS NULL")
            .Should().Be(2);
    }

    [Fact]
    public void ADictionaryOfAValueType()
    {
        CreateTable("struct_int_dictionary", "STRUCT(a INTEGER, b INTEGER)");

        using (var appender = Connection.CreateAppender("struct_int_dictionary"))
        {
            appender.CreateRow().AppendValue(new Dictionary<string, int> { ["a"] = 1, ["b"] = 2 }).EndRow();
            appender.CreateRow().AppendValue(new Dictionary<string, int?> { ["a"] = null, ["b"] = 4 }).EndRow();
        }

        VerifyTable("struct_int_dictionary", "STRUCT(a INTEGER, b INTEGER)", "{'a': 1, 'b': 2}", "{'a': NULL, 'b': 4}");
    }

    [Fact]
    public void AStructBetweenOtherColumns()
    {
        Command.CommandText = "CREATE TABLE struct_among_columns (amount INTEGER, s STRUCT(a INTEGER), name VARCHAR)";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("struct_among_columns"))
        {
            appender.CreateRow().AppendValue((int?)1).AppendValue(new Dictionary<string, object> { ["a"] = 10 }).AppendValue("one").EndRow();
        }

        QueryScalar<long>("SELECT count(*) FROM struct_among_columns WHERE amount = 1 AND s = {'a': 10} AND name = 'one'").Should().Be(1);
    }

    [Fact]
    public void BooleanField() => VerifyField("struct_boolean", "BOOLEAN", true, "true");

    [Fact]
    public void TinyIntField() => VerifyField("struct_tinyint", "TINYINT", sbyte.MinValue, "-128");

    [Fact]
    public void SmallIntField() => VerifyField("struct_smallint", "SMALLINT", short.MinValue, "-32768");

    [Fact]
    public void IntegerField() => VerifyField("struct_integer", "INTEGER", int.MinValue, "-2147483648");

    [Fact]
    public void BigIntField() => VerifyField("struct_bigint", "BIGINT", long.MaxValue, "9223372036854775807");

    [Fact]
    public void UTinyIntField() => VerifyField("struct_utinyint", "UTINYINT", byte.MaxValue, "255");

    [Fact]
    public void USmallIntField() => VerifyField("struct_usmallint", "USMALLINT", ushort.MaxValue, "65535");

    [Fact]
    public void UIntegerField() => VerifyField("struct_uinteger", "UINTEGER", uint.MaxValue, "4294967295");

    [Fact]
    public void UBigIntField() => VerifyField("struct_ubigint", "UBIGINT", ulong.MaxValue, "18446744073709551615");

    [Fact]
    public void HugeIntField() => VerifyField("struct_hugeint", "HUGEINT", -BigInteger.Pow(10, 30), "-1000000000000000000000000000000");

    [Fact]
    public void UHugeIntField() => VerifyField("struct_uhugeint", "UHUGEINT", UInt128.MaxValue, "'340282366920938463463374607431768211455'");

    [Fact]
    public void FloatField() => VerifyField("struct_float", "FLOAT", 1.5f, "1.5");

    [Fact]
    public void DoubleField() => VerifyField("struct_double", "DOUBLE", -2.25d, "-2.25");

    // One for each integer that DuckDB stores a DECIMAL as.
    [Theory]
    [InlineData("4,2", "12.34")]
    [InlineData("9,3", "-123456.789")]
    [InlineData("18,4", "12345678901234.5678")]
    [InlineData("38,10", "-123456789012345678.0123456789")]
    public void DecimalField(string widthAndScale, string value)
    {
        VerifyField($"struct_decimal_{widthAndScale.Replace(',', '_')}", $"DECIMAL({widthAndScale})",
            decimal.Parse(value, System.Globalization.CultureInfo.InvariantCulture), $"'{value}'");
    }

    [Fact]
    public void ShortVarcharField() => VerifyField("struct_varchar_short", "VARCHAR", "short", "'short'");

    [Fact]
    public void LongVarcharField() => VerifyField("struct_varchar_long", "VARCHAR", "a string of more than twelve bytes, ü", "'a string of more than twelve bytes, ü'");

    [Fact]
    public void BlobField() => VerifyField("struct_blob", "BLOB", new byte[] { 0, 1, 0xAB, 0xFF }, @"'\x00\x01\xAB\xFF'::BLOB");

    [Fact]
    public void UuidField() => VerifyField("struct_uuid", "UUID", Guid.Parse("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"), "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'");

    [Fact]
    public void EnumFieldFromAString()
    {
        CreateEnum("struct_enum_from_string");
        VerifyField("struct_enum_string", "struct_enum_from_string", "green", "'green'");
    }

    [Fact]
    public void EnumFieldFromACSharpEnum()
    {
        CreateEnum("struct_enum_from_csharp");
        VerifyField("struct_enum_csharp", "struct_enum_from_csharp", Color.Blue, "'blue'");
    }

    [Fact]
    public void DateField() => VerifyField("struct_date", "DATE", new DateOnly(2024, 2, 29), "'2024-02-29'");

    [Fact]
    public void TimeField() => VerifyField("struct_time", "TIME", new TimeOnly(12, 34, 56, 789), "'12:34:56.789'");

    [Fact]
    public void TimeTzField() => VerifyField("struct_timetz", "TIMETZ", new DateTimeOffset(2024, 2, 29, 12, 34, 56, TimeSpan.FromHours(2)), "'12:34:56+02'");

    [Fact]
    public void TimestampField() => VerifyField("struct_timestamp", "TIMESTAMP", new DateTime(2024, 2, 29, 12, 34, 56, 789), "'2024-02-29 12:34:56.789'");

    [Fact]
    public void TimestampSecondsField() => VerifyField("struct_timestamp_s", "TIMESTAMP_S", new DateTime(2024, 2, 29, 12, 34, 56), "'2024-02-29 12:34:56'");

    [Fact]
    public void TimestampMillisecondsField() => VerifyField("struct_timestamp_ms", "TIMESTAMP_MS", new DateTime(2024, 2, 29, 12, 34, 56, 789), "'2024-02-29 12:34:56.789'");

    [Fact]
    public void TimestampNanosecondsField() => VerifyField("struct_timestamp_ns", "TIMESTAMP_NS", new DateTime(2024, 2, 29, 12, 34, 56, 789), "'2024-02-29 12:34:56.789'");

    [Fact]
    public void TimestampTzField() => VerifyField("struct_timestamptz", "TIMESTAMPTZ", new DateTimeOffset(2024, 2, 29, 12, 34, 56, TimeSpan.FromHours(2)), "'2024-02-29 12:34:56+02'");

    [Fact]
    public void IntervalField() => VerifyField("struct_interval", "INTERVAL", new TimeSpan(3, 4, 5, 6), "INTERVAL '3 days 04:05:06'");

    [Fact]
    public void NestedStructField()
    {
        VerifyRows("struct_nested", "STRUCT(a INTEGER, n STRUCT(x VARCHAR, d STRUCT(y INTEGER)))",
            [
                new() { ["a"] = 1, ["n"] = new Dictionary<string, object> { ["x"] = "one", ["d"] = new Dictionary<string, object> { ["y"] = 10 } } },
                new() { ["a"] = 2, ["n"] = new Dictionary<string, object> { ["x"] = "two", ["d"] = null } },
                new() { ["a"] = 3, ["n"] = null },
                null,
                new() { ["a"] = 5, ["n"] = new Dictionary<string, object> { ["X"] = "five", ["D"] = new Dictionary<string, object> { ["Y"] = 50 } } },
            ],
            "{'a': 1, 'n': {'x': 'one', 'd': {'y': 10}}}",
            "{'a': 2, 'n': {'x': 'two', 'd': NULL}}",
            "{'a': 3, 'n': NULL}",
            "NULL",
            "{'a': 5, 'n': {'x': 'five', 'd': {'y': 50}}}");
    }

    [Fact]
    public void ListField()
    {
        VerifyRows("struct_list_field", "STRUCT(a INTEGER, l INTEGER[])",
            [
                new() { ["a"] = 1, ["l"] = new List<int> { 1, 2, 3 } },
                new() { ["a"] = 2, ["l"] = null },
                null,
                new() { ["a"] = 4, ["l"] = new List<int>() },
                new() { ["a"] = 5, ["l"] = new List<int?> { 4, null } },
            ],
            "{'a': 1, 'l': [1, 2, 3]}", "{'a': 2, 'l': NULL}", "NULL", "{'a': 4, 'l': []}", "{'a': 5, 'l': [4, NULL]}");
    }

    [Fact]
    public void ArrayField()
    {
        VerifyRows("struct_array_field", "STRUCT(a INTEGER, f INTEGER[2])",
            [
                new() { ["a"] = 1, ["f"] = new List<int> { 1, 2 } },
                new() { ["a"] = 2, ["f"] = null },
                null,
                new() { ["a"] = 4, ["f"] = new List<int?> { null, 8 } },
            ],
            "{'a': 1, 'f': [1, 2]}", "{'a': 2, 'f': NULL}", "NULL", "{'a': 4, 'f': [NULL, 8]}");
    }

    [Fact]
    public void ListOfStructsField()
    {
        VerifyRows("struct_list_of_structs_field", "STRUCT(l STRUCT(x INTEGER, t VARCHAR[])[])",
            [
                new()
                {
                    ["l"] = new List<Dictionary<string, object>>
                    {
                        new() { ["x"] = 1, ["t"] = new List<string> { "a", null } }, null, new() { ["x"] = 3 }
                    }
                },
                null,
                new() { ["l"] = new List<Dictionary<string, object>> { new() { ["t"] = new List<string> { "b" } } } },
            ],
            "{'l': [{'x': 1, 't': ['a', NULL]}, NULL, {'x': 3, 't': NULL}]}", "NULL", "{'l': [{'x': NULL, 't': ['b']}]}");
    }

    [Fact]
    public void ListOfStructsColumn()
    {
        CreateTable("struct_list_column", "STRUCT(a INTEGER, b VARCHAR)[]");

        using (var appender = Connection.CreateAppender("struct_list_column"))
        {
            appender.CreateRow().AppendValue(new List<Dictionary<string, object>>
            {
                new() { ["a"] = 1, ["b"] = "one" }, null, new() { ["b"] = "three" }
            }).EndRow();
            appender.CreateRow().AppendNullValue().EndRow();
            appender.CreateRow().AppendValue(new List<Dictionary<string, object>>()).EndRow();
            appender.CreateRow().AppendValue(new List<Dictionary<string, object>> { new() { ["a"] = 4, ["b"] = "four" } }).EndRow();
        }

        VerifyTable("struct_list_column", "STRUCT(a INTEGER, b VARCHAR)[]",
            "[{'a': 1, 'b': 'one'}, NULL, {'a': NULL, 'b': 'three'}]", "NULL", "[]", "[{'a': 4, 'b': 'four'}]");
    }

    [Fact]
    public void ArrayOfStructsColumn()
    {
        CreateTable("struct_array_column", "STRUCT(a INTEGER, l INTEGER[])[2]");

        using (var appender = Connection.CreateAppender("struct_array_column"))
        {
            appender.CreateRow().AppendValue(new List<Dictionary<string, object>> { new() { ["a"] = 1, ["l"] = new List<int> { 1, 2 } }, null }).EndRow();
            appender.CreateRow().AppendNullValue().EndRow();
            appender.CreateRow().AppendValue(new List<Dictionary<string, object>> { new() { ["a"] = 5 }, new() { ["a"] = 6, ["l"] = new List<int> { 6 } } }).EndRow();
        }

        VerifyTable("struct_array_column", "STRUCT(a INTEGER, l INTEGER[])[2]",
            "[{'a': 1, 'l': [1, 2]}, NULL]", "NULL", "[{'a': 5, 'l': NULL}, {'a': 6, 'l': [6]}]");
    }

    // Three structs per row take the list past its first reservation in every full batch, and DuckDB then moves the
    // vectors of all fields. Without InitializeWriter on each field, what is written afterwards goes to the old memory.
    [Fact]
    public void ListOfStructsKeepsItsValuesAfterItGrows()
    {
        const string type = "STRUCT(a INTEGER, t VARCHAR, l INTEGER[], f INTEGER[2], n STRUCT(x INTEGER, m INTEGER[]))[]";
        var rowCount = BatchSize * 2 + 100;

        CreateTable("struct_list_growth", type);

        using (var appender = Connection.CreateAppender("struct_list_growth"))
        {
            for (var i = 0; i < rowCount; i++)
            {
                appender.CreateRow().AppendValue(new List<Dictionary<string, object>> { CreateItem(i, 0), i % 7 == 0 ? null : CreateItem(i, 1), CreateItem(i, 2) }).EndRow();
            }
        }

        QueryScalar<long>("SELECT count(*) FROM struct_list_growth").Should().Be(rowCount);

        QueryScalar<long>($"""
                           SELECT count(*) FROM (SELECT rowid::INTEGER AS i, s FROM struct_list_growth)
                           WHERE s IS DISTINCT FROM CAST([{Literal(0)}, CASE WHEN i % 7 = 0 THEN NULL ELSE {Literal(1)} END, {Literal(2)}] AS {type})
                           """).Should().Be(0);

        static Dictionary<string, object> CreateItem(int i, int k) => new()
        {
            ["a"] = i + k,
            ["t"] = $"a longer text {i + k}",
            ["l"] = new List<int> { i, k },
            ["f"] = new List<int> { k, i },
            ["n"] = i % 5 == 0 ? null : new Dictionary<string, object> { ["x"] = i - k, ["m"] = new List<int?> { i, null, k } },
        };

        // The same item in SQL, where i is the row.
        static string Literal(int k) => $"{{'a': i + {k}, 't': 'a longer text ' || (i + {k}), 'l': [i, {k}], 'f': [{k}, i], 'n': CASE WHEN i % 5 = 0 THEN NULL ELSE {{'x': i - {k}, 'm': [i, NULL, {k}]}} END}}";
    }

    // The last two rows of a batch and the first two of the next are NULL, and so are rows inside both batches.
    [Fact]
    public void NullStructsWithAListFieldAroundABatchBoundary()
    {
        const string type = "STRUCT(a INTEGER, l VARCHAR[])";
        var rowCount = BatchSize * 2;

        CreateTable("struct_null_boundary", type);

        using (var appender = Connection.CreateAppender("struct_null_boundary"))
        {
            for (var i = 0; i < rowCount; i++)
            {
                var isNull = i % 100 == 50 || (i >= BatchSize - 2 && i < BatchSize + 2);
                appender.CreateRow().AppendValue(isNull ? null : new Dictionary<string, object> { ["a"] = i, ["l"] = new List<string> { $"item {i}", null } }).EndRow();
            }
        }

        QueryScalar<long>("SELECT count(*) FROM struct_null_boundary").Should().Be(rowCount);

        QueryScalar<long>($$"""
                           SELECT count(*) FROM (SELECT rowid::INTEGER AS i, s FROM struct_null_boundary)
                           WHERE s IS DISTINCT FROM CAST(CASE WHEN i % 100 = 50 OR (i >= {{BatchSize}} - 2 AND i < {{BatchSize}} + 2) THEN NULL
                                                              ELSE {'a': i, 'l': ['item ' || i, NULL]} END AS {{type}})
                           """).Should().Be(0);
    }

    [Fact]
    public void AnUnknownKeyIsRefused()
    {
        VerifyRefused("struct_unknown_key", new Dictionary<string, object> { ["a"] = 9, ["other"] = 9 }, "*\"other\"*Struct*a, l, b*");
    }

    [Fact]
    public void AKeyThatIsNotAStringIsRefused()
    {
        VerifyRefused("struct_int_key", new Dictionary<int, object> { [1] = 9 }, "*\"1\"*Struct*");
    }

    [Fact]
    public void TwoKeysForOneFieldAreRefused()
    {
        VerifyRefused("struct_duplicate_key", new Dictionary<string, object> { ["a"] = 9, ["A"] = 8 }, "*\"A\"*Struct*");
    }

    // The list is written before the value of b fails.
    [Fact]
    public void AValueOfTheWrongTypeIsRefused()
    {
        VerifyRefused("struct_wrong_value", new Dictionary<string, object> { ["a"] = null, ["l"] = new List<int?> { 9, null }, ["b"] = "text" },
            "Cannot write String to Integer column");
    }

    [Fact]
    public void AListIsRefusedInAStructColumn()
    {
        VerifyRefused("struct_from_list", new List<int> { 1, 2 }, "Cannot write List`1 to Struct column");
    }

    [Fact]
    public void AStructWithAUnionFieldIsRefused()
    {
        VerifyColumnRefused("struct_union_field", "STRUCT(a INTEGER, u UNION(i INTEGER, t VARCHAR))", "Writing Union to data chunk is not yet supported");
    }

    [Fact]
    public void AStructWithAVariantFieldIsRefused()
    {
        VerifyColumnRefused("struct_variant_field", "STRUCT(a INTEGER, v VARIANT)", "Writing Variant to data chunk is not yet supported");
    }

    [Theory]
    [InlineData("struct_union_list_field", "UNION(i INTEGER)[]", "Union")]
    [InlineData("struct_union_array_field", "UNION(i INTEGER)[2]", "Union")]
    [InlineData("struct_union_nested_list_field", "UNION(i INTEGER)[2][]", "Union")]
    [InlineData("struct_variant_list_field", "VARIANT[]", "Variant")]
    public void AStructWithAListOfAnUnsupportedTypeIsRefused(string table, string fieldType, string refusedType)
    {
        VerifyColumnRefused(table, $"STRUCT(a INTEGER, u {fieldType})", $"Writing {refusedType} to data chunk is not yet supported");
    }

    // DuckDB takes these as two fields, and a key could mean either.
    [Fact]
    public void FieldNamesThatDifferOnlyInCaseAreRefused()
    {
        CreateTable("struct_ambiguous_fields", "STRUCT(\"É\" INTEGER, \"é\" INTEGER)");

        using var appender = Connection.CreateAppender("struct_ambiguous_fields");

        appender.Invoking(app => app.CreateRow()).Should().Throw<InvalidOperationException>().WithMessage("*\"é\"*only in case");
    }

    private void VerifyColumnRefused(string table, string columnType, string message)
    {
        CreateTable(table, columnType);

        using var appender = Connection.CreateAppender(table);

        appender.Invoking(app => app.CreateRow()).Should().Throw<NotImplementedException>().WithMessage(message);
    }

    // The value is refused, and the same row then takes another one.
    private void VerifyRefused<T>(string table, IEnumerable<T> refused, string message)
    {
        const string type = "STRUCT(a INTEGER, l INTEGER[], b INTEGER)";
        CreateTable(table, type);

        using (var appender = Connection.CreateAppender(table))
        {
            var row = appender.CreateRow();

            row.Invoking(r => r.AppendValue(refused)).Should().Throw<InvalidOperationException>().WithMessage(message);

            row.AppendValue(new Dictionary<string, object> { ["a"] = 1, ["l"] = new List<int> { 1, 2 }, ["b"] = 3 }).EndRow();
            appender.CreateRow().AppendValue(new Dictionary<string, object> { ["l"] = new List<int> { 4 } }).EndRow();
        }

        VerifyTable(table, type, "{'a': 1, 'l': [1, 2], 'b': 3}", "{'a': NULL, 'l': [4], 'b': NULL}");
    }

    // A value, a NULL and the value again, so that a value stored at the wrong place shows.
    private void VerifyField(string table, string fieldType, object value, string literal)
    {
        VerifyRows(table, $"STRUCT(v {fieldType}, i INTEGER)",
            [new() { ["v"] = value, ["i"] = 1 }, new() { ["v"] = null, ["i"] = 2 }, new() { ["v"] = value, ["i"] = 3 }],
            $"{{'v': {literal}, 'i': 1}}", "{'v': NULL, 'i': 2}", $"{{'v': {literal}, 'i': 3}}");
    }

    private void VerifyRows(string table, string columnType, Dictionary<string, object>[] rows, params string[] expected)
    {
        CreateTable(table, columnType);

        using (var appender = Connection.CreateAppender(table))
        {
            foreach (var row in rows)
            {
                appender.CreateRow().AppendValue(row).EndRow();
            }
        }

        VerifyTable(table, columnType, expected);
    }

    // Row i has to be the literal expected[i], cast to the type of the column.
    private void VerifyTable(string table, string columnType, params string[] expected)
    {
        var comparisons = expected.Select(literal => $"s IS NOT DISTINCT FROM CAST({literal} AS {columnType})");

        Command.CommandText = $"SELECT s::VARCHAR, {string.Join(", ", comparisons)} FROM {table} ORDER BY rowid";
        using var reader = Command.ExecuteReader();

        for (var row = 0; row < expected.Length; row++)
        {
            reader.Read().Should().BeTrue();

            var stored = reader.IsDBNull(0) ? "NULL" : reader.GetString(0);
            reader.GetBoolean(row + 1).Should().BeTrue("row {0} should be {1} and is {2}", row, expected[row], stored);
        }

        reader.Read().Should().BeFalse();
    }

    private void CreateTable(string table, string columnType)
    {
        Command.CommandText = $"CREATE TABLE {table} (s {columnType})";
        Command.ExecuteNonQuery();
    }

    private void CreateEnum(string name)
    {
        Command.CommandText = $"CREATE TYPE {name} AS ENUM ('red', 'green', 'blue')";
        Command.ExecuteNonQuery();
    }

    private T QueryScalar<T>(string query)
    {
        Command.CommandText = query;
        return (T)Command.ExecuteScalar();
    }

    private enum Color
    {
        Red = 0,
        Green = 1,
        Blue = 2,
    }
}
