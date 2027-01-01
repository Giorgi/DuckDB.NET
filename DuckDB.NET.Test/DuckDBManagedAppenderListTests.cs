using DuckDB.NET.Data.Common;

namespace DuckDB.NET.Test;

public class DuckDBManagedAppenderListTests(DuckDBDatabaseFixture db) : DuckDBTestBase(db)
{
    [Fact]
    public void ListValuesBool()
    {
        ListValuesInternal("Bool", faker => faker.Random.Bool());
    }

    [Fact]
    public void ListValuesBoolNullable()
    {
        ListValuesInternal("Bool", faker => faker.Random.Bool().OrNull(faker));
    }

    [Fact]
    public void ListValuesSByte()
    {
        ListValuesInternal("TinyInt", faker => faker.Random.SByte());
    }

    [Fact]
    public void ListValuesSByteNullable()
    {
        ListValuesInternal("TinyInt", faker => faker.Random.SByte().OrNull(faker));
    }

    [Fact]
    public void ListValuesShort()
    {
        ListValuesInternal("SmallInt", faker => faker.Random.Short());
    }

    [Fact]
    public void ListValuesShortNullable()
    {
        ListValuesInternal("SmallInt", faker => faker.Random.Short().OrNull(faker));
    }

    [Fact]
    public void ListValuesInt()
    {
        ListValuesInternal("Integer", faker => faker.Random.Int());
    }
    
    [Fact]
    public void ListValuesIntNullable()
    {
        ListValuesInternal("Integer", faker => faker.Random.Int().OrNull(faker));
    }

    [Fact]
    public void ListValuesLong()
    {
        ListValuesInternal("BigInt", faker => faker.Random.Long());
    }

    [Fact]
    public void ListValuesLongNullable()
    {
        ListValuesInternal("BigInt", faker => faker.Random.Long().OrNull(faker));
    }

    [Fact]
    public void ListValuesHugeInt()
    {
        ListValuesInternal("HugeInt", faker => BigInteger.Subtract(DuckDBHugeInt.HugeIntMaxValue, faker.Random.Int(min: 0)));
    }

    [Fact]
    public void ListValuesByte()
    {
        ListValuesInternal("UTinyInt", faker => faker.Random.Byte());
    }

    [Fact]
    public void ListValuesByteNullable()
    {
        ListValuesInternal("UTinyInt", faker => faker.Random.Byte().OrNull(faker));
    }

    [Fact]
    public void ListValuesUShort()
    {
        ListValuesInternal("USmallInt", faker => faker.Random.UShort());
    }

    [Fact]
    public void ListValuesUShortNullable()
    {
        ListValuesInternal("USmallInt", faker => faker.Random.UShort().OrNull(faker));
    }

    [Fact]
    public void ListValuesUInt()
    {
        ListValuesInternal("UInteger", faker => faker.Random.UInt());
    }

    [Fact]
    public void ListValuesUIntNullable()
    {
        ListValuesInternal("UInteger", faker => faker.Random.UInt().OrNull(faker));
    }

    [Fact]
    public void ListValuesULong()
    {
        ListValuesInternal("UBigInt", faker => faker.Random.ULong());
    }

    [Fact]
    public void ListValuesULongNullable()
    {
        ListValuesInternal("UBigInt", faker => faker.Random.ULong().OrNull(faker));
    }

    [Fact]
    public void ListValuesUHugeInt()
    {
        ListValuesInternal("UHugeInt", faker => BigInteger.Subtract(DuckDBHugeInt.HugeIntMaxValue, faker.Random.Int(min: 0)));
    }

    [Fact]
    public void ListValuesDecimal()
    {
        ListValuesInternal("Decimal(38,28)", faker => faker.Random.Decimal());
    }

    [Fact]
    public void ListValuesDecimalNullable()
    {
        ListValuesInternal("Decimal(38,28)", faker => faker.Random.Decimal().OrNull(faker));
    }

    [Fact]
    public void ListValuesFloat()
    {
        ListValuesInternal("Float", faker => faker.Random.Float());
    }

    [Fact]
    public void ListValuesFloatNullable()
    {
        ListValuesInternal("Float", faker => faker.Random.Float().OrNull(faker));
    }

    [Fact]
    public void ListValuesDouble()
    {
        ListValuesInternal("Double", faker => faker.Random.Double());
    }

    [Fact]
    public void ListValuesDoubleNullable()
    {
        ListValuesInternal("Double", faker => faker.Random.Double().OrNull(faker));
    }

    [Fact]
    public void ListValuesGuid()
    {
        ListValuesInternal("UUID", faker => faker.Random.Guid());
    }

    [Fact]
    public void ListValuesGuidNullable()
    {
        ListValuesInternal("UUID", faker => faker.Random.Guid().OrNull(faker));
    }

    [Fact]
    public void ListValuesDate()
    {
        ListValuesInternal("Date", faker => faker.Date.Past().Date);
    }

    [Fact]
    public void ListValuesString()
    {
        ListValuesInternal("Varchar", faker => faker.Random.Utf16String());
    }

    [Fact]
    public void ListValuesInterval()
    {
        ListValuesInternal("Interval", faker =>
        {
            var timespan = faker.Date.Timespan();

            return TimeSpan.FromTicks(timespan.Ticks - timespan.Ticks % 10);
        });
    }

    [Fact]
    public void ArrayValuesInt()
    {
        ListValuesInternal("Integer", faker => faker.Random.Int(), 5);
    }

    // Array items used to be placed at a running offset that a NULL array did not advance, so every
    // array after a NULL landed one row early and the last row read uninitialised memory. The same
    // happened wherever an ARRAY was involved, at any nesting level.

    [Fact]
    public void ArrayValuesAfterNullArrayStayAligned()
    {
        VerifyArrayRowsAfterNull("managedAppenderArrayAfterNull", "INTEGER[2]",
            [[10, 11], null, [30, 31], [40, 41]]);
    }

    [Fact]
    public void VarcharArrayValuesAfterNullArrayStayAligned()
    {
        VerifyArrayRowsAfterNull("managedAppenderVarcharArrayAfterNull", "VARCHAR[2]",
            [["a", "b"], null, ["c", "d"], ["e", "f"]]);
    }

    [Fact]
    public void ListOfArraysAfterNullArrayStayAligned()
    {
        VerifyArrayRowsAfterNull<List<int>>("managedAppenderListOfArraysAfterNull", "INTEGER[2][]",
            [[[1, 2], [3, 4]], [[5, 6], null, [7, 8]], [[9, 10]]]);
    }

    // The only test here that needs ArrayVectorDataWriter's WriteNull override. Without it the list
    // headers under the NULL row stay unmarked and DuckDB reads them, but that fails only when the
    // leftover memory is bad, so a pass without the override proves nothing.
    [Fact]
    public void ArrayOfListsAfterNullArrayStayAligned()
    {
        VerifyArrayRowsAfterNull<List<int>>("managedAppenderArrayOfListsAfterNull", "INTEGER[][2]",
            [[[1], [2, 3]], null, [[4], [5]], [[6, 7], [8]], [[9], null]]);
    }

    [Fact]
    public void ArrayOfArraysAfterNullArrayStayAligned()
    {
        VerifyArrayRowsAfterNull<List<int>>("managedAppenderArrayOfArraysAfterNull", "INTEGER[2][2]",
            [[[1, 2], [3, 4]], null, [[5, 6], [7, 8]], [[9, 10], [11, 12]]]);
    }

    [Fact]
    public void ArrayValuesWithNullItemsAfterNullArrayStayAligned()
    {
        VerifyArrayRowsAfterNull<int?>("managedAppenderArrayNullItemsAfterNull", "INTEGER[2]",
            [[1, null], null, [null, 4], [5, 6]]);
    }

    [Fact]
    public void VarcharArrayValuesWithNullItemsAfterNullArrayStayAligned()
    {
        VerifyArrayRowsAfterNull<string>("managedAppenderVarcharArrayNullItemsAfterNull", "VARCHAR[2]",
            [["a", null], null, [null, "d"], ["e", "f"]]);
    }

    // The appender sends a batch every VectorSize rows and starts the next one with fresh writers, so
    // array positions have to restart there. The NULL at batchSize - 3 is followed by a value in the same
    // batch, so a shift would show before the boundary; the last row of the first batch and the first
    // row of the next are NULL too.
    [Fact]
    public void ArrayValuesAroundNullArraysAtBatchBoundaryStayAligned()
    {
        var batchSize = (int)DuckDBGlobalData.VectorSize;

        var rows = Enumerable.Range(0, batchSize + 4)
            .Select(i => i == batchSize - 3 || i == batchSize - 1 || i == batchSize ? null : new List<int> { i, -i })
            .ToArray();

        VerifyArrayRowsAfterNull("managedAppenderArrayNullAtBatchBoundary", "INTEGER[2]", rows);
    }

    // When a list outgrows its space in a batch, DuckDB reallocates it and moves the items of any ARRAY
    // inside it as well. Only the list's direct item writer was pointed at the new buffers, so the
    // array's own item writer kept writing to the old one, and every array written after the list
    // grew was lost, along with any NULL written into it.
    [Fact]
    public void ListOfArraysKeepValuesAfterListGrows()
    {
        var batchSize = (int)DuckDBGlobalData.VectorSize;

        // Three arrays per row take the list past its initial VectorSize items a third of the way in.
        var rows = Enumerable.Range(0, batchSize).Select(List<List<int?>> (i) => i switch
        {
            1000 => null,
            1500 => [[i * 10, null], null, [i * 10 + 2, -(i * 10 + 2)]],
            _ => [[i * 10, -(i * 10)], [i * 10 + 1, -(i * 10 + 1)], [i * 10 + 2, -(i * 10 + 2)]],
        }).ToArray();

        VerifyArrayRowsAfterNull("managedAppenderListOfArraysAfterGrowth", "INTEGER[2][]", rows);
    }

    // With arrays nested in arrays, DuckDB moves every array level below the list when it grows, so the
    // refresh has to carry on through each of them.
    [Fact]
    public void ListOfNestedArraysKeepValuesAfterListGrows()
    {
        var batchSize = (int)DuckDBGlobalData.VectorSize;

        // Three items per row take the list past its initial VectorSize items a third of the way in.
        var rows = Enumerable.Range(0, batchSize).Select(List<List<List<int?>>> (i) =>
        {
            var x = i * 10;

            return i switch
            {
                1000 => null,
                1500 => [[[x, null], null], null, [[x + 4, -(x + 4)], [x + 5, -(x + 5)]]],
                _ => [[[x, -x], [x + 1, -(x + 1)]], [[x + 2, -(x + 2)], [x + 3, -(x + 3)]], [[x + 4, -(x + 4)], [x + 5, -(x + 5)]]],
            };
        }).ToArray();

        VerifyArrayRowsAfterNull("managedAppenderListOfNestedArraysAfterGrowth", "INTEGER[2][2][]", rows);
    }

    // With a list inside the array, the outer list growing moves the inner lists' entries but not their
    // items, so the refresh has to stop at the inner list. The inner lists also grow on their own here.
    [Fact]
    public void ListOfArraysOfListsKeepValuesAfterListGrows()
    {
        var batchSize = (int)DuckDBGlobalData.VectorSize;

        // Three items per row take the outer list past its initial VectorSize items a third of the way in.
        var rows = Enumerable.Range(0, batchSize).Select(List<List<List<int?>>> (i) =>
        {
            var x = i * 10;

            return i switch
            {
                1000 => null,
                1500 => [[[x, null], null], null, [[x + 4], [x + 5, -(x + 5)]]],
                _ => [[[x], [x + 1, -(x + 1)]], [[x + 2], [x + 3, -(x + 3)]], [[x + 4], [x + 5, -(x + 5)]]],
            };
        }).ToArray();

        VerifyArrayRowsAfterNull("managedAppenderListOfArraysOfListsAfterGrowth", "INTEGER[][2][]", rows);
    }

    private void VerifyArrayRowsAfterNull<T>(string table, string columnType, List<T>[] rows)
    {
        Command.CommandText = $"CREATE TABLE {table} (a INTEGER, b {columnType});";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender(table))
        {
            for (var i = 0; i < rows.Length; i++)
            {
                var row = appender.CreateRow().AppendValue(i);

                if (rows[i] is { } value)
                {
                    row.AppendValue(value);
                }
                else
                {
                    row.AppendNullValue();
                }

                row.EndRow();
            }
        }

        Command.CommandText = $"SELECT a, b FROM {table} ORDER BY a";
        using var reader = Command.ExecuteReader();

        foreach (var expected in rows)
        {
            reader.Read().Should().BeTrue();

            if (expected is null)
            {
                reader.IsDBNull(1).Should().BeTrue();
            }
            else
            {
                reader.GetFieldValue<List<T>>(1).Should().BeEquivalentTo(expected, options => options.WithStrictOrdering());
            }
        }

        reader.Read().Should().BeFalse();
    }

    [Fact]
    public void ListValuesEnum()
    {
        Command.CommandText = "CREATE TYPE test_enum AS ENUM('test1','test2','test3');";
        Command.ExecuteNonQuery();

        ListValuesInternal("test_enum", faker => faker.Random.CollectionItem([null, "test1", "test2", "test3"]));
        ListValuesInternal("test_enum", faker => faker.Random.CollectionItem<TestEnum?>([null, TestEnum.Test1, TestEnum.Test2, TestEnum.Test3]));
    }

    [Fact]
    public void ListStringAndGuid()
    {
        Command.CommandText = " CREATE TABLE test01(id uuid primary key, list text[]);";
        Command.ExecuteNonQuery();

        var textList = new List<string> { "TEST1", "TEST2" };
        using (var appender = Connection.CreateAppender("test01"))
        {
            for (var i = 1; i <= 10000; i++)
            {
                var id = Guid.NewGuid();

                appender.CreateRow().AppendValue(id).AppendValue(textList).EndRow();
            }
        }

        Command.CommandText = "Select list from test01";
        using var reader = Command.ExecuteReader();

        while (reader.Read())
        {
            var value = reader.GetFieldValue<List<string>>(0);
            value.Should().BeEquivalentTo(textList);
        }
    }

    [Fact]
    public void ListGuidAndGuid()
    {
        Command.CommandText = " CREATE TABLE test02(id uuid primary key, list uuid[]);";
        Command.ExecuteNonQuery();

        List<Guid> guids = [Guid.NewGuid(), Guid.NewGuid()];
        using (var appender = Connection.CreateAppender("test02"))
        {
            for (var i = 1; i <= 10000; i++)
            {
                var id = Guid.NewGuid();
                
                appender.CreateRow().AppendValue(id).AppendValue(guids).EndRow();
            }
        }

        Command.CommandText = "Select list from test02";
        using var reader = Command.ExecuteReader();

        while (reader.Read())
        {
            var value = reader.GetFieldValue<List<Guid>>(0);
            value.Should().BeEquivalentTo(guids);
        }
    }

    [Fact]
    public void ListDecimalAndGuid()
    {
        Command.CommandText = " CREATE TABLE test03(id uuid primary key, list decimal[]);";
        Command.ExecuteNonQuery();

        List<decimal> decimalList = [1m, 2m];
        using (var appender = Connection.CreateAppender("test03"))
        {
            for (var i = 1; i <= 10000; i++)
            {
                var id = Guid.NewGuid();
                
                appender.CreateRow().AppendValue(id).AppendValue(decimalList).EndRow();
            }
        }

        Command.CommandText = "Select list from test03";
        using var reader = Command.ExecuteReader();

        while (reader.Read())
        {
            var value = reader.GetFieldValue<List<decimal>>(0);
            value.Should().BeEquivalentTo(decimalList);
        }
    }

    private void ListValuesInternal<T>(string typeName, Func<Faker, T> generator, int? length = null)
    {
        var rows = 2000;
        var table = "managedAppenderLists";

        var columnLength = length.HasValue ? length.Value.ToString() : "";
        Command.CommandText = $"CREATE OR REPLACE TABLE {table} (a Integer, b {typeName}[{columnLength}], c {typeName}[][]);";
        Command.ExecuteNonQuery();

        var lists = new List<List<T>>();
        var nestedLists = new List<List<List<T>>>();

        for (var i = 0; i < rows; i++)
        {
            lists.Add(GetRandomList(generator, length ?? Random.Shared.Next(0, 200)));

            var item = new List<List<T>>();
            nestedLists.Add(item);

            for (var j = 0; j < Random.Shared.Next(0, 10); j++)
            {
                item.Add(GetRandomList(generator, Random.Shared.Next(0, 20)));
            }
        }

        using (var appender = Connection.CreateAppender(table))
        {
            for (var i = 0; i < rows; i++)
            {
                appender.CreateRow().AppendValue(i).AppendValue(lists[i]).AppendValue(nestedLists[i]).EndRow();
            }
        }

        Command.CommandText = $"SELECT * FROM {table} order by 1";
        using var reader = Command.ExecuteReader();

        var index = 0;
        while (reader.Read())
        {
            var list = reader.GetFieldValue<List<T>>(1);
            list.Should().BeEquivalentTo(lists[index]);

            var nestedList = reader.GetFieldValue<List<List<T>>>(2);
            nestedList.Should().BeEquivalentTo(nestedLists[index]);

            index++;
        }

        //Test for appending an array with wrong length
        if (length.HasValue)
        {
            // A failed row faults the appender, so each check needs its own.
            using (var appender = Connection.CreateAppender(table))
            {
                appender.Invoking(app => app.CreateRow().AppendValue((int?)0).AppendValue(GetRandomList(generator, length + 1)))
                    .Should().Throw<InvalidOperationException>().Where(exception => exception.Message.Contains(length.ToString()));
            }

            using (var appender = Connection.CreateAppender(table))
            {
                appender.Invoking(app => app.CreateRow().AppendValue((int?)0).AppendValue(GetRandomList(generator, length - 1)))
                    .Should().Throw<InvalidOperationException>().Where(exception => exception.Message.Contains(length.ToString()));
            }
        }
    }

    // A list that fails part way has already written some of its items, a NULL among them. The value appended in
    // its place puts a number where that NULL was, and the item has to stop being NULL.
    [Fact]
    public void NullableItemsAppendedAfterAFailedListReplaceItsNulls()
    {
        Command.CommandText = "CREATE TABLE list_retry_nullable (l INTEGER[])";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("list_retry_nullable"))
        {
            var row = appender.CreateRow();

            row.Invoking(r => r.AppendValue(new NullThenFailure())).Should().Throw<InvalidOperationException>().WithMessage("no more items");
            row.AppendValue(new List<int?> { 7, null, 9 }).EndRow();
        }

        Command.CommandText = "SELECT l FROM list_retry_nullable";
        using var reader = Command.ExecuteReader();
        reader.Read().Should().BeTrue();

        reader.GetFieldValue<List<int?>>(0).Should().Equal(7, null, 9);
    }

    // A List<T> and an array are written as a span, and every other collection through its enumerator. The same
    // items have to be stored whichever way they come.
    [Fact]
    public void ItemsAreTheSameFromAListAnArrayAndAnotherCollection()
    {
        Command.CommandText = "CREATE TABLE list_kinds (i INTEGER[], n INTEGER[], s VARCHAR[], fixed INTEGER[3], nested INTEGER[][])";
        Command.ExecuteNonQuery();

        var ints = new List<int> { 1, -2, 3 };
        var nullableInts = new List<int?> { 4, null, 6 };
        var strings = new List<string> { "one", null, "a string of more than twelve bytes" };
        var nested = new List<List<int>> { new() { 1, 2 }, new(), new() { 3 } };

        using (var appender = Connection.CreateAppender("list_kinds"))
        {
            appender.CreateRow().AppendValue(ints).AppendValue(nullableInts).AppendValue(strings).AppendValue(ints).AppendValue(nested).EndRow();

            appender.CreateRow().AppendValue(ints.ToArray()).AppendValue(nullableInts.ToArray()).AppendValue(strings.ToArray())
                .AppendValue(ints.ToArray()).AppendValue(nested.ToArray()).EndRow();

            appender.CreateRow().AppendValue(new System.Collections.ObjectModel.Collection<int>(ints))
                .AppendValue(new System.Collections.ObjectModel.Collection<int?>(nullableInts))
                .AppendValue(new System.Collections.ObjectModel.Collection<string>(strings))
                .AppendValue(new System.Collections.ObjectModel.Collection<int>(ints))
                .AppendValue(new System.Collections.ObjectModel.Collection<List<int>>(nested)).EndRow();

            // An array of strings that arrives as items of object, and a list with room for more items than it has.
            IEnumerable<object> objects = strings.ToArray();
            var withCapacity = new List<int>(100) { 1, -2, 3 };

            appender.CreateRow().AppendValue(withCapacity).AppendValue(nullableInts).AppendValue(objects).AppendValue(withCapacity).AppendValue(nested).EndRow();
        }

        Command.CommandText = "SELECT i::VARCHAR, n::VARCHAR, s::VARCHAR, fixed::VARCHAR, nested::VARCHAR FROM list_kinds ORDER BY rowid";
        using var reader = Command.ExecuteReader();

        for (var row = 0; row < 4; row++)
        {
            reader.Read().Should().BeTrue();

            reader.GetString(0).Should().Be("[1, -2, 3]", $"row {row}");
            reader.GetString(1).Should().Be("[4, NULL, 6]", $"row {row}");
            reader.GetString(2).Should().Be("[one, NULL, a string of more than twelve bytes]", $"row {row}");
            reader.GetString(3).Should().Be("[1, -2, 3]", $"row {row}");
            reader.GetString(4).Should().Be("[[1, 2], [], [3]]", $"row {row}");
        }

        reader.Read().Should().BeFalse();
    }

    // AppendDefault leaves the default to DuckDB, which adds its items to the list itself. The list appended after it
    // has to go after those items, not over them.
    [Fact]
    public void ListAfterADefaultListKeepsBothLists()
    {
        Command.CommandText = "CREATE TABLE list_after_default (id INTEGER, l INTEGER[] DEFAULT [7, 8, 9])";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("list_after_default"))
        {
            appender.CreateRow().AppendValue((int?)1).AppendValue(new List<int> { 1 }).EndRow();
            appender.CreateRow().AppendValue((int?)2).AppendDefault().EndRow();
            appender.CreateRow().AppendValue((int?)3).AppendValue(new List<int> { 100, 200 }).EndRow();
        }

        Command.CommandText = "SELECT l::VARCHAR FROM list_after_default ORDER BY id";
        using var reader = Command.ExecuteReader();

        foreach (var expected in new[] { "[1]", "[7, 8, 9]", "[100, 200]" })
        {
            reader.Read().Should().BeTrue();
            reader.GetString(0).Should().Be(expected);
        }

        reader.Read().Should().BeFalse();
    }

    // A default with more items than the list has room for makes DuckDB move the items, so the next list has to be
    // written where they are now.
    [Fact]
    public void ListAfterALargeDefaultListKeepsItsItems()
    {
        Command.CommandText = "CREATE TABLE list_after_large_default (id INTEGER, l BIGINT[] DEFAULT range(0, 5000))";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender("list_after_large_default"))
        {
            appender.CreateRow().AppendValue((int?)1).AppendDefault().EndRow();
            appender.CreateRow().AppendValue((int?)2).AppendValue(new List<long> { 111, 222 }).EndRow();
            appender.CreateRow().AppendValue((int?)3).AppendDefault().EndRow();
        }

        var defaultItems = Enumerable.Range(0, 5000).Select(i => (long)i).ToList();

        Command.CommandText = "SELECT l FROM list_after_large_default ORDER BY id";
        using var reader = Command.ExecuteReader();

        reader.Read().Should().BeTrue();
        reader.GetFieldValue<List<long>>(0).Should().Equal(defaultItems);
        reader.Read().Should().BeTrue();
        reader.GetFieldValue<List<long>>(0).Should().Equal(111, 222);
        reader.Read().Should().BeTrue();
        reader.GetFieldValue<List<long>>(0).Should().Equal(defaultItems);
        reader.Read().Should().BeFalse();
    }

    // The items of a nested default go into the inner lists too, inside a list or an array, so the writers of the
    // inner lists have to catch up as well.
    [Theory]
    [InlineData("INTEGER[][]")]
    [InlineData("INTEGER[][2]")]
    public void NestedListsAfterANestedDefaultKeepTheirItems(string columnType)
    {
        var table = columnType == "INTEGER[][]" ? "nested_list_after_default" : "array_of_lists_after_default";
        Command.CommandText = $"CREATE TABLE {table} (id INTEGER, l {columnType} DEFAULT [[7], [8, 9]])";
        Command.ExecuteNonQuery();

        using (var appender = Connection.CreateAppender(table))
        {
            appender.CreateRow().AppendValue((int?)1).AppendValue(new List<List<int>> { new() { 1 }, new() { 2 } }).EndRow();
            appender.CreateRow().AppendValue((int?)2).AppendDefault().EndRow();
            appender.CreateRow().AppendValue((int?)3).AppendValue(new List<List<int>> { new() { 100, 200 }, new() { 300 } }).EndRow();
        }

        Command.CommandText = $"SELECT l::VARCHAR FROM {table} ORDER BY id";
        using var reader = Command.ExecuteReader();

        foreach (var expected in new[] { "[[1], [2]]", "[[7], [8, 9]]", "[[100, 200], [300]]" })
        {
            reader.Read().Should().BeTrue();
            reader.GetString(0).Should().Be(expected);
        }

        reader.Read().Should().BeFalse();
    }

    // Says it has three items, gives a NULL and then fails.
    private sealed class NullThenFailure : System.Collections.ICollection, IEnumerable<int?>
    {
        public int Count => 3;
        public bool IsSynchronized => false;
        public object SyncRoot => this;

        public void CopyTo(Array array, int index) => throw new NotSupportedException();

        public IEnumerator<int?> GetEnumerator()
        {
            yield return null;
            throw new InvalidOperationException("no more items");
        }

        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();
    }

    private enum TestEnum
    {
        Test1 = 0,
        Test2 = 1,
        Test3 = 2,
    }
}