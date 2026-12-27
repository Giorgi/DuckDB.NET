using System.Data.Common;

namespace DuckDB.NET.Test;

public class DuckDBBatchCommandCollectionTests
{
    [Fact]
    public void NewCollectionIsEmptyAndWritable()
    {
        var collection = new DuckDBBatchCommandCollection();

        collection.Count.Should().Be(0);
        collection.IsReadOnly.Should().BeFalse();
        ((IList<DuckDBBatchCommand>)collection).ToArray().Should().BeEmpty();
    }

    [Fact]
    public void AddAndIndexersExposeCommandsThroughAllCollectionTypes()
    {
        var collection = new DuckDBBatchCommandCollection();
        var first = new DuckDBBatchCommand("SELECT 1");
        var second = new DuckDBBatchCommand("SELECT 2");
        var third = new DuckDBBatchCommand("SELECT 3");

        collection.Add(first);
        ((DbBatchCommandCollection)collection).Add(second);
        ((IList<DuckDBBatchCommand>)collection).Add(third);

        collection.Count.Should().Be(3);
        collection[0].Should().BeSameAs(first);
        ((IList<DuckDBBatchCommand>)collection)[1].Should().BeSameAs(second);
        ((DbBatchCommandCollection)collection)[2].Should().BeSameAs(third);
    }

    [Fact]
    public void IndexerSettersReplaceCommandsThroughAllCollectionTypes()
    {
        var collection = new DuckDBBatchCommandCollection
        {
            new("SELECT 1"),
            new("SELECT 2"),
            new("SELECT 3")
        };
        var first = new DuckDBBatchCommand("SELECT 4");
        var second = new DuckDBBatchCommand("SELECT 5");
        var third = new DuckDBBatchCommand("SELECT 6");

        collection[0] = first;
        ((IList<DuckDBBatchCommand>)collection)[1] = second;
        ((DbBatchCommandCollection)collection)[2] = third;

        ((IList<DuckDBBatchCommand>)collection).ToArray().Should().Equal(first, second, third);
    }

    [Fact]
    public void ContainsAndIndexOfFindCommandsThroughTypedAndBaseOverloads()
    {
        var collection = new DuckDBBatchCommandCollection();
        var first = new DuckDBBatchCommand("SELECT 1");
        var second = new DuckDBBatchCommand("SELECT 2");
        var absent = new DuckDBBatchCommand("SELECT 3");
        collection.Add(first);
        collection.Add(second);

        collection.Contains(first).Should().BeTrue();
        collection.Contains(absent).Should().BeFalse();
        ((DbBatchCommandCollection)collection).Contains(second).Should().BeTrue();
        ((DbBatchCommandCollection)collection).Contains(absent).Should().BeFalse();
        collection.IndexOf(first).Should().Be(0);
        collection.IndexOf(absent).Should().Be(-1);
        ((DbBatchCommandCollection)collection).IndexOf(second).Should().Be(1);
        ((DbBatchCommandCollection)collection).IndexOf(absent).Should().Be(-1);
    }

    [Fact]
    public void InsertAddsCommandsAtTheRequestedIndexThroughTypedAndBaseOverloads()
    {
        var collection = new DuckDBBatchCommandCollection();
        var first = new DuckDBBatchCommand("SELECT 1");
        var second = new DuckDBBatchCommand("SELECT 2");
        var third = new DuckDBBatchCommand("SELECT 3");

        collection.Add(first);
        collection.Insert(0, second);
        ((DbBatchCommandCollection)collection).Insert(1, third);

        ((IList<DuckDBBatchCommand>)collection).ToArray().Should().Equal(second, third, first);
    }

    [Fact]
    public void RemoveAndRemoveAtRemoveCommandsThroughTypedAndBaseOverloads()
    {
        var collection = new DuckDBBatchCommandCollection();
        var first = new DuckDBBatchCommand("SELECT 1");
        var second = new DuckDBBatchCommand("SELECT 2");
        var third = new DuckDBBatchCommand("SELECT 3");
        collection.Add(first);
        ((DbBatchCommandCollection)collection).Add(second);
        collection.Add(third);

        collection.Remove(first).Should().BeTrue();
        collection.Remove(first).Should().BeFalse();
        ((DbBatchCommandCollection)collection).Remove(second).Should().BeTrue();
        collection.RemoveAt(0);

        ((IList<DuckDBBatchCommand>)collection).ToArray().Should().BeEmpty();
    }

    [Fact]
    public void EnumeratorsAndCopyToExposeCommandsInOrder()
    {
        var collection = new DuckDBBatchCommandCollection();
        var first = new DuckDBBatchCommand("SELECT 1");
        var second = new DuckDBBatchCommand("SELECT 2");
        collection.Add(first);
        collection.Add(second);

        ((IEnumerable<DuckDBBatchCommand>)collection).ToArray().Should().Equal(first, second);
        ((DbBatchCommandCollection)collection).Cast<DuckDBBatchCommand>().ToArray().Should().Equal(first, second);

        var typedArray = new DuckDBBatchCommand[4];
        collection.CopyTo(typedArray, 1);
        typedArray[1].Should().BeSameAs(first);
        typedArray[2].Should().BeSameAs(second);

        var baseArray = new DbBatchCommand[4];
        ((DbBatchCommandCollection)collection).CopyTo(baseArray, 1);
        baseArray[1].Should().BeSameAs(first);
        baseArray[2].Should().BeSameAs(second);
    }

    [Fact]
    public void ClearRemovesAllCommands()
    {
        var collection = new DuckDBBatchCommandCollection
        {
            new("SELECT 1"),
            new("SELECT 2")
        };

        collection.Clear();

        collection.Count.Should().Be(0);
        ((IList<DuckDBBatchCommand>)collection).ToArray().Should().BeEmpty();
    }

    [Fact]
    public void BaseCollectionRejectsCommandsOfOtherTypesAndNull()
    {
        DbBatchCommandCollection collection = new DuckDBBatchCommandCollection();
        var otherCommand = new OtherBatchCommand();

        collection.Invoking(c => c.Add(otherCommand)).Should().Throw<InvalidCastException>();
        collection.Invoking(c => c.Contains(otherCommand)).Should().Throw<InvalidCastException>();
        collection.Invoking(c => c.IndexOf(otherCommand)).Should().Throw<InvalidCastException>();
        collection.Invoking(c => c.Insert(0, otherCommand)).Should().Throw<InvalidCastException>();
        collection.Invoking(c => c.Remove(otherCommand)).Should().Throw<InvalidCastException>();
        collection.Invoking(c => c[0] = otherCommand).Should().Throw<InvalidCastException>();

        collection.Invoking(c => c.Add(null!)).Should().Throw<InvalidCastException>();
        collection.Invoking(c => c.Contains(null!)).Should().Throw<InvalidCastException>();
        collection.Invoking(c => c.IndexOf(null!)).Should().Throw<InvalidCastException>();
        collection.Invoking(c => c.Insert(0, null!)).Should().Throw<InvalidCastException>();
        collection.Invoking(c => c.Remove(null!)).Should().Throw<InvalidCastException>();
        collection.Invoking(c => c[0] = null!).Should().Throw<InvalidCastException>();
    }

    [Fact]
    public void IndexAndInsertValidateIndices()
    {
        var collection = new DuckDBBatchCommandCollection();
        var command = new DuckDBBatchCommand("SELECT 1");

        collection.Invoking(c => _ = c[0]).Should().Throw<ArgumentOutOfRangeException>();
        collection.Invoking(c => c.Insert(-1, command)).Should().Throw<ArgumentOutOfRangeException>();
        collection.Invoking(c => c.Insert(1, command)).Should().Throw<ArgumentOutOfRangeException>();
        collection.Add(command);
        collection.Invoking(c => c[-1] = command).Should().Throw<ArgumentOutOfRangeException>();
        collection.Invoking(c => _ = c[1]).Should().Throw<ArgumentOutOfRangeException>();
        collection.Invoking(c => c.RemoveAt(1)).Should().Throw<ArgumentOutOfRangeException>();
    }

    private sealed class OtherBatchCommand : DbBatchCommand
    {
        public override string CommandText { get; set; } = string.Empty;
        public override CommandType CommandType { get; set; }
        protected override DbParameterCollection DbParameterCollection => throw new NotSupportedException();
        public override DbParameter CreateParameter() => throw new NotSupportedException();
        public override bool CanCreateParameter => false;
        public override int RecordsAffected => -1;
    }
}
