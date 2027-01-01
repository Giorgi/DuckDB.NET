namespace DuckDB.NET.Test;

public class DuckDBDataReaderGeometryTests(DuckDBDatabaseFixture db) : DuckDBTestBase(db)
{
    [Fact]
    public void ReadGeometryAsWkb()
    {
        Command.CommandText = "SELECT 'POINT(1 2)'::GEOMETRY AS g";
        using var reader = Command.ExecuteReader();
        reader.Read();

        reader.GetFieldType(0).Should().Be(typeof(byte[]));

        var wkb = (byte[])reader.GetValue(0);

        // Little-endian WKB point: byte order, geometry type 1, x, y
        wkb.Length.Should().Be(21);
        wkb[0].Should().Be(1);
        BitConverter.ToUInt32(wkb, 1).Should().Be(1u);
        BitConverter.ToDouble(wkb, 5).Should().Be(1.0);
        BitConverter.ToDouble(wkb, 13).Should().Be(2.0);

        using var stream = reader.GetStream(0);
        using var memory = new MemoryStream();
        stream.CopyTo(memory);
        memory.ToArray().Should().Equal(wkb);
    }

    [Fact]
    public void ReadGeometryColumnFromTable()
    {
        Command.CommandText = "CREATE TABLE GeometryTests (id INTEGER, g GEOMETRY)";
        Command.ExecuteNonQuery();
        Command.CommandText = "INSERT INTO GeometryTests VALUES (1, 'POINT(5 6)'::GEOMETRY), (2, NULL)";
        Command.ExecuteNonQuery();

        Command.CommandText = "SELECT g FROM GeometryTests ORDER BY id";
        using var reader = Command.ExecuteReader();

        reader.Read();
        reader.GetFieldValue<byte[]>(0).Length.Should().Be(21);

        reader.Read();
        reader.IsDBNull(0).Should().BeTrue();
    }
}
