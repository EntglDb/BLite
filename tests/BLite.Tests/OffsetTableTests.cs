using BLite.Bson;

namespace BLite.Tests;

/// <summary>
/// The offset table of a root document covers as many of its fields as fit in one run of field ids,
/// wherever that run starts.
/// </summary>
public class OffsetTableTests
{
    private const ushort Absent = 9999;

    // ids: field id of each field, in the order the fields are written; the value of a field is its id.
    private static byte[] Write(ushort[] ids, byte? entries = null, int padding = 0)
    {
        var keyMap = ids.Append(Absent).ToDictionary(id => $"f{id}", id => id);
        keyMap["nested"] = 5000;
        var buffer = new byte[1024 + padding];
        var writer = new BsonSpanWriter(buffer, keyMap);
        var start = writer.BeginDocumentWithOffsets(entries ?? (byte)(ids.Length + 1));
        for (int i = 0; i < ids.Length; i++)
        {
            writer.WriteInt32($"f{ids[i]}", ids[i]);
            if (i != 0) continue;

            // The fields of a nested document are not fields of the root.
            var nested = writer.BeginDocument("nested");
            writer.WriteInt32($"f{Absent}", 1);
            if (padding > 0) writer.WriteString($"f{Absent}", new string('x', padding));
            writer.EndDocument(nested);
        }
        writer.EndDocument(start);
        return buffer[..writer.Position];
    }

    private static ushort[] Found(byte[] document, IEnumerable<ushort> ids)
    {
        var found = new List<ushort>();
        foreach (var id in ids)
        {
            var reader = new BsonSpanReader(document, new System.Collections.Concurrent.ConcurrentDictionary<ushort, string>());
            reader.ReadDocumentSize();
            if (!reader.TrySeekToField(id, out var type)) continue;
            Assert.Equal(BsonType.Int32, type);
            Assert.Equal(id, reader.ReadInt32());
            found.Add(id);
        }
        return found.ToArray();
    }

    [Theory]
    [InlineData(new ushort[] { 101, 300, 301, 302, 303 }, new ushort[] { 300, 301, 302, 303 })]          // _id far from the others
    [InlineData(new ushort[] { 101, 109, 300, 301, 302 }, new ushort[] { 300, 301, 302 })]               // a name shared with another collection
    [InlineData(new ushort[] { 101, 302, 110, 300, 301, 109 }, new ushort[] { 302, 300, 301 })]          // written out of order
    [InlineData(new ushort[] { 101, 102, 103 }, new ushort[] { 101, 102, 103 })]                         // all in one run
    [InlineData(new ushort[] { 101 }, new ushort[] { 101 })]
    [InlineData(new ushort[] { 101, 65533, 65534 }, new ushort[] { 65533, 65534 })]                      // the last ids
    public void Table_starts_where_it_covers_the_most_fields(ushort[] written, ushort[] covered)
        => Assert.Equal(covered, Found(Write(written), written.Append(Absent)));

    [Fact]
    public void Fields_past_the_reserved_entries_are_left_to_the_scan()
        => Assert.Equal([101, 102], Found(Write([101, 102, 103, 104], entries: 3), [101, 102, 103, 104]));

    [Fact]
    public void Fields_beyond_64_KB_are_left_to_the_scan()
        => Assert.Equal([101], Found(Write([101, 300, 301], padding: 70_000), [101, 300, 301]));

    [Fact]
    public void Document_without_fields_has_an_empty_table()
    {
        var buffer = new byte[64];
        var writer = new BsonSpanWriter(buffer, new Dictionary<string, ushort>());
        writer.EndDocument(writer.BeginDocumentWithOffsets(3));
        Assert.Empty(Found(buffer[..writer.Position], [101, 102, ushort.MaxValue]));
    }
}
