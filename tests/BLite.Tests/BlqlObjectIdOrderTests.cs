using BLite.Bson;
using BLite.Core;
using BLite.Core.Query.Blql;

namespace BLite.Tests;

/// <summary>
/// BLQL orders and compares ObjectIds as <see cref="ObjectId.CompareTo(ObjectId)"/> does (#265):
/// timestamp, then the remaining 8 bytes, both unsigned. It compared the bytes
/// <see cref="ObjectId.WriteTo"/> writes, whose timestamp is little-endian, so timestamp 256
/// (<c>00 01 00 00</c>) sorted before timestamp 1 (<c>01 00 00 00</c>). The result must be the
/// same whether or not a secondary index serves the query.
/// </summary>
public sealed class BlqlObjectIdOrderTests : IDisposable
{
    // Timestamps 1, 2, 256 and random parts 0 / 256 / 1: byte order differs from CompareTo order
    // both in the timestamp and in the remaining 8 bytes.
    private static readonly (string Name, ObjectId Id)[] Ids =
    {
        ("t1", new ObjectId(1, 0)),
        ("t2", new ObjectId(2, 0)),
        ("t256", new ObjectId(256, 0)),
        ("t256r1", new ObjectId(256, 1)),
        ("t256r256", new ObjectId(256, 256)),
    };

    private static readonly string[] Ascending = { "t1", "t2", "t256", "t256r1", "t256r256" };

    private readonly string _dir;

    public BlqlObjectIdOrderTests()
    {
        _dir = Path.Combine(Path.GetTempPath(), $"blite_blql_oid_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_dir);
    }

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { }
    }

    [Fact]
    public void Comparer_Matches_ObjectId_CompareTo()
    {
        foreach (var (_, a) in Ids)
        foreach (var (_, b) in Ids)
            Assert.Equal(Math.Sign(a.CompareTo(b)),
                Math.Sign(BsonValueComparer.Compare(BsonValue.FromObjectId(a), BsonValue.FromObjectId(b))));
    }

    private async Task<DynamicCollection> SeedAsync(BLiteEngine engine, bool indexed)
    {
        var col = engine.GetOrCreateCollection("items");
        if (indexed) await col.CreateIndexAsync("ref");
        // Insert in an order that is neither CompareTo order nor byte order.
        foreach (var i in new[] { 3, 0, 4, 2, 1 })
        {
            var (name, id) = Ids[i];
            await col.InsertAsync(col.CreateDocument(["_id", "n", "ref"],
                b => b.AddId(new BsonId(id)).AddString("n", name).AddObjectId("ref", id)));
        }
        return col;
    }

    private static List<string> Names(IEnumerable<BsonDocument> docs) =>
        docs.Select(d => d.TryGetString("n", out var n) ? n : "?").ToList();

    [Theory]
    [InlineData("_id", false)]
    [InlineData("ref", false)]
    [InlineData("ref", true)]
    public async Task OrderBy_ObjectId_Follows_CompareTo(string field, bool indexed)
    {
        using var engine = new BLiteEngine(Path.Combine(_dir, $"{field}_{indexed}.db"));
        var col = await SeedAsync(engine, indexed);

        Assert.Equal(Ascending, Names(col.Query().OrderBy(field).ToList()));
        Assert.Equal(Ascending.Reverse(), Names(col.Query().OrderByDescending(field).ToList()));
        Assert.Equal(Ascending.Take(2), Names(col.Query().OrderBy(field).Take(2).ToList()));
        Assert.Equal(Ascending.Skip(1).Take(2), Names(col.Query().OrderBy(field).Skip(1).Take(2).ToList()));
        Assert.Equal(Ascending, Names(col.Query().Sort($$"""{ "{{field}}": 1 }""").ToList()));
    }

    [Theory]
    [InlineData("_id", false)]
    [InlineData("ref", false)]
    [InlineData("ref", true)]
    public async Task Range_On_ObjectId_Follows_CompareTo(string field, bool indexed)
    {
        using var engine = new BLiteEngine(Path.Combine(_dir, $"range_{field}_{indexed}.db"));
        var col = await SeedAsync(engine, indexed);

        List<string> Sorted(BlqlFilter f) =>
            Names(col.Query(f).ToList()).OrderBy(n => Array.IndexOf(Ascending, n)).ToList();

        var t1 = BsonValue.FromObjectId(Ids[0].Id);
        var t256 = BsonValue.FromObjectId(Ids[2].Id);
        var t256r1 = BsonValue.FromObjectId(Ids[3].Id);

        Assert.Equal(new[] { "t2", "t256", "t256r1", "t256r256" }, Sorted(BlqlFilter.Gt(field, t1)));
        Assert.Equal(new[] { "t256", "t256r1", "t256r256" }, Sorted(BlqlFilter.Gte(field, t256)));
        Assert.Equal(new[] { "t1", "t2", "t256" }, Sorted(BlqlFilter.Lt(field, t256r1)));
        Assert.Equal(new[] { "t1", "t2", "t256", "t256r1" }, Sorted(BlqlFilter.Lte(field, t256r1)));
        Assert.Equal(new[] { "t256r1" }, Sorted(BlqlFilter.Eq(field, t256r1)));
        Assert.Equal(new[] { "t2", "t256" },
            Sorted(BlqlFilter.And(BlqlFilter.Gt(field, t1), BlqlFilter.Lt(field, t256r1))));

        // Filter and sort on the same field: the index-sort path narrows by the filter bounds.
        Assert.Equal(new[] { "t2", "t256", "t256r1", "t256r256" },
            Names(col.Query(BlqlFilter.Gt(field, t1)).OrderBy(field).ToList()));
        Assert.Equal(new[] { "t256r1", "t256", "t2", "t1" },
            Names(col.Query(BlqlFilter.Lte(field, t256r1)).OrderByDescending(field).ToList()));
    }
}
