using BLite.Bson;
using BLite.Core;
using BLite.Core.Query.Blql;

namespace BLite.Tests;

/// <summary>
/// A BLQL sort returns the same documents in the same order whether or not a secondary index on
/// the sort field exists (#339). The index holds no entry for a document that lacks the field or
/// holds a type it does not key (array, binary, document), and it orders keys of different type
/// classes by their bytes, not by BsonValueComparer's type order.
/// </summary>
public sealed class BlqlIndexedSortTests : IDisposable
{
    private readonly string _dir;

    public BlqlIndexedSortTests()
    {
        _dir = Path.Combine(Path.GetTempPath(), $"blite_blql_isort_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_dir);
    }

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { }
    }

    // Documents named by their "v" value; "missing1"/"missing2" have no "v", "null" has v: null.
    // Every "v" is distinct, so the only ties in the sort are among missing and null.
    private static readonly (string Name, BsonValue? V)[] Seed =
    {
        ("missing1", null),
        ("i3", BsonValue.FromInt32(3)),
        ("s_b", BsonValue.FromString("b")),
        ("null", BsonValue.Null),
        ("d1.5", BsonValue.FromDouble(1.5)),
        ("true", BsonValue.FromBoolean(true)),
        ("l10", BsonValue.FromInt64(10)),
        ("arr", BsonValue.FromArray(new List<BsonValue> { BsonValue.FromInt32(1) })),
        ("s_a", BsonValue.FromString("a")),
        ("date", BsonValue.FromDateTime(new DateTime(2024, 1, 2, 0, 0, 0, DateTimeKind.Utc))),
        ("missing2", null),
        ("im2", BsonValue.FromInt32(-2)),
        ("oid", BsonValue.FromObjectId(new ObjectId(255, 0))),
        ("bin", BsonValue.FromBinary(new byte[] { 1, 2 })),
        ("false", BsonValue.FromBoolean(false)),
        ("dec7", BsonValue.FromDecimal(7.25m)),
    };

    private async Task<DynamicCollection> SeedAsync(BLiteEngine engine, bool indexed)
    {
        var col = engine.GetOrCreateCollection("items");
        if (indexed) await col.CreateIndexAsync("v", "idx_v");
        int i = 0;
        foreach (var (name, v) in Seed)
        {
            var g = i++ % 2;
            await col.InsertAsync(col.CreateDocument(["_id", "n", "g", "v"], b =>
            {
                b.AddId(new BsonId(ObjectId.NewObjectId())).AddString("n", name).AddInt32("g", g);
                if (v is { } value) b.Add("v", value);
            }));
        }
        return col;
    }

    // Missing and null sort as equals, so the two paths may order them differently: compare them
    // as one label.
    private static List<string> Labels(IEnumerable<BsonDocument> docs) =>
        docs.Select(d => d.TryGetString("n", out var n) ? (n is "null" or "missing1" or "missing2" ? "null" : n) : "?")
            .ToList();

    private static List<string> Names(IEnumerable<BsonDocument> docs) =>
        docs.Select(d => d.TryGetString("n", out var n) ? n : "?").OrderBy(n => n, StringComparer.Ordinal).ToList();

    private static IEnumerable<Func<DynamicCollection, BlqlQuery>> Queries()
    {
        yield return c => c.Query().OrderBy("v");
        yield return c => c.Query().OrderByDescending("v");
        yield return c => c.Query().OrderBy("v").Take(4);
        yield return c => c.Query().OrderByDescending("v").Take(4);
        yield return c => c.Query().OrderBy("v").Skip(3);
        yield return c => c.Query().OrderBy("v").Skip(5).Take(6);
        yield return c => c.Query().OrderByDescending("v").Skip(2).Take(5);
        yield return c => c.Query().Sort("""{ "v": 1 }""");
        // Filter on another field: the matches still include documents the index lacks.
        yield return c => c.Query(BlqlFilter.Eq("g", BsonValue.FromInt32(0))).OrderBy("v");
        yield return c => c.Query(BlqlFilter.Eq("g", BsonValue.FromInt32(1))).OrderByDescending("v").Take(3);
        // Filter on the sort field: the matches hold one keyed type class, which the index serves.
        yield return c => c.Query(BlqlFilter.Gt("v", BsonValue.FromInt32(0))).OrderBy("v");
        yield return c => c.Query(BlqlFilter.Lte("v", BsonValue.FromDouble(7.25))).OrderByDescending("v").Skip(1).Take(2);
        yield return c => c.Query(BlqlFilter.Gte("v", BsonValue.FromString("a"))).OrderBy("v");
        yield return c => c.Query(BlqlFilter.Eq("v", BsonValue.FromBoolean(true))).OrderBy("v");
        yield return c => c.Query(BlqlFilter.Ne("v", BsonValue.FromInt32(3))).OrderBy("v").Take(5);
    }

    [Fact]
    public async Task OrderBy_Indexed_Returns_Same_As_Unindexed()
    {
        using var plainEngine = new BLiteEngine(Path.Combine(_dir, "plain.db"));
        using var indexedEngine = new BLiteEngine(Path.Combine(_dir, "indexed.db"));
        var plain = await SeedAsync(plainEngine, indexed: false);
        var indexed = await SeedAsync(indexedEngine, indexed: true);

        int q = 0;
        foreach (var query in Queries())
        {
            var expected = query(plain).ToList();
            var actual = query(indexed).ToList();
            Assert.True(Labels(expected).SequenceEqual(Labels(actual)),
                $"query {q}: expected [{string.Join(", ", Labels(expected))}] but got [{string.Join(", ", Labels(actual))}]");
            q++;
        }
    }

    [Fact]
    public async Task OrderBy_Indexed_Includes_Documents_Without_The_Field()
    {
        using var engine = new BLiteEngine(Path.Combine(_dir, "issue.db"));
        var col = await SeedAsync(engine, indexed: true);

        var all = col.Query().OrderBy("v").ToList();
        Assert.Equal(Names(col.Query().ToList()), Names(all));
        // Missing and null first ascending, last descending.
        Assert.Equal(new[] { "null", "null", "null", "false", "true", "im2" }, Labels(all).Take(6));
        Assert.Equal(new[] { "null", "null", "null" }, Labels(col.Query().OrderByDescending("v").ToList()).TakeLast(3));

        // Skip past the documents that have "v" still finds the rest (Any agrees with ToList).
        var tail = col.Query().OrderBy("v").Skip(Seed.Length - 2).ToList();
        Assert.Equal(2, tail.Count);
        Assert.Equal(new[] { "arr", "bin" }, Labels(tail).OrderBy(n => n, StringComparer.Ordinal));
    }
}
