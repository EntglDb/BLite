using BLite.Bson;
using BLite.Core;
using BLite.Core.Query.Blql;

namespace BLite.Tests;

/// <summary>
/// BLQL range operators ($gt, $gte, $lt, $lte) compare within a type class, as MongoDB does (#267):
/// a numeric bound matches numbers (Int32, Int64, Double and Decimal128 compare with each other), a
/// string bound matches strings; null and values of other types never match a range. They used to
/// follow the comparer's total order (null below every number, strings above), so an explicit null
/// matched <c>$lt</c> and a string matched <c>$gt</c> without an index but not with one. Every query
/// runs on a collection without an index and on one with an index on the field, holding the same
/// documents, and must return the same answer.
/// </summary>
public sealed class BlqlRangeTypeClassTests : IDisposable
{
    private readonly string _dir;

    public BlqlRangeTypeClassTests()
    {
        _dir = Path.Combine(Path.GetTempPath(), $"blite_blql_range_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_dir);
    }

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { }
    }

    private static readonly DateTime Jan = new(2026, 1, 15, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Mar = new(2026, 3, 15, 0, 0, 0, DateTimeKind.Utc);

    private static readonly (string Name, BsonValue? Value)[] Rows =
    [
        ("null", BsonValue.Null), ("minus1", -1), ("five", 5), ("fivel", 5L), ("half", 0.5),
        ("dec", BsonValue.FromDecimal(7.25m)), ("text", "x"), ("text2", "b"), ("yes", true), ("no", false),
        ("jan", Jan), ("mar", Mar), ("missing", null),
    ];

    private async Task<(DynamicCollection Plain, DynamicCollection Indexed)> SeedAsync(BLiteEngine engine)
    {
        var plain = engine.GetOrCreateCollection("plain");
        var indexed = engine.GetOrCreateCollection("indexed");
        await indexed.CreateIndexAsync("m");
        foreach (var col in new[] { plain, indexed })
            foreach (var (name, value) in Rows)
                await col.InsertAsync(value is null
                    ? col.CreateDocument(["name"], b => b.AddString("name", name))
                    : col.CreateDocument(["name", "m"], b => b.AddString("name", name).Add("m", value.Value)));
        return (plain, indexed);
    }

    private static string[] Sorted(IEnumerable<BsonDocument> docs)
        => docs.Select(d => d.TryGetString("name", out var n) ? n : "?").OrderBy(n => n, StringComparer.Ordinal).ToArray();

    /// <summary>The filter's result without and with the index, which must agree.</summary>
    private static string[] Both(DynamicCollection plain, DynamicCollection indexed, BlqlFilter filter)
    {
        var withoutIndex = Sorted(plain.Query(filter).ToList());
        Assert.Equal(withoutIndex, Sorted(indexed.Query(filter).ToList()));
        // The index-served sort path reads the index too.
        Assert.Equal(withoutIndex, Sorted(indexed.Query(filter).OrderBy("m").ToList()));
        return withoutIndex;
    }

    [Fact]
    public async Task NumericBound_MatchesOnlyNumbers()
    {
        using var engine = new BLiteEngine(Path.Combine(_dir, "db.blite"));
        var (plain, indexed) = await SeedAsync(engine);

        Assert.Equal(["minus1"], Both(plain, indexed, BlqlFilter.Lte("m", 0)));
        Assert.Equal(["dec", "five", "fivel", "half", "minus1"], Both(plain, indexed, BlqlFilter.Lt("m", 10)));
        Assert.Equal(["dec", "five", "fivel", "half", "minus1"], Both(plain, indexed, BlqlFilterParser.Parse("{\"m\": {\"$lt\": 10}}")));
        Assert.Equal(["dec", "five", "fivel", "half"], Both(plain, indexed, BlqlFilter.Gt("m", 0)));
        Assert.Equal(["dec", "five", "fivel"], Both(plain, indexed, BlqlFilter.Gte("m", 5.0)));
        Assert.Equal(["dec"], Both(plain, indexed, BlqlFilter.Gt("m", BsonValue.FromDecimal(5m))));
        Assert.Equal(["half", "minus1"], Both(plain, indexed, BlqlFilter.Lt("m", 5L)));
    }

    [Fact]
    public async Task StringBound_MatchesOnlyStrings()
    {
        using var engine = new BLiteEngine(Path.Combine(_dir, "db.blite"));
        var (plain, indexed) = await SeedAsync(engine);

        Assert.Equal(["text"], Both(plain, indexed, BlqlFilter.Gt("m", "c")));
        Assert.Equal(["text", "text2"], Both(plain, indexed, BlqlFilter.Gte("m", "")));
        Assert.Equal(["text2"], Both(plain, indexed, BlqlFilter.Lt("m", "c")));
        Assert.Equal(["text", "text2"], Both(plain, indexed, BlqlFilter.Lte("m", "zzz")));
    }

    [Fact]
    public async Task OtherBounds_MatchTheirOwnTypeOnly()
    {
        using var engine = new BLiteEngine(Path.Combine(_dir, "db.blite"));
        var (plain, indexed) = await SeedAsync(engine);

        Assert.Equal(["mar"], Both(plain, indexed, BlqlFilter.Gt("m", Jan)));
        Assert.Equal(["jan", "mar"], Both(plain, indexed, BlqlFilter.Lte("m", Mar)));
        Assert.Equal(["no", "yes"], Both(plain, indexed, BlqlFilter.Gte("m", false)));
        Assert.Equal(["yes"], Both(plain, indexed, BlqlFilter.Gt("m", false)));
        // A null bound matches no range; equality with null is unchanged.
        Assert.Empty(Both(plain, indexed, BlqlFilter.Lte("m", BsonValue.Null)));
        Assert.Equal(["null"], Sorted(plain.Query(BlqlFilter.Eq("m", BsonValue.Null)).ToList()));
        // $ne keeps the total order: everything but the two fives, the missing field included.
        Assert.Equal(Rows.Length - 2, plain.Query(BlqlFilter.Ne("m", 5)).ToList().Count);
    }
}
