using BLite.Bson;
using BLite.Core;
using BLite.Core.Query.Blql;

namespace BLite.Tests;

/// <summary>BLQL filters and sorts on fields inside other documents, such as <c>address.city</c>.</summary>
public class BlqlNestedFieldTests : IDisposable
{
    private readonly string _dbPath = Path.Combine(Path.GetTempPath(), $"blite_blql_nested_{Guid.NewGuid():N}.db");
    private readonly BLiteEngine _engine;
    private readonly DynamicCollection _people;

    public BlqlNestedFieldTests()
    {
        _engine = new BLiteEngine(_dbPath);
        _people = _engine.GetOrCreateCollection("people", BsonIdType.Int32);
    }

    public void Dispose()
    {
        _engine.Dispose();
        File.Delete(_dbPath);
        File.Delete(Path.ChangeExtension(_dbPath, ".wal"));
    }

    private static readonly string[] s_fields =
        ["_id", "name", "address", "city", "zip", "geo", "at", "level", "tags", "scores", "address.city"];

    private Task InsertAsync(int id, Action<BsonDocumentBuilder> build)
        => _people.InsertAsync(_people.CreateDocument(s_fields, b => { b.AddId(new BsonId(id)); build(b); })).AsTask();

    private async Task SeedAsync()
    {
        string[] cities = ["Rome", "Milan", "Paris"];
        for (var i = 0; i < 9; i++)
        {
            var (city, zip) = (cities[i % 3], 100 + i);
            await InsertAsync(i, b => b.AddString("name", $"p{i}").AddDocument("address", a => a
                .AddString("city", city)
                .AddInt32("zip", zip)
                .AddDocument("geo", g => g.AddInt32("level", zip % 4))));
        }
        await InsertAsync(20, b => b.AddString("name", "no address"));
        await InsertAsync(21, b => b.AddString("address", "Rome, not a document"));
        await InsertAsync(22, b => b.AddNull("address"));
        await InsertAsync(23, b => b.AddDocument("address", a => a.AddNull("city")));
    }

    private int[] Ids(string filter, string? sort = null)
    {
        var query = _people.Query(filter);
        if (sort != null) query = query.Sort(sort);
        return query.ToList().Select(d => { d.TryGetId(out var id); return id.AsInt32(); }).ToArray();
    }

    public static TheoryData<string, int[]> Filters => new()
    {
        { """{"address.city": "Rome"}""", [0, 3, 6] },
        { """{"Address.City": "Rome"}""", [0, 3, 6] },
        { """{"address.city": {"$ne": "Rome"}}""", [1, 2, 4, 5, 7, 8, 20, 21, 22, 23] },
        { """{"address.zip": {"$gte": 106}}""", [6, 7, 8] },
        { """{"address.zip": {"$gt": 101, "$lt": 104}}""", [2, 3] },
        { """{"address.city": {"$in": ["Milan", "Oslo"]}}""", [1, 4, 7] },
        { """{"address.city": {"$exists": true}}""", [0, 1, 2, 3, 4, 5, 6, 7, 8] },
        { """{"address.city": {"$exists": false}}""", [20, 21, 22, 23] },
        { """{"address.city": {"$startsWith": "Mi"}}""", [1, 4, 7] },
        { """{"address.city": {"$endsWith": "is"}}""", [2, 5, 8] },
        { """{"address.city": {"$contains": "om"}}""", [0, 3, 6] },
        { """{"address.city": {"$regex": "^[PR]"}}""", [0, 2, 3, 5, 6, 8] },
        { """{"address.zip": {"$mod": [4, 0]}}""", [0, 4, 8] },
        { """{"address.geo.level": 3}""", [3, 7] },
        { """{"address.city": "Rome", "address.zip": 103}""", [3] },
        { """{"$or": [{"address.city": "Milan"}, {"address.zip": 100}]}""", [0, 1, 4, 7] },
        { """{"address.city.name": "Rome"}""", [] },
        { """{"address.": "Rome"}""", [] },
        { """{".city": "Rome"}""", [] },
    };

    [Theory]
    [MemberData(nameof(Filters))]
    public async Task Filter_FindsTheSameWithAndWithoutIndexes(string filter, int[] expected)
    {
        await SeedAsync();
        Assert.Equal(expected, Ids(filter).Order());
        Assert.Equal(expected.Length, _people.Query(filter).Count());

        await _people.CreateIndexAsync("address.city");
        await _people.CreateIndexAsync("address.zip");
        Assert.Equal(expected, Ids(filter).Order());
        Assert.Equal(expected.Length, _people.Query(filter).Count());
    }

    [Fact]
    public async Task Filter_OnArraysInsideDocuments()
    {
        await InsertAsync(1, b => b.AddDocument("address", a => a.Add("tags", BsonValue.FromArray([BsonValue.FromString("home"), BsonValue.FromString("main")]))));
        await InsertAsync(2, b => b.AddDocument("address", a => a.Add("tags", BsonValue.FromArray([BsonValue.FromString("work")]))));

        Assert.Equal([1], Ids("""{"address.tags": {"$size": 2}}"""));
        Assert.Equal([1], Ids("""{"address.tags": {"$all": ["main"]}}"""));
        Assert.Equal([2], Ids("""{"address.tags": {"$elemMatch": {"$eq": "work"}}}"""));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Sort_OrdersByTheNestedValue(bool indexed)
    {
        await SeedAsync();
        if (indexed) await _people.CreateIndexAsync("address.zip");

        Assert.Equal([8, 7, 6], Ids("""{"address.zip": {"$gt": 105}}""", """{"address.zip": -1}"""));
        // Documents without the field come first, as for a field of the document itself.
        Assert.Equal([0, 1, 2, 3, 4, 5, 6, 7, 8], Ids("{}", """{"address.zip": 1}""").Skip(4));
        Assert.Equal([1, 4, 7, 2, 5, 8, 0, 3, 6], Ids("""{"address.zip": {"$gte": 100}}""", """{"address.city": 1, "address.zip": 1}"""));
    }

    [Fact]
    public async Task Filter_UsesTheIndexOnTheNestedField()
    {
        await SeedAsync();
        await _people.CreateIndexAsync("address.city", name: "by_city");
        Assert.Equal("by_city", _people.FindBTreeIndexForField("address.city"));
        Assert.True(BlqlFilter.Eq("Address.City", "Rome").TryGetIndexCandidate(out var candidate));
        Assert.Equal("address.city", candidate.Field);
    }

    [Fact]
    public async Task FieldWhoseNameHasADot_IsStillFound()
    {
        await InsertAsync(1, b => b.AddString("address.city", "Rome"));
        await InsertAsync(2, b => b.AddString("address.city", "Oslo").AddDocument("address", a => a.AddString("city", "Rome")));

        Assert.Equal([1, 2], Ids("""{"address.city": "Rome"}""").Order());
        // The nested value comes first when a document has both.
        Assert.Empty(Ids("""{"address.city": "Oslo"}"""));
    }
}
