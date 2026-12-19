using BLite.Bson;
using BLite.Core;
using BLite.Core.Indexing;
using BLite.Core.Query.Blql;

namespace BLite.Tests;

/// <summary>
/// BLQL <c>$nearVector</c> runs on the field's vector index and returns the k nearest documents,
/// nearest first (#346). Before the fix it matched every document and Take(k) returned the
/// first k in scan order.
/// </summary>
public class BlqlNearVectorTests : IDisposable
{
    private const int DocCount = 40;
    private readonly string _dbPath;
    private readonly BLiteEngine _engine;
    private readonly DynamicCollection _col;
    private readonly Dictionary<int, float[]> _vectors = new();

    public BlqlNearVectorTests()
    {
        _dbPath = Path.Combine(Path.GetTempPath(), $"blql_nearvector_{Guid.NewGuid()}.db");
        _engine = new BLiteEngine(_dbPath);
        _col = _engine.GetOrCreateCollection("vectors");
        Seed().GetAwaiter().GetResult();
    }

    public void Dispose()
    {
        _engine.Dispose();
        if (File.Exists(_dbPath)) File.Delete(_dbPath);
        var wal = Path.ChangeExtension(_dbPath, ".wal");
        if (File.Exists(wal)) File.Delete(wal);
    }

    private async Task Seed()
    {
        await _col.CreateVectorIndexAsync("embedding", dimensions: 3, metric: VectorMetric.L2);
        var rnd = new Random(346);
        // Insert in an order unrelated to the distance from the query vectors used below, so
        // "first k in scan order" and "k nearest" differ.
        for (int n = 0; n < DocCount; n++)
        {
            var v = new[] { (float)rnd.NextDouble() * 10, (float)rnd.NextDouble() * 10, (float)rnd.NextDouble() * 10 };
            _vectors[n] = v;
            int id = n;
            await _col.InsertAsync(_col.CreateDocument(["n", "parity", "embedding"], b => b
                .AddInt32("n", id)
                .AddString("parity", id % 2 == 0 ? "even" : "odd")
                .AddFloatArray("embedding", v)));
        }
        // A document without the vector field: never a neighbour.
        await _col.InsertAsync(_col.CreateDocument(["n", "parity"], b => b.AddInt32("n", 1000).AddString("parity", "even")));
        await _engine.CommitAsync();
    }

    private static readonly float[] Query = [9.5f, 0.5f, 9.5f];

    private List<int> BruteForceNearest(float[] query, int k, Func<int, bool>? where = null)
        => _vectors
            .OrderBy(kv => kv.Value.Zip(query, (a, b) => (a - b) * (a - b)).Sum())
            .Take(k)
            .Select(kv => kv.Key)
            .Where(n => where == null || where(n))
            .ToList();

    private static int N(BsonDocument doc)
    {
        Assert.True(doc.TryGetInt32("n", out var n));
        return n;
    }

    // ── Results ──────────────────────────────────────────────────────────────

    [Fact]
    public void Fluent_ReturnsKNearestInDistanceOrder()
    {
        var docs = _col.Query(BlqlFilter.NearVector("embedding", Query, 5)).ToList();
        Assert.Equal(BruteForceNearest(Query, 5), docs.Select(N).ToList());
    }

    [Fact]
    public void Json_ReturnsKNearestInDistanceOrder()
    {
        var docs = _col.Query("""{ "embedding": { "$nearVector": { "$vector": [9.5, 0.5, 9.5], "$k": 7 } } }""").ToList();
        Assert.Equal(BruteForceNearest(Query, 7), docs.Select(N).ToList());
    }

    [Fact]
    public async Task AsyncEnumerable_ReturnsKNearestInDistanceOrder()
    {
        var docs = new List<BsonDocument>();
        await foreach (var d in _col.Query(BlqlFilter.NearVector("embedding", Query, 4)).AsAsyncEnumerable())
            docs.Add(d);
        Assert.Equal(BruteForceNearest(Query, 4), docs.Select(N).ToList());
    }

    [Fact]
    public void KLargerThanCollection_ReturnsEveryIndexedDocument()
    {
        var docs = _col.Query(BlqlFilter.NearVector("embedding", Query, 500)).ToList();
        Assert.Equal(BruteForceNearest(Query, DocCount), docs.Select(N).ToList());
    }

    [Fact]
    public void WithAnotherCondition_FiltersTheKNearest()
    {
        // Atlas-style: the k nearest first, then the other conditions (fewer than k may remain).
        var filter = BlqlFilter.And(BlqlFilter.NearVector("embedding", Query, 10), BlqlFilter.Eq("parity", "even"));
        var docs = _col.Query(filter).ToList();
        var expected = BruteForceNearest(Query, 10, n => n % 2 == 0);
        Assert.Equal(expected, docs.Select(N).ToList());
        Assert.True(expected.Count < 10);
    }

    [Fact]
    public void Json_WithAnotherCondition_FiltersTheKNearest()
    {
        var docs = _col.Query("""
            { "$and": [
                { "parity": "odd" },
                { "embedding": { "$nearVector": { "$vector": [9.5, 0.5, 9.5], "$k": 10, "$metric": "l2" } } }
            ] }
            """).ToList();
        Assert.Equal(BruteForceNearest(Query, 10, n => n % 2 == 1), docs.Select(N).ToList());
    }

    [Fact]
    public void QueryAnd_AddsConditionToNearVector()
    {
        var docs = _col.Query(BlqlFilter.NearVector("embedding", Query, 10)).And(BlqlFilter.Gte("n", 20)).ToList();
        Assert.Equal(BruteForceNearest(Query, 10, n => n >= 20), docs.Select(N).ToList());
    }

    [Fact]
    public void SkipTake_ApplyAfterDistanceOrder()
    {
        var docs = _col.Query(BlqlFilter.NearVector("embedding", Query, 8)).Skip(2).Take(3).ToList();
        Assert.Equal(BruteForceNearest(Query, 8).Skip(2).Take(3).ToList(), docs.Select(N).ToList());
    }

    [Fact]
    public void Sort_ReordersTheKNearest()
    {
        var docs = _col.Query(BlqlFilter.NearVector("embedding", Query, 6)).OrderByDescending("n").ToList();
        Assert.Equal(BruteForceNearest(Query, 6).OrderByDescending(n => n).ToList(), docs.Select(N).ToList());
    }

    [Fact]
    public void Projection_IsApplied()
    {
        var docs = _col.Query(BlqlFilter.NearVector("embedding", Query, 3))
            .Project(BlqlProjection.Include("n"))
            .ToList();
        Assert.Equal(BruteForceNearest(Query, 3), docs.Select(N).ToList());
        Assert.All(docs, d => Assert.False(d.TryGetValue("embedding", out _)));
    }

    [Fact]
    public void Count_CountsTheKNearestThatMatch()
    {
        Assert.Equal(5, _col.Query(BlqlFilter.NearVector("embedding", Query, 5)).Count());
        var filter = BlqlFilter.And(BlqlFilter.NearVector("embedding", Query, 10), BlqlFilter.Eq("parity", "even"));
        Assert.Equal(BruteForceNearest(Query, 10, n => n % 2 == 0).Count, _col.Query(filter).Count());
    }

    [Fact]
    public void First_ReturnsTheNearest()
    {
        var doc = _col.Query(BlqlFilter.NearVector("embedding", Query, 5)).First();
        Assert.Equal(BruteForceNearest(Query, 1)[0], N(doc));
    }

    [Fact]
    public void Any_HonoursNearVectorAndSkip()
    {
        Assert.True(_col.Query(BlqlFilter.NearVector("embedding", Query, 3)).Any());
        Assert.True(_col.Query(BlqlFilter.NearVector("embedding", Query, 3)).Skip(2).Any());
        Assert.False(_col.Query(BlqlFilter.NearVector("embedding", Query, 3)).Skip(3).Any());
        Assert.False(_col.Query(BlqlFilter.And(BlqlFilter.NearVector("embedding", Query, 3), BlqlFilter.Eq("n", 1000))).Any());
    }

    [Fact]
    public void ExplicitMetric_MatchingIndex_IsAccepted()
    {
        var docs = _col.Query(BlqlFilter.NearVector("embedding", Query, 3, "euclidean")).ToList();
        Assert.Equal(BruteForceNearest(Query, 3), docs.Select(N).ToList());
    }

    [Fact]
    public async Task CosineIndex_DefaultMetric_UsesIndex()
    {
        var col = _engine.GetOrCreateCollection("cosine_vectors");
        await col.CreateVectorIndexAsync("emb", dimensions: 2);
        float[][] vectors = [[1f, 0f], [0f, 1f], [1f, 1f], [-1f, 0.1f]];
        for (int i = 0; i < vectors.Length; i++)
        {
            int id = i;
            await col.InsertAsync(col.CreateDocument(["n", "emb"], b => b.AddInt32("n", id).AddFloatArray("emb", vectors[id])));
        }
        await _engine.CommitAsync();

        var docs = col.Query("""{ "emb": { "$nearVector": { "$vector": [1.0, 0.1], "$k": 2 } } }""").ToList();
        Assert.Equal([0, 2], docs.Select(N).ToList());
    }

    // ── Errors instead of matching everything ────────────────────────────────

    [Fact]
    public void NoVectorIndex_Throws()
    {
        var ex = Assert.Throws<InvalidOperationException>(() =>
            _col.Query(BlqlFilter.NearVector("other", [1f, 2f, 3f], 3)).ToList());
        Assert.Contains("other", ex.Message);
        Assert.Contains("CreateVectorIndexAsync", ex.Message);
        Assert.Throws<InvalidOperationException>(() => _col.Query(BlqlFilter.NearVector("other", [1f, 2f, 3f], 3)).Count());
        Assert.Throws<InvalidOperationException>(() => _col.Query(BlqlFilter.NearVector("other", [1f, 2f, 3f], 3)).Any());
        Assert.Throws<InvalidOperationException>(() => _col.Query(BlqlFilter.NearVector("other", [1f, 2f, 3f], 3)).FirstOrDefault());
    }

    [Fact]
    public void MetricMismatch_Throws()
    {
        var ex = Assert.Throws<InvalidOperationException>(() =>
            _col.Query("""{ "embedding": { "$nearVector": { "$vector": [1, 2, 3], "$k": 3, "$metric": "cosine" } } }""").ToList());
        Assert.Contains("Cosine", ex.Message);
        Assert.Contains("L2", ex.Message);
    }

    [Fact]
    public void DimensionMismatch_Throws()
    {
        Assert.Throws<ArgumentException>(() =>
            _col.Query(BlqlFilter.NearVector("embedding", [1f, 2f], 3)).ToList());
    }

    [Fact]
    public void InsideOr_Throws()
    {
        var filter = BlqlFilter.Or(BlqlFilter.NearVector("embedding", Query, 3), BlqlFilter.Eq("n", 1));
        Assert.Throws<NotSupportedException>(() => _col.Query(filter).ToList());
        Assert.Throws<NotSupportedException>(() => _col.Query(filter).Count());
        Assert.Throws<NotSupportedException>(() => _col.Query(BlqlFilter.Eq("n", 1)).Or(BlqlFilter.NearVector("embedding", Query, 3)).Any());
    }

    [Fact]
    public void Json_InsideOrOrNot_Throws()
    {
        Assert.Throws<NotSupportedException>(() => _col.Query("""
            { "$or": [ { "n": 1 }, { "embedding": { "$nearVector": { "$vector": [1, 2, 3], "$k": 3 } } } ] }
            """).ToList());
        Assert.Throws<NotSupportedException>(() => _col.Query("""
            { "embedding": { "$not": { "$nearVector": { "$vector": [1, 2, 3], "$k": 3 } } } }
            """).ToList());
    }

    [Fact]
    public void InsideNot_Throws()
    {
        Assert.Throws<NotSupportedException>(() =>
            _col.Query(BlqlFilter.Not(BlqlFilter.NearVector("embedding", Query, 3))).ToList());
    }

    [Fact]
    public void TwoNearVectors_Throws()
    {
        var filter = BlqlFilter.And(BlqlFilter.NearVector("embedding", Query, 3), BlqlFilter.NearVector("embedding", [1f, 1f, 1f], 3));
        Assert.Throws<NotSupportedException>(() => _col.Query(filter).ToList());
    }

    [Fact]
    public void Matches_OnASingleDocument_Throws()
    {
        var doc = _col.CreateDocument(["n"], b => b.AddInt32("n", 1));
        Assert.Throws<NotSupportedException>(() => BlqlFilter.NearVector("embedding", Query, 3).Matches(doc));
    }

    // ── Validation ───────────────────────────────────────────────────────────

    [Theory]
    [InlineData("""{ "e": { "$nearVector": { "$vector": [1], "$k": 0 } } }""")]
    [InlineData("""{ "e": { "$nearVector": { "$vector": [1], "$k": -3 } } }""")]
    [InlineData("""{ "e": { "$nearVector": { "$vector": [1], "$k": "5" } } }""")]
    [InlineData("""{ "e": { "$nearVector": { "$vector": [1], "$k": 1.5 } } }""")]
    [InlineData("""{ "e": { "$nearVector": { "$vector": [1], "$metric": "manhattan" } } }""")]
    [InlineData("""{ "e": { "$nearVector": { "$vector": [1], "$metric": 1 } } }""")]
    [InlineData("""{ "e": { "$nearVector": { "$vector": ["a"] } } }""")]
    [InlineData("""{ "e": { "$nearVector": { "$vector": [] } } }""")]
    public void Parser_InvalidArguments_ThrowFormatException(string json)
    {
        Assert.Throws<FormatException>(() => BlqlFilterParser.Parse(json));
    }

    [Fact]
    public void Fluent_InvalidArguments_Throw()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => BlqlFilter.NearVector("e", [1f], 0));
        Assert.Throws<ArgumentException>(() => BlqlFilter.NearVector("e", [], 3));
        Assert.Throws<ArgumentException>(() => BlqlFilter.NearVector("e", [1f], 3, "manhattan"));
    }
}
