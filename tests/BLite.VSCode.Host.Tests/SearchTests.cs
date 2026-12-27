using System.Text.Json.Nodes;
using BLite.Bson;
using BLite.Core;

namespace BLite.VSCode.Host.Tests;

/// <summary>Filters that use full-text, vector and location search.</summary>
public sealed class SearchTests : IAsyncLifetime
{
    private readonly string _directory = Directory.CreateTempSubdirectory("blite-host-tests-").FullName;
    private readonly HostClient _client = new();
    private readonly string _path;

    public SearchTests() => _path = Path.Combine(_directory, "app.db");

    public async Task InitializeAsync()
    {
        using (var engine = new BLiteEngine(_path))
        {
            var notes = engine.GetOrCreateCollection("notes", BsonIdType.Int32);
            await notes.CreateFullTextIndexAsync("text");
            await notes.CreateVectorIndexAsync("meta.embedding", 3);
            (string Text, float[] Vector, double Latitude)[] items =
            [
                ("the quick brown fox and some more words to make this one long", [1, 0, 0], 41.9),
                ("quick quick fox", [0.9f, 0.1f, 0], 45.4),
                ("a slow turtle", [0, 1, 0], 41.8),
                ("quick turtle", [0, 0, 1], 51.5),
            ];
            await notes.InsertBulkAsync(items.Select((item, i) => notes.CreateDocument(["_id", "text", "meta", "embedding", "at", "n"], b => b
                .AddId(new BsonId(i + 1))
                .AddString("text", item.Text)
                .Add("meta", BsonValue.FromDocument(notes.CreateDocument(["embedding"], m => m
                    .Add("embedding", BsonValue.FromArray([.. item.Vector.Select(x => BsonValue.FromDouble(x))])))))
                .AddCoordinates("at", (item.Latitude, 12.5))
                .AddInt32("n", i + 1))));
        }
        await _client.SendAsync("open", new { path = _path });
    }

    public async Task DisposeAsync()
    {
        await _client.DisposeAsync();
        Directory.Delete(_directory, recursive: true);
    }

    private async Task<string> IdsAsync(string filter, string? sort = null, int skip = 0, int take = 10)
    {
        var page = await _client.SendAsync("query", new { path = _path, collection = "notes", filter, sort, skip, take });
        return string.Join(' ', page["rows"]!.AsArray().Select(row => ((string)row!["id"]!)["int:".Length..]));
    }

    private async Task<int> CountAsync(string filter) => (int)await _client.SendAsync("count", new { path = _path, collection = "notes", filter });

    [Fact]
    public async Task Search_FindsWordsTheBestMatchFirst()
    {
        const string quick = """{"text": {"$search": "QUICK"}}""";
        Assert.Equal("2 4 1", await IdsAsync(quick));
        Assert.Equal(3, await CountAsync(quick));
        Assert.Equal("4", await IdsAsync(quick, skip: 1, take: 1));
        Assert.Equal("4 2 1", await IdsAsync(quick, sort: """{"n": -1}"""));
        Assert.Equal("4 1", await IdsAsync("""{"$and": [{"text": {"$search": "quick"}}, {"n": {"$ne": 2}}]}"""));
        Assert.Equal("2 1", await IdsAsync("""{"text": {"$search": "fox quick"}}"""));
        Assert.Equal("", await IdsAsync("""{"text": {"$search": "nothing"}}"""));
    }

    [Fact]
    public async Task SimilarTo_FindsTheNearestVectors()
    {
        Assert.Equal("1 2", await IdsAsync("""{"meta.embedding": {"$similarTo": {"$document": "int:1", "$k": 2}}}"""));
        Assert.Equal("2", await IdsAsync("""{"$and": [{"n": {"$gt": 1}}, {"meta.embedding": {"$similarTo": {"$document": "int:1", "$k": 2}}}]}"""));
        Assert.Equal(4, await CountAsync("""{"meta.embedding": {"$similarTo": {"$document": "int:1"}}}"""));
    }

    [Fact]
    public async Task GeoNear_FindsPointsWithinADistance()
        => Assert.Equal("1 3", await IdsAsync("""{"at": {"$geoNear": {"$center": [12.5, 41.9], "$maxDistance": 50}}}"""));

    [Fact]
    public async Task Changes_ApplyToWhatASearchFinds()
    {
        var result = await _client.SendAsync("delete", new { path = _path, collection = "notes", filter = """{"text": {"$search": "turtle"}}""" });
        Assert.Equal(2, (int)result["count"]!);
        Assert.Equal("1 2", await IdsAsync("", sort: """{"n": 1}"""));
        await _client.SendAsync("undo", new { path = _path, collection = "notes" });
        // The indexes have the documents again too.
        Assert.Equal(2, await CountAsync("""{"text": {"$search": "turtle"}}"""));
        Assert.Equal("3", await IdsAsync("""{"meta.embedding": {"$similarTo": {"$document": "int:3", "$k": 1}}}"""));
    }

    [Theory]
    [InlineData("""{"n": {"$search": "1"}}""", "no full-text index")]
    [InlineData("""{"$or": [{"text": {"$search": "fox"}}, {"n": 1}]}""", "“and” only")]
    [InlineData("""{"$not": {"text": {"$search": "fox"}}}""", "“and” only")]
    [InlineData("""{"$and": [{"text": {"$search": "fox"}}, {"text": {"$search": "quick"}}]}""", "one search")]
    [InlineData("""{"text": {"$search": 1}}""", "needs a text")]
    [InlineData("""{"at": {"$similarTo": {"$document": "int:1"}}}""", "no index for similarity")]
    [InlineData("""{"text": {"$similarTo": {"$document": "int:1"}}}""", "no vector")]
    [InlineData("""{"meta.embedding": {"$similarTo": {"$document": "int:1", "$k": 0}}}""", "above 0")]
    public async Task Search_SaysWhatIsWrong(string filter, string expected)
    {
        var error = await Assert.ThrowsAsync<HostException>(() => IdsAsync(filter));
        Assert.Equal(HostException.Invalid, error.Code);
        Assert.Contains(expected, error.Message);
    }

    [Fact]
    public async Task Fields_TellWhatCanBeSearched()
    {
        var fields = (await _client.SendAsync("fields", new { path = _path, collection = "notes" })).AsArray().ToDictionary(field => (string)field!["name"]!, field => field!);
        Assert.True((bool)fields["text"]["hasTextIndex"]!);
        Assert.True((bool)fields["meta.embedding"]["hasVectorIndex"]!);
        Assert.False((bool)fields["n"]["hasTextIndex"]!);
    }
}
