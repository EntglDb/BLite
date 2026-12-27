using System.Text.Json.Nodes;
using BLite.Bson;
using BLite.Core;

namespace BLite.VSCode.Host.Tests;

/// <summary>Changes to many documents at once, and undoing changes.</summary>
public sealed class UndoTests : IAsyncLifetime
{
    private readonly string _directory = Directory.CreateTempSubdirectory("blite-host-tests-").FullName;
    private readonly HostClient _client = new();
    private readonly string _path;

    public UndoTests() => _path = Path.Combine(_directory, "app.db");

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        await _client.DisposeAsync();
        Directory.Delete(_directory, recursive: true);
    }

    private async Task SeedAsync(int count = 3, bool uniqueName = false)
    {
        using (var engine = new BLiteEngine(_path))
        {
            var items = engine.GetOrCreateCollection("items", BsonIdType.Int32);
            if (uniqueName) await items.CreateIndexAsync("name", unique: true);
            await items.InsertBulkAsync(Enumerable.Range(1, count).Select(i => items.CreateDocument(
                ["_id", "name", "price", "at", "data", "address", "city", "zip", "tags", "place", "n"], b => b
                    .AddId(new BsonId(i))
                    .AddString("name", $"Item {i}")
                    .Add("price", 1.50m + i)
                    .Add("at", BsonValue.FromDateTimeOffset(new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.FromHours(2))))
                    .Add("data", BsonValue.FromBinary([1, 2, 3]))
                    .Add("address", BsonValue.FromDocument(items.CreateDocument(["city", "zip"], a => a.AddString("city", "Rome").AddInt32("zip", i))))
                    .Add("tags", BsonValue.FromArray([BsonValue.FromString("a"), BsonValue.FromInt64(5)]))
                    .AddCoordinates("place", (41.9, 12.5))
                    .AddInt32("n", i))));
        }
        await _client.SendAsync("open", new { path = _path });
    }

    private Task<JsonNode> SendAsync(string method, string? filter = null, string[]? keys = null, string? field = null, string? text = null, int? id = null)
        => _client.SendAsync(method, new { path = _path, collection = "items", filter, keys, field, text, id });

    /// <summary>What every document holds, with the types.</summary>
    private async Task<string[]> ContentsAsync()
    {
        var page = await _client.SendAsync("query", new { path = _path, collection = "items", sort = """{"_id": 1}""", take = 1000, expand = new[] { "address" } });
        return page["rows"]!.AsArray().Select(row => $"{row!["id"]} {row["size"]} {row["cells"]!.ToJsonString()}").ToArray();
    }

    private async Task<string> CellAsync(string key, string field)
        => (string)JsonNode.Parse((string)(await _client.SendAsync("read", new { path = _path, collection = "items", key }))["json"]!)![field]!.ToString();

    [Fact]
    public async Task Undo_RestoresEveryKindOfChange()
    {
        await SeedAsync();
        var before = await ContentsAsync();
        var states = new List<string[]> { before };
        foreach (var change in new Func<Task>[]
        {
            () => _client.SendAsync("setField", new { path = _path, collection = "items", key = "int:1", field = "price", text = "9" }),
            () => _client.SendAsync("setField", new { path = _path, collection = "items", key = "int:1", field = "address.city", text = "Milan" }),
            () => _client.SendAsync("insert", new { path = _path, collection = "items", json = """{"_id": 4, "name": "New"}""" }),
            () => _client.SendAsync("replace", new { path = _path, collection = "items", key = "int:2", json = """{"name": "Only a name"}""" }),
            () => SendAsync("setFieldInMany", filter: "", field: "n", text: "0"),
            () => SendAsync("setFieldInMany", filter: "", field: "place", text: "[1.5, 2.5]"),
            () => SendAsync("delete", keys: ["int:2", "int:3"]),
            () => SendAsync("delete", filter: ""),
        })
        {
            await change();
            states.Add(await ContentsAsync());
        }
        Assert.Empty(states[^1]);

        for (var round = 0; round < 2; round++)
        {
            await _client.SendAsync("vacuum", new { path = _path });
            foreach (var state in Enumerable.Reverse(states).Skip(1))
            {
                Assert.Equal(0, (int)(await SendAsync("undo"))["skipped"]!);
                Assert.Equal(state, await ContentsAsync());
            }
            Assert.Null((await SendAsync("undo"))["count"]);
            foreach (var state in states.Skip(1))
            {
                Assert.Equal(0, (int)(await SendAsync("redo"))["skipped"]!);
                Assert.Equal(state, await ContentsAsync());
            }
            Assert.Null((await SendAsync("redo"))["count"]);
        }
    }

    [Fact]
    public async Task Undo_WorksAfterTheDatabaseWasReleasedAndReconnected()
    {
        await SeedAsync();
        var before = await ContentsAsync();
        await SendAsync("delete", filter: "");
        await Task.Delay(DatabaseConnection.IdleTime * 3);
        using (var application = new BLiteEngine(_path))
        {
            // Another program registers field names in the meantime.
            var other = application.GetOrCreateCollection("other");
            await other.InsertAsync(other.CreateDocument(["zzz", "yyy"], b => b.AddString("zzz", "1").AddString("yyy", "2")));
        }
        await _client.SendAsync("open", new { path = _path, readOnly = true });
        Assert.Equal("read_only", await _client.FailAsync("undo", new { path = _path, collection = "items" }));
        await _client.SendAsync("open", new { path = _path });

        var result = await SendAsync("undo");

        Assert.Equal((3, "inserted"), ((int)result["count"]!, (string)result["effect"]!));
        Assert.Equal(before, await ContentsAsync());
    }

    [Fact]
    public async Task Undo_LeavesDocumentsAloneThatChangedSince()
    {
        await SeedAsync();
        var edit = await SendAsync("setFieldInMany", filter: "", field: "name", text: "Same");
        await _client.SendAsync("setField", new { path = _path, collection = "items", key = "int:2", field = "n", text = "99" });

        var result = await SendAsync("undo", id: (int)edit["undoId"]!);

        Assert.Equal((2, 1), ((int)result["count"]!, (int)result["skipped"]!));
        Assert.Equal(["Item 1", "Same", "Item 3"], [await CellAsync("int:1", "name"), await CellAsync("int:2", "name"), await CellAsync("int:3", "name")]);
    }

    [Fact]
    public async Task Undo_ForgetsWhatWasDroppedOrFollowsAnotherChange()
    {
        await SeedAsync();
        await SendAsync("delete", keys: ["int:1"]);
        await SendAsync("undo");
        await SendAsync("setFieldInMany", filter: "", field: "n", text: "0");
        Assert.Null((await SendAsync("redo"))["count"]);

        await SendAsync("truncate");
        Assert.Null((await SendAsync("undo"))["count"]);
    }

    [Fact]
    public async Task Undo_ThatFailsKeepsTheChangeToTryAgain()
    {
        await SeedAsync(uniqueName: true);
        var id = (int)(await SendAsync("delete", keys: ["int:1"]))["undoId"]!;
        await _client.SendAsync("insert", new { path = _path, collection = "items", json = """{"_id": 9, "name": "Item 1"}""" });

        await Assert.ThrowsAsync<HostException>(() => SendAsync("undo", id: id)); // The unique name is taken.

        await SendAsync("delete", keys: ["int:9"]);
        Assert.Equal(1, (int)(await SendAsync("undo", id: id))["count"]!);
        Assert.Equal("Item 1", await CellAsync("int:1", "name"));
    }

    [Fact]
    public async Task SetFieldInMany_ChangesWhatMatchesAndKeepsTheTypes()
    {
        await SeedAsync(1200);
        var before = await ContentsAsync();

        var result = await SendAsync("setFieldInMany", filter: """{"n": {"$gt": 100}}""", field: "price", text: "7");

        Assert.Equal(1100, (int)result["count"]!);
        Assert.False((bool)result["isCancelled"]!);
        Assert.Equal([500, 1000, 1100], _client.Progress);
        Assert.Equal(1100, (int)await SendAsync("count", filter: """{"price": 7}"""));
        var row = (await _client.SendAsync("query", new { path = _path, collection = "items", filter = """{"n": 1200}""", take = 1 }))["rows"]![0]!;
        Assert.Equal("decimal", (string)row["cells"]!["price"]!["type"]!);

        // Those that have the value already are not written again.
        Assert.Equal(0, (int)(await SendAsync("setFieldInMany", filter: """{"n": {"$gt": 100}}""", field: "price", text: "7"))["count"]!);
        Assert.Equal(1100, (int)(await SendAsync("undo", id: (int)result["undoId"]!))["count"]!);
        Assert.Equal(before, await ContentsAsync());
    }

    [Fact]
    public async Task SetFieldInMany_WithAValueThatDoesNotFitChangesNothing()
    {
        await SeedAsync();
        // The last document has a field of another type.
        await _client.SendAsync("setField", new { path = _path, collection = "items", key = "int:3", field = "name", text = "x" });
        await _client.SendAsync("replace", new { path = _path, collection = "items", key = "int:3", json = """{"name": "x", "address": "text", "n": 3}""" });
        var before = await ContentsAsync();

        foreach (var (field, text) in new[] { ("n", "abc"), ("address.city", "Milan"), ("_id", "1") })
        {
            Assert.Equal("invalid", await _client.FailAsync("setFieldInMany", new { path = _path, collection = "items", filter = "", field, text }));
            Assert.Equal(before, await ContentsAsync());
        }
    }

    [Fact]
    public async Task ChangingMany_NeedsKeysOrAFilter()
    {
        await SeedAsync();
        Assert.Equal("bad_request", await _client.FailAsync("delete", new { path = _path, collection = "items" }));
        Assert.Equal("bad_request", await _client.FailAsync("setFieldInMany", new { path = _path, collection = "items", field = "n", text = "1" }));
        Assert.Equal(3, (await ContentsAsync()).Length);
        Assert.Equal(0, (int)(await SendAsync("delete", keys: []))["count"]!);
    }

    [Fact]
    public async Task Delete_CanBeCancelledAndUndone()
    {
        await SeedAsync(1000);
        await _client.SendAsync("close", new { path = _path });
        await _client.SendAsync("open", new { path = _path });
        var before = await ContentsAsync();
        var id = 0;
        var deleting = _client.SendAsync("delete", new { path = _path, collection = "items", filter = "" }, sent => id = sent);
        await _client.CancelAsync(id);

        try
        {
            // Too late to stop, or stopped between two batches.
            var result = await deleting;
            Assert.Equal((bool)result["isCancelled"]!, (int)result["count"]! < 1000);
            if ((int)result["count"]! > 0) await SendAsync("undo");
        }
        catch (HostException ex)
        {
            Assert.Equal(HostException.Cancelled, ex.Code);
        }
        Assert.Equal(before, await ContentsAsync());
    }

    [Fact]
    public async Task Measure_TellsHowManyMatch()
    {
        await SeedAsync();
        var measure = await SendAsync("measure", filter: """{"n": {"$gte": 2}}""");
        Assert.Equal((2, true), ((int)measure["count"]!, (bool)measure["canUndo"]!));
    }

    [Fact]
    public async Task Query_FiltersAndSortsByNestedFields()
    {
        await SeedAsync();
        await _client.SendAsync("setField", new { path = _path, collection = "items", key = "int:2", field = "address.since", text = """{"$date": "2026-05-01T00:00:00Z"}""" });
        var page = await _client.SendAsync("query", new { path = _path, collection = "items", take = 10, filter = """{"address.zip": {"$gte": 2}}""", sort = """{"address.zip": -1}""" });
        Assert.Equal(["int:3", "int:2"], page["rows"]!.AsArray().Select(row => (string)row!["id"]!));
        // The text is compared as the type of the nested field.
        Assert.Equal(1, (int)await SendAsync("count", filter: """{"address.since": {"$gt": "2026-01-01"}}"""));
    }

    [Fact]
    public async Task Query_ShowsTheFieldsOfExpandedObjects()
    {
        await SeedAsync();
        var page = await _client.SendAsync("query", new { path = _path, collection = "items", take = 10, expand = new[] { "address" } });

        var columns = page["columns"]!.AsArray().Select(name => (string)name!).ToList();
        Assert.Equal(["_id", "name", "price", "at", "data", "address.city", "address.zip", "tags", "place", "n"], columns);
        var row = await _client.SendAsync("setField", new { path = _path, collection = "items", key = "int:1", field = "address.zip", text = "7", expand = new[] { "address" } });
        Assert.Equal(("int", "7"), ((string)row["cells"]!["address.zip"]!["type"]!, (string)row["cells"]!["address.zip"]!["text"]!));
        Assert.Equal("Rome", (string)row["cells"]!["address.city"]!["text"]!);
    }
}
