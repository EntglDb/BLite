using System.Globalization;
using System.Text.Json.Nodes;
using BLite.Bson;
using BLite.Core;
using BLite.Core.Encryption;
using BLite.Core.Storage;
using BLite.Shared;
using BLite.Tests;
using BLite.VSCode.Host;

namespace BLite.VSCode.Host.Tests;

public sealed class HostServerTests : IAsyncLifetime
{
    private readonly string _directory = Directory.CreateTempSubdirectory("blite-host-tests-").FullName;
    private readonly HostClient _client = new();
    private readonly string _path;

    public HostServerTests() => _path = Path.Combine(_directory, "app.db");

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        await _client.DisposeAsync();
        Directory.Delete(_directory, recursive: true);
    }

    private string File_(string name) => Path.Combine(_directory, name);

    private async Task SeedAsync(int count = 3)
    {
        using var engine = new BLiteEngine(_path);
        var people = engine.GetOrCreateCollection("people");
        await people.InsertBulkAsync(Enumerable.Range(1, count).Select(i => people.CreateDocument(["_id", "name", "age"], b => b
            .AddId(new ObjectId(Convert.FromHexString(i.ToString("x24"))))
            .AddString("name", $"Person {i}")
            .AddInt32("age", 20 + i))));
    }

    private Task<JsonNode> OpenAsync(bool readOnly = false) => _client.SendAsync("open", new { path = _path, readOnly });

    private Task<JsonNode> QueryAsync(string collection = "people", string? filter = null, string? sort = null, int skip = 0, int take = 100)
        => _client.SendAsync("query", new { path = _path, collection, filter, sort, skip, take });

    // ── Opening ──────────────────────────────────────────────────────────────

    [Fact]
    public async Task Open_ListsCollectionsAndIndexes()
    {
        await SeedAsync();
        using (var engine = new BLiteEngine(_path))
        {
            engine.ListCollections();
            await engine.GetCollection("people")!.CreateIndexAsync("name", unique: true);
            var orders = engine.GetOrCreateCollection("orders", BsonIdType.Int32);
            await orders.InsertAsync(orders.CreateDocument(["_id"], b => b.AddId(new BsonId(1))));
        }

        var info = await OpenAsync();

        var collections = info["collections"]!.AsArray();
        Assert.Equal(["orders", "people"], collections.Select(c => (string)c!["name"]!));
        Assert.Equal("Int32", (string)collections[0]!["idType"]!);
        var index = Assert.Single(collections[1]!["indexes"]!.AsArray())!;
        Assert.Equal("name", (string)index["field"]!);
        Assert.True((bool)index["isUnique"]!);
    }

    [Fact]
    public async Task Open_LeavesTheDatabaseFreeForTheApplication()
    {
        await SeedAsync();
        await OpenAsync();
        await QueryAsync();
        await Task.Delay(DatabaseConnection.IdleTime * 3);

        using (var application = new BLiteEngine(_path))
        {
            Assert.Equal("busy", await _client.FailAsync("query", new { path = _path, collection = "people", take = 1 }));
        }

        Assert.Equal(3, (await QueryAsync())["rows"]!.AsArray().Count);
    }

    [Fact]
    public async Task Open_WaitsForAnApplicationThatIsClosing()
    {
        await SeedAsync();
        await OpenAsync();
        await Task.Delay(DatabaseConnection.IdleTime * 3);
        var application = new BLiteEngine(_path);

        var query = QueryAsync();
        await Task.Delay(200);
        application.Dispose();

        Assert.Equal(3, (await query)["rows"]!.AsArray().Count);
    }

    [Fact]
    public async Task Open_WorksNextToAnApplicationThatSharesTheDatabase()
    {
        await SeedAsync();
        using var application = new BLiteEngine(_path, PageFileConfig.Default with { AllowMultiProcessAccess = true });
        application.ListCollections();
        var people = application.GetCollection("people")!;

        await OpenAsync();
        await people.InsertAsync(people.CreateDocument(["name"], b => b.AddString("name", "From the application")));
        Assert.Equal(4, (await QueryAsync())["rows"]!.AsArray().Count);

        await _client.SendAsync("insert", new { path = _path, collection = "people", json = """{"name": "From the extension"}""" });
        Assert.Equal(5, await people.CountAsync());
    }

    [Fact]
    public async Task Open_RefusesOtherFilesAndLeavesThemAlone()
    {
        foreach (var content in new[] { "SQLite format 3\0 and then some more bytes", "", "{}" })
        {
            await File.WriteAllTextAsync(_path, content);
            Assert.Equal("not_blite", await _client.FailAsync("open", new { path = _path }));
            Assert.Equal(content, await File.ReadAllTextAsync(_path));
        }
        Assert.Equal("not_found", await _client.FailAsync("open", new { path = File_("missing.db") }));
        Assert.False(File.Exists(File_("missing.db")));
    }

    [Fact]
    public async Task Open_ReadOnly_NeverTouchesTheFiles()
    {
        await SeedAsync();
        var before = Directory.GetFiles(_directory).ToDictionary(f => f, File.ReadAllBytes);
        Assert.Contains(before, file => file.Key.EndsWith(".wal") && file.Value.Length > 0); // Something to recover.

        await OpenAsync(readOnly: true);
        Assert.Equal(3, (await QueryAsync())["rows"]!.AsArray().Count);
        Assert.Equal("read_only", await _client.FailAsync("insert", new { path = _path, collection = "people", json = "{}" }));

        Assert.Equal(before.Keys.Order(), Directory.GetFiles(_directory).Order());
        foreach (var (file, content) in before) Assert.Equal(content, File.ReadAllBytes(file));
    }

    [Fact]
    public async Task Open_CanSwitchBetweenReadOnlyAndWritableRightAfterAnOperation()
    {
        await SeedAsync();
        await OpenAsync();
        await QueryAsync();
        Assert.True((bool)(await _client.SendAsync("open", new { path = _path, readOnly = true }))["isReadOnly"]!);
        await QueryAsync();
        Assert.False((bool)(await _client.SendAsync("open", new { path = _path }))["isReadOnly"]!);
    }

    [Fact]
    public async Task Open_Encrypted_AsksForThePassphrase()
    {
        using (var engine = new BLiteEngine(_path, new CryptoOptions("secret")))
        {
            var people = engine.GetOrCreateCollection("people");
            await people.InsertAsync(people.CreateDocument(["name"], b => b.AddString("name", "Ada")));
        }

        Assert.Equal("passphrase_required", await _client.FailAsync("open", new { path = _path }));
        Assert.Equal("wrong_passphrase", await _client.FailAsync("open", new { path = _path, passphrase = "wrong" }));
        var info = await _client.SendAsync("open", new { path = _path, passphrase = "secret" });
        Assert.True((bool)info["isEncrypted"]!);
        Assert.Single((await QueryAsync())["rows"]!.AsArray());
    }

    [Theory]
    [InlineData(8192)]
    [InlineData(16384)]
    [InlineData(32768)]
    public async Task Open_WithAMasterKey(int pageSize)
    {
        var key = Enumerable.Range(1, 32).Select(i => (byte)(i * 7)).ToArray();
        using (var engine = new BLiteEngine(_path, CryptoOptions.FromMasterKey(key), baseConfig: PageFileConfig.Default with { PageSize = pageSize }))
        {
            var people = engine.GetOrCreateCollection("people");
            await people.InsertAsync(people.CreateDocument(["name"], b => b.AddString("name", "Ada")));
        }

        Assert.Equal("master_key_required", await _client.FailAsync("open", new { path = _path }));
        Assert.Equal("wrong_master_key", await _client.FailAsync("open", new { path = _path, passphrase = "not a key" }));
        Assert.Equal("wrong_master_key", await _client.FailAsync("open", new { path = _path, passphrase = new string('0', 64) }));
        foreach (var text in new[] { Convert.ToHexString(key), Convert.ToBase64String(key) })
            foreach (var readOnly in new[] { true, false })
            {
                var info = await _client.SendAsync("open", new { path = _path, passphrase = text, readOnly });
                Assert.True((bool)info["isEncrypted"]!);
                Assert.Single((await QueryAsync())["rows"]!.AsArray());
            }
        await _client.SendAsync("insert", new { path = _path, collection = "people", json = """{"name": "Grace"}""" });
        await CloseAsync();
        using var reopened = new BLiteEngine(_path, CryptoOptions.FromMasterKey(key), baseConfig: PageFileConfig.Default with { PageSize = pageSize });
        Assert.Equal(2, await reopened.GetOrCreateCollection("people").CountAsync());
    }

    // An application that stopped leaves committed work in the log, which opening replays.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Open_WithTheWrongSecret_LosesNothing(bool masterKey)
    {
        var key = Enumerable.Repeat((byte)7, 32).ToArray();
        CryptoOptions Secret() => masterKey ? CryptoOptions.FromMasterKey(key) : new CryptoOptions("secret");
        var source = File_("source/test.db");
        Directory.CreateDirectory(Path.GetDirectoryName(source)!);
        using (var engine = new BLiteEngine(source, Secret(), baseConfig: PageFileConfig.Default with { AllowMultiProcessAccess = true }))
        {
            var people = engine.GetOrCreateCollection("people");
            await people.InsertAsync(people.CreateDocument(["name"], b => b.AddString("name", "Ada")));
            await engine.CommitAsync();
            foreach (var file in Directory.EnumerateFiles(Path.GetDirectoryName(source)!, "*", SearchOption.AllDirectories))
            {
                if (file.EndsWith("-shm")) continue;
                var copy = Path.Combine(_directory, Path.GetRelativePath(Path.GetDirectoryName(source)!, file));
                Directory.CreateDirectory(Path.GetDirectoryName(copy)!);
                using var input = new FileStream(file, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
                using var output = File.Create(copy);
                await input.CopyToAsync(output);
            }
        }
        var path = File_("test.db");
        Assert.NotEqual(0, new FileInfo(File_(masterKey ? "wal/test.wal" : "test.wal")).Length);

        await _client.FailAsync("open", new { path, passphrase = masterKey ? new string('0', 64) : "wrong" });
        await _client.SendAsync("open", new { path, passphrase = masterKey ? Convert.ToHexString(key) : "secret" });
        Assert.Equal(1, (int)await _client.SendAsync("count", new { path, collection = "people" }));
    }

    [Fact]
    public async Task Open_ServerLayout()
    {
        using (var engine = new BLiteEngine(_path, PageFileConfig.Server(_path)))
        {
            var people = engine.GetOrCreateCollection("people");
            await people.InsertAsync(people.CreateDocument(["name"], b => b.AddString("name", "Ada")));
        }

        foreach (var readOnly in new[] { true, false })
        {
            await OpenAsync(readOnly);
            Assert.Single((await QueryAsync())["rows"]!.AsArray());
        }
    }

    [Fact]
    public async Task Create_MakesAnEmptyDatabaseButNeverOverAnotherFile()
    {
        Assert.Empty((await _client.SendAsync("create", new { path = _path }))["collections"]!.AsArray());
        Assert.Equal("invalid", await _client.FailAsync("create", new { path = _path }));
    }

    // ── Queries ──────────────────────────────────────────────────────────────

    [Fact]
    public async Task Query_FiltersSortsAndPages()
    {
        await SeedAsync(10);
        await OpenAsync();

        var page = await QueryAsync(filter: """{"age": {"$gt": 22}}""", sort: """{"age": -1}""", skip: 2, take: 3);

        Assert.Equal(["28", "27", "26"], page["rows"]!.AsArray().Select(r => (string)r!["cells"]!["age"]!["text"]!));
        Assert.Equal(["_id", "name", "age"], page["columns"]!.AsArray().Select(c => (string)c!));
        Assert.True((bool)page["hasMore"]!);
        Assert.False((bool)(await QueryAsync(skip: 5, take: 5))["hasMore"]!);
        Assert.Equal(8, (int)await _client.SendAsync("count", new { path = _path, collection = "people", filter = """{"age": {"$gt": 22}}""" }));
    }

    [Theory]
    [InlineData("{")]
    [InlineData("[]")]
    [InlineData("""{"$where": 1}""")]
    public async Task Query_ReportsAnInvalidFilter(string filter)
    {
        await SeedAsync();
        await OpenAsync();
        Assert.Equal("invalid", await _client.FailAsync("query", new { path = _path, collection = "people", filter, take = 10 }));
    }

    [Theory]
    [InlineData("""{"at": {"$gt": "2026-01-02"}}""", 2)]
    [InlineData("""{"at": {"$gte": "2026-01-02T00:00:00Z", "$lt": "2026-01-03"}}""", 1)]
    [InlineData("""{"at": "2026-01-02"}""", 1)]
    [InlineData("""{"at": {"$ne": "2026-01-02"}}""", 3)]
    [InlineData("""{"at": {"$in": ["2026-01-01", "2026-01-04"]}}""", 2)]
    [InlineData("""{"at": {"$nin": ["2026-01-01", "2026-01-04"]}}""", 2)]
    [InlineData("""{"at": {"$not": {"$gt": "2026-01-02"}}}""", 2)]
    [InlineData("""{"$or": [{"at": "2026-01-01"}, {"ref": "00000000000000000000000a"}]}""", 2)]
    [InlineData("""{"price": 1.5}""", 1)]
    [InlineData("""{"price": {"$decimal": "1.5"}}""", 1)]
    [InlineData("""{"_id": "000000000000000000000002"}""", 1)]
    [InlineData("""{"name": "2026-01-02"}""", 1)]
    [InlineData("""{"name": {"$startsWith": "2026"}, "price": {"$gt": 1}}""", 3)]
    public async Task Query_ComparesWithTheTypeOfTheField(string filter, int expected)
    {
        using (var engine = new BLiteEngine(_path))
        {
            var c = engine.GetOrCreateCollection("events");
            for (var i = 1; i <= 4; i++)
                await c.InsertAsync(c.CreateDocument(["_id", "at", "price", "name", "ref"], b => b
                    .AddId(new ObjectId(Convert.FromHexString(i.ToString("x24"))))
                    .Add("at", new DateTime(2026, 1, i, 0, 0, 0, DateTimeKind.Utc)).Add("price", i - 0.5m).Add("name", $"2026-01-0{i}")
                    .Add("ref", new ObjectId(Convert.FromHexString((i == 3 ? 10 : 11).ToString("x24"))))));
        }
        await OpenAsync();
        Assert.Equal(expected, (await QueryAsync("events", filter))["rows"]!.AsArray().Count);
    }

    [Fact]
    public async Task Cancel_StopsALongOperation()
    {
        await SeedAsync(50_000);
        await OpenAsync();

        var error = await Assert.ThrowsAsync<HostException>(() => _client.SendAsync("export",
            new { path = _path, collection = "people", file = File_("out.json"), format = "json" },
            id => _ = _client.CancelAsync(id)));

        Assert.Equal("cancelled", error.Code);
        Assert.DoesNotContain(Directory.GetFiles(_directory), f => f.Contains("out.json"));
    }

    // ── Editing ──────────────────────────────────────────────────────────────

    [Fact]
    public async Task Replace_KeepsTypesThatJsonDoesNotHave()
    {
        var binary = new byte[] { 1, 2, 3 };
        var objectId = ObjectId.NewObjectId();
        var date = new DateTime(2026, 1, 2, 3, 4, 5, 678, DateTimeKind.Utc);
        var dateOffset = new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.FromHours(2));
        using (var engine = new BLiteEngine(_path))
        {
            var c = engine.GetOrCreateCollection("types", BsonIdType.Int32);
            await c.InsertAsync(c.CreateDocument(["_id", "a", "b", "c", "d", "e", "f", "g", "h", "i", "note"], b => b
                .AddId(new BsonId(1)).Add("a", 19.90m).Add("b", 5L).Add("c", 2.0).Add("d", date)
                .Add("e", BsonValue.FromDateTimeOffset(dateOffset)).Add("f", objectId).Add("g", BsonValue.FromBinary(binary))
                .Add("h", "2026-01-02T03:04:05Z").Add("i", double.NaN).Add("note", "old")));
        }
        await OpenAsync();
        var read = await _client.SendAsync("read", new { path = _path, collection = "types", key = "int:1" });
        var json = JsonNode.Parse((string)read["json"]!)!;
        json["note"] = "new";
        json["a"] = 25; // A whole number is still a decimal here.
        json["b"] = 7;

        await _client.SendAsync("replace", new { path = _path, collection = "types", key = "int:1", json = json.ToJsonString(), version = (string)read["version"]! });

        await CloseAsync();
        using var check = new BLiteEngine(_path);
        check.ListCollections();
        var stored = (await check.GetCollection("types")!.FindByIdAsync(new BsonId(1)))!;
        Assert.Equal("new", stored.GetValue("note").AsString);
        Assert.Equal(BsonValue.FromDecimal(25m), stored.GetValue("a"));
        Assert.Equal(BsonValue.FromInt64(7), stored.GetValue("b"));
        Assert.Equal(BsonValue.FromDouble(2), stored.GetValue("c"));
        Assert.Equal(BsonValue.FromDateTime(date), stored.GetValue("d"));
        Assert.Equal(BsonValue.FromDateTimeOffset(dateOffset), stored.GetValue("e"));
        Assert.Equal(BsonValue.FromObjectId(objectId), stored.GetValue("f"));
        Assert.Equal(binary, stored.GetValue("g").AsBinary);
        Assert.Equal(BsonType.String, stored.GetValue("h").Type); // Looks like a date, but is text.
        Assert.True(double.IsNaN(stored.GetValue("i").AsDouble));
    }

    [Fact]
    public async Task Replace_LeavesATypedDocumentReadableByItsApplication()
    {
        var order = new CustomerOrder
        {
            Id = "A-1", OrderNumber = "1", PlacedAt = new DateTime(2026, 5, 6, 7, 8, 9, DateTimeKind.Utc), Total = 30.50m, Subtotal = 25m,
            Lines = [new OrderLine { Sku = "X", Quantity = 2, UnitPrice = 12.50m, Tags = ["new"] }],
            Notes = [new OrderNote { Author = "Ada", Text = "Hi", CreatedAt = new DateTime(2026, 5, 6, 0, 0, 0, DateTimeKind.Utc) }],
        };
        var temporal = new TemporalEntity
        {
            Id = ObjectId.NewObjectId(), Name = "T", UpdatedAt = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.FromHours(-5)),
            Duration = TimeSpan.FromMinutes(90), BirthDate = new DateOnly(2000, 2, 3), OpeningTime = new TimeOnly(8, 30),
        };
        string orders, temporals;
        using (var db = new TestDbContext(_path))
        {
            await db.CustomerOrders.InsertAsync(order);
            await db.TemporalEntities.InsertAsync(temporal);
            await db.SaveChangesAsync();
            orders = "customer_orders";
            temporals = "temporal_entities";
        }

        var names = (await OpenAsync())["collections"]!.AsArray().Select(c => (string)c!["name"]!).ToList();
        orders = names.Single(n => n.Replace("_", "") == orders.Replace("_", ""));

        var read = await _client.SendAsync("read", new { path = _path, collection = orders, key = "string:A-1" });
        var json = JsonNode.Parse((string)read["json"]!)!;
        json["lines"]![0]!["unitprice"] = 13;
        json["lines"]![0]!["quantity"] = 3;
        await _client.SendAsync("replace", new { path = _path, collection = orders, key = "string:A-1", json = json.ToJsonString() });
        await _client.SendAsync("setField", new { path = _path, collection = temporals, key = "oid:" + temporal.Id, field = "name", text = "42" });
        await CloseAsync();

        using var check = new TestDbContext(_path);
        var saved = (await check.CustomerOrders.FindByIdAsync("A-1"))!;
        Assert.Equal(13m, saved.Lines[0].UnitPrice);
        Assert.Equal(3, saved.Lines[0].Quantity);
        Assert.Equal(["new"], saved.Lines[0].Tags);
        Assert.Equal(order.Total, saved.Total);
        Assert.Equal(order.PlacedAt, saved.PlacedAt.ToUniversalTime());
        Assert.Equal("Ada", saved.Notes[0].Author);
        var savedTemporal = (await check.TemporalEntities.FindByIdAsync(temporal.Id))!;
        Assert.Equal("42", savedTemporal.Name);
        Assert.Equal(temporal.UpdatedAt, savedTemporal.UpdatedAt);
        Assert.Equal(temporal.UpdatedAt.Offset, savedTemporal.UpdatedAt.Offset);
        Assert.Equal(temporal.Duration, savedTemporal.Duration);
        Assert.Equal(temporal.BirthDate, savedTemporal.BirthDate);
        Assert.Equal(temporal.OpeningTime, savedTemporal.OpeningTime);
    }

    [Fact]
    public async Task Replace_RefusesToOverwriteSomeoneElsesChange()
    {
        await SeedAsync();
        await OpenAsync();
        var key = (string)(await QueryAsync())["rows"]![0]!["id"]!;
        var read = await _client.SendAsync("read", new { path = _path, collection = "people", key });
        await _client.SendAsync("setField", new { path = _path, collection = "people", key, field = "age", text = "99" });

        var version = (string)read["version"]!;
        var edit = """{"name": "Mine", "age": 1}""";
        Assert.Equal("conflict", await _client.FailAsync("replace", new { path = _path, collection = "people", key, json = edit, version }));
        Assert.Equal("conflict", await _client.FailAsync("setField", new { path = _path, collection = "people", key, field = "age", text = "1", version }));

        await _client.SendAsync("replace", new { path = _path, collection = "people", key, json = edit });
        Assert.Equal("Mine", (string)(await QueryAsync())["rows"]![0]!["cells"]!["name"]!["text"]!);
    }

    [Theory]
    [InlineData("age", "abc", "invalid")]
    [InlineData("age", "1.5", "invalid")]
    [InlineData("_id", "1", "invalid")]
    [InlineData("age", "{\"$decimal\": \"1.5\"}", "decimal")]
    [InlineData("age", "30", "int")]
    [InlineData("age", null, "null")]
    [InlineData("name", "30", "string")]
    [InlineData("added", "true", "bool")]
    [InlineData("added", "text", "string")]
    [InlineData("added", "{\"X\": [1, 2]}", "object")]
    public async Task SetField_ReadsTheTextAsTheTypeOfTheField(string field, string? text, string expected)
    {
        await SeedAsync();
        await OpenAsync();
        var key = (string)(await QueryAsync())["rows"]![0]!["id"]!;
        var parameters = new { path = _path, collection = "people", key, field, text };

        if (expected == "invalid") Assert.Equal("invalid", await _client.FailAsync("setField", parameters));
        else Assert.Equal(expected, (string)(await _client.SendAsync("setField", parameters))["cells"]![field]!["type"]!);
    }

    [Fact]
    public async Task Insert_FollowsTheTypesOfTheCollection()
    {
        using (var engine = new BLiteEngine(_path))
        {
            var c = engine.GetOrCreateCollection("items", BsonIdType.Int32);
            await c.InsertAsync(c.CreateDocument(["_id", "price"], b => b.AddId(new BsonId(1)).Add("price", 1.5m)));
        }
        await OpenAsync();

        Assert.Equal("invalid", await _client.FailAsync("insert", new { path = _path, collection = "items", json = """{"price": 2}""" }));
        Assert.Equal("invalid", await _client.FailAsync("insert", new { path = _path, collection = "items", json = """{"_id": "x"}""" }));
        await _client.SendAsync("insert", new { path = _path, collection = "items", json = """{"_id": 2, "price": 2, "Price2": "later"}""" });

        var row = (await QueryAsync("items", """{"_id": 2}"""))["rows"]![0]!;
        Assert.Equal("int:2", (string)row["id"]!);
        Assert.Equal("decimal", (string)row["cells"]!["price"]!["type"]!);
        Assert.Equal("later", (string)row["cells"]!["price2"]!["text"]!);
    }

    [Fact]
    public async Task Insert_GeneratesAnIdOfTheTypeTheCollectionUses()
    {
        using (var engine = new BLiteEngine(_path))
        {
            var c = engine.GetOrCreateCollection("items", BsonIdType.Guid);
            await c.InsertAsync(c.CreateDocument(["name"], b => b.AddString("name", "first")));
        }
        await OpenAsync();
        await _client.SendAsync("createCollection", new { path = _path, collection = "empty" });

        Assert.StartsWith("guid:", (string)(await _client.SendAsync("insert", new { path = _path, collection = "items", json = "{}" }))["id"]!);
        Assert.StartsWith("oid:", (string)(await _client.SendAsync("insert", new { path = _path, collection = "empty", json = "{}" }))["id"]!);
    }

    [Fact]
    public async Task Delete_RemovesTheGivenDocuments()
    {
        await SeedAsync();
        await OpenAsync();
        var keys = (await QueryAsync())["rows"]!.AsArray().Take(2).Select(r => (string)r!["id"]!).ToArray();

        Assert.Equal(2, (int)(await _client.SendAsync("delete", new { path = _path, collection = "people", keys }))["count"]!);

        Assert.Equal("Person 3", (string)Assert.Single((await QueryAsync())["rows"]!.AsArray())!["cells"]!["name"]!["text"]!);
    }

    // ── Structure ────────────────────────────────────────────────────────────

    [Fact]
    public async Task CollectionsAndIndexes_CanBeCreatedAndDropped()
    {
        await SeedAsync();
        await OpenAsync();
        await _client.SendAsync("createCollection", new { path = _path, collection = "logs" });
        Assert.Equal("invalid", await _client.FailAsync("createCollection", new { path = _path, collection = "Logs" }));
        await _client.SendAsync("createIndex", new { path = _path, collection = "people", field = "age", type = "BTree" });
        await _client.SendAsync("createIndex", new { path = _path, collection = "people", field = "name", type = "FullText" });

        var people = (await _client.SendAsync("info", new { path = _path }))["collections"]!.AsArray().Single(c => (string)c!["name"]! == "people")!;
        Assert.Equal(["idx_age", "idx_fts_name"], people["indexes"]!.AsArray().Select(i => (string)i!["name"]!));

        await _client.SendAsync("dropIndex", new { path = _path, collection = "people", name = "idx_age" });
        await _client.SendAsync("truncate", new { path = _path, collection = "people" });
        Assert.Empty((await QueryAsync())["rows"]!.AsArray());
        await _client.SendAsync("dropCollection", new { path = _path, collection = "people" });
        await CloseAsync();

        var info = await OpenAsync();
        Assert.Equal(["logs"], info["collections"]!.AsArray().Select(c => (string)c!["name"]!));
    }

    [Fact]
    public async Task CreateIndex_ThatFailsLeavesNothingBehind()
    {
        await SeedAsync();
        using (var engine = new BLiteEngine(_path))
        {
            engine.ListCollections();
            var people = engine.GetCollection("people")!;
            await people.InsertAsync(people.CreateDocument(["name"], b => b.AddString("name", "Person 1")));
        }
        await OpenAsync();

        await _client.FailAsync("createIndex", new { path = _path, collection = "people", field = "name", type = "BTree", unique = true });

        var info = await _client.SendAsync("info", new { path = _path });
        Assert.Empty(info["collections"]![0]!["indexes"]!.AsArray());
        Assert.Equal(4, (await QueryAsync())["rows"]!.AsArray().Count);
    }

    [Fact]
    public async Task Fields_TellHowLongVectorsAre()
    {
        await _client.SendAsync("create", new { path = _path });
        await _client.SendAsync("createCollection", new { path = _path, collection = "notes" });
        var embedding = string.Join(", ", Enumerable.Range(0, 384).Select(i => (i / 1000.0).ToString(CultureInfo.InvariantCulture)));
        await _client.SendAsync("insert", new { path = _path, collection = "notes", json = $$"""{"tags": ["a"], "embedding": [{{embedding}}]}""" });

        var fields = (await _client.SendAsync("fields", new { path = _path, collection = "notes" })).AsArray();

        Assert.Equal(384, (int)fields.Single(f => (string)f!["name"]! == "embedding")!["vectorLength"]!);
        Assert.Null(fields.Single(f => (string)f!["name"]! == "tags")!["vectorLength"]);
    }

    [Fact]
    public async Task Index_OnNestedField_IgnoresTheCaseOfThePath()
    {
        await _client.SendAsync("create", new { path = _path });
        await _client.SendAsync("createCollection", new { path = _path, collection = "notes" });
        await _client.SendAsync("insert", new { path = _path, collection = "notes", json = """{"Address": {"City": "Rome"}}""" });
        await _client.SendAsync("createIndex", new { path = _path, collection = "notes", field = "Address.City", type = "BTree", unique = true });

        await _client.FailAsync("insert", new { path = _path, collection = "notes", json = """{"Address": {"City": "Rome"}}""" });
        await _client.SendAsync("insert", new { path = _path, collection = "notes", json = """{"Address": {"City": "Milan"}}""" });
    }

    // ── Import, export, maintenance ──────────────────────────────────────────

    [Theory]
    [InlineData("json")]
    [InlineData("ndjson")]
    public async Task Export_CanBeImportedAgain(string format)
    {
        await SeedAsync(1200);
        await OpenAsync();
        var file = File_("people." + format);
        Assert.Equal(1200, (int)await _client.SendAsync("export", new { path = _path, collection = "people", file, format }));

        await _client.SendAsync("createCollection", new { path = _path, collection = "copy" });
        var imported = await _client.SendAsync("import", new { path = _path, collection = "copy", file });
        Assert.Equal(1200, (int)imported["inserted"]!);
        Assert.NotEmpty(_client.Progress);

        imported = await _client.SendAsync("import", new { path = _path, collection = "copy", file, replace = true });
        Assert.Equal(1200, (int)imported["replaced"]!);
        Assert.Equal(1200, (int)await _client.SendAsync("count", new { path = _path, collection = "copy" }));
    }

    [Fact]
    public async Task Export_Csv_HasEveryColumnAndEscapesValues()
    {
        await SeedAsync(1);
        await OpenAsync();
        await _client.SendAsync("insert", new { path = _path, collection = "people", json = """{"_id": "ffffffffffffffffffffffff", "name": "a \"b\", c", "tags": [1, 2]}""" });

        await _client.SendAsync("export", new { path = _path, collection = "people", file = File_("out.csv"), format = "csv" });

        Assert.Equal(
            ["_id,name,age,tags", "000000000000000000000001,Person 1,21,", "ffffffffffffffffffffffff,\"a \"\"b\"\", c\",,\"[1,2]\""],
            await File.ReadAllLinesAsync(File_("out.csv")));
    }

    [Fact]
    public async Task Import_ReportsWhereItStopped()
    {
        await SeedAsync(1);
        await OpenAsync();
        await File.WriteAllTextAsync(File_("bad.json"), "{\"name\": \"ok\"}\n{\"name\": ");
        var error = await Assert.ThrowsAsync<HostException>(() => _client.SendAsync("import", new { path = _path, collection = "people", file = File_("bad.json") }));
        Assert.Contains("0 documents were imported", error.Message);
        Assert.Single((await QueryAsync())["rows"]!.AsArray());
    }

    [Fact]
    public async Task VacuumAndBackup_KeepTheData()
    {
        await SeedAsync(2000);
        await OpenAsync();
        var keys = (await QueryAsync(take: 1000))["rows"]!.AsArray().Select(r => (string)r!["id"]!).ToArray();
        await _client.SendAsync("delete", new { path = _path, collection = "people", keys });
        await _client.SendAsync("vacuum", new { path = _path });
        await _client.SendAsync("backup", new { path = _path, file = File_("backup.db") });
        await CloseAsync();

        foreach (var path in new[] { _path, File_("backup.db") })
        {
            await _client.SendAsync("open", new { path });
            Assert.Equal(1000, (int)await _client.SendAsync("count", new { path, collection = "people" }));
        }
    }

    [Fact]
    public async Task KeyValueStore_CanBeBrowsed()
    {
        using (var engine = new BLiteEngine(_path))
        {
            engine.KvStore.Set("text", "héllo"u8);
            engine.KvStore.Set("binary", [0, 255]);
        }
        Assert.Equal(2, (int)(await OpenAsync())["keyCount"]!);

        Assert.Equal(["binary", "text"], (await _client.SendAsync("kvList", new { path = _path })).AsArray().Select(k => (string)k!));
        Assert.Equal("héllo", (string)(await _client.SendAsync("kvGet", new { path = _path, key = "text" }))["text"]!);
        Assert.Equal("00FF", (string)(await _client.SendAsync("kvGet", new { path = _path, key = "binary" }))["text"]!);
        await _client.SendAsync("kvDelete", new { path = _path, key = "text" });
        Assert.Equal("not_found", await _client.FailAsync("kvGet", new { path = _path, key = "text" }));
    }

    [Fact]
    public async Task KeyValueStore_ChangesAValueAndKeepsItsExpiry()
    {
        using (var engine = new BLiteEngine(_path))
        {
            engine.KvStore.Set("session", "one"u8, TimeSpan.FromHours(1));
            engine.KvStore.Set("binary", [0, 255]);
        }
        await OpenAsync();
        Task<JsonNode> Get(string key) => _client.SendAsync("kvGet", new { path = _path, key });
        var before = await Get("session");
        var expiresAt = (DateTime)before["expiresAt"]!;
        Assert.InRange(expiresAt, DateTime.UtcNow.AddMinutes(58), DateTime.UtcNow.AddHours(1));

        var after = await _client.SendAsync("kvSet", new { path = _path, key = "session", text = "two", version = (string)before["version"]! });
        Assert.Equal("two", (string)after["text"]!);
        Assert.InRange((DateTime)after["expiresAt"]! - expiresAt, TimeSpan.FromSeconds(-1), TimeSpan.FromSeconds(1));
        Assert.Equal("conflict", await _client.FailAsync("kvSet", new { path = _path, key = "session", text = "three", version = (string)before["version"]! }));
        Assert.Equal("invalid", await _client.FailAsync("kvSet", new { path = _path, key = "session", text = new string('x', 20_000) }));
        Assert.Equal("two", (string)(await Get("session"))["text"]!);
        Assert.Equal("invalid", await _client.FailAsync("kvSet", new { path = _path, key = "binary", text = "text" }));
        Assert.Equal("not_found", await _client.FailAsync("kvSet", new { path = _path, key = "missing", text = "text" }));

        var created = await _client.SendAsync("kvCreate", new { path = _path, key = "new", text = "" });
        Assert.Null(created["expiresAt"]);
        Assert.Equal("invalid", await _client.FailAsync("kvCreate", new { path = _path, key = "new", text = "again" }));
        Assert.Equal("", (string)(await Get("new"))["text"]!);

        await OpenAsync(readOnly: true);
        Assert.Equal("read_only", await _client.FailAsync("kvSet", new { path = _path, key = "new", text = "text" }));
    }

    private Task CloseAsync() => _client.SendAsync("close", new { path = _path });
}
