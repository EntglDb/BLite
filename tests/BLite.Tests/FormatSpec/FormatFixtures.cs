using System.Globalization;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using BLite.Bson;
using BLite.Core;
using BLite.Core.Encryption;
using BLite.Core.Indexing;
using BLite.Core.Storage;

namespace BLite.Tests.FormatSpec;

/// <summary>
/// Writes the sample databases of tests/format-fixtures through the engine. Every expected.json is
/// built from the values given to the engine, never from what is read back.
/// </summary>
internal static class FormatFixtures
{
    public const string Passphrase = "format fixture passphrase";
    public static readonly byte[] MasterKey = Enumerable.Range(0, 32).Select(i => (byte)i).ToArray();

    // Small growth blocks keep the committed files small; the format does not depend on them.
    private static readonly PageFileConfig Config = PageFileConfig.Small with { GrowthBlockSize = 64 * 1024 };

    public static readonly IReadOnlyDictionary<string, Func<string, Task<JsonObject>>> Cases =
        new Dictionary<string, Func<string, Task<JsonObject>>>
        {
            ["types"] = TypesAsync,
            ["typed"] = TypedAsync,
            ["overflow"] = OverflowAsync,
            ["btree"] = BTreeAsync,
            ["dictionary"] = DictionaryAsync,
            ["dynamic-indexes"] = DynamicIndexesAsync,
            ["special-indexes"] = SpecialIndexesAsync,
            ["timeseries"] = TimeSeriesAsync,
            ["keyvalue"] = KeyValueAsync,
            ["wal"] = dir => WalAsync(dir, encrypted: false),
            ["page-16k"] = Page16KAsync,
            ["encrypted"] = EncryptedAsync,
            ["encrypted-wal"] = dir => WalAsync(dir, encrypted: true),
            ["multifile"] = MultiFileAsync,
            ["multifile-encrypted"] = MultiFileEncryptedAsync,
        };

    /// <summary>Writes one case, database and expected.json, into an existing empty directory.</summary>
    public static async Task WriteAsync(string name, string dir)
    {
        var expected = await Cases[name](dir);
        foreach (var shm in Directory.GetFiles(dir, "*.wal-shm", SearchOption.AllDirectories)) File.Delete(shm);
        await File.WriteAllTextAsync(Path.Combine(dir, "expected.json"), Format(expected));
    }

    // ── Cases ────────────────────────────────────────────────────────────────

    private static async Task<JsonObject> TypesAsync(string dir)
    {
        JsonObject[] docs =
        [
            new() { ["_id"] = SpecValue.Int32(1), ["int32"] = SpecValue.Int32(-7), ["int64"] = SpecValue.Int64(9007199254740993),
                    ["double"] = SpecValue.Double(0.1), ["decimal"] = SpecValue.Decimal(-12.340m), ["bool"] = SpecValue.Bool(true),
                    ["string"] = SpecValue.String("perché 漢字 🚀"), ["empty"] = SpecValue.String(""), ["nothing"] = null },
            new() { ["_id"] = SpecValue.Int32(2), ["double"] = SpecValue.Double(double.NaN), ["double2"] = SpecValue.Double(double.NegativeInfinity),
                    ["double3"] = SpecValue.Double(-0.0), ["decimal"] = SpecValue.Decimal(decimal.MaxValue), ["int64"] = SpecValue.Int64(long.MinValue) },
            new() { ["_id"] = SpecValue.Int32(-3), ["datetime"] = SpecValue.DateTime(1767225600123), ["before1970"] = SpecValue.DateTime(-1),
                    ["datetimeoffset"] = SpecValue.DateTimeOffset(1767225600123, -330),
                    ["objectid"] = SpecValue.ObjectId([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]),
                    ["binary"] = SpecValue.Binary([0, 1, 2, 0xFF]) },
            new() { ["_id"] = SpecValue.Int32(4),
                    ["array"] = SpecValue.Array(SpecValue.Int32(1), SpecValue.String("two"), null, SpecValue.Array(SpecValue.Bool(false))),
                    ["none"] = SpecValue.Array(),
                    ["nested"] = SpecValue.Document(new() { ["a"] = SpecValue.Int32(1), ["inner"] = SpecValue.Document(new() { ["b"] = SpecValue.String("x") }) }) },
        ];
        using (var engine = new BLiteEngine(Main(dir), Config))
        {
            await InsertAsync(engine, "types", docs, BsonIdType.Int32);
            await InsertAsync(engine, "string_ids", [new() { ["_id"] = SpecValue.String("b") }, new() { ["_id"] = SpecValue.String("a") }], BsonIdType.String);
            await InsertAsync(engine, "int64_ids", [new() { ["_id"] = SpecValue.Int64(-5) }, new() { ["_id"] = SpecValue.Int64(1L << 40) }], BsonIdType.Int64);
            await InsertAsync(engine, "objectid_ids", [new() { ["_id"] = SpecValue.ObjectId([9, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]) }], BsonIdType.ObjectId);
        }
        return Expected("Every C-BSON value type in schema-less documents, and the primary key types.",
            Collection("types", docs),
            Collection("string_ids", [new() { ["_id"] = SpecValue.String("a") }, new() { ["_id"] = SpecValue.String("b") }]),
            Collection("int64_ids", [new() { ["_id"] = SpecValue.Int64(-5) }, new() { ["_id"] = SpecValue.Int64(1L << 40) }]),
            Collection("objectid_ids", [new() { ["_id"] = SpecValue.ObjectId([9, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]) }]));
    }

    private static async Task<JsonObject> TypedAsync(string dir)
    {
        FormatSample Sample(int id, string name, string? nick, long big, double ratio, decimal price, FormatKind kind, int? maybe) => new()
        {
            Id = id, Name = name, Nick = nick, Big = big, Ratio = ratio, Price = price, Flag = id % 2 == 0,
            CreatedAt = DateTime.UnixEpoch.AddDays(id * 1000), SeenAt = new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.FromMinutes(90)),
            Token = new Guid($"00112233-4455-6677-8899-aabbccddee{id + 10:x2}"),
            Owner = new ObjectId(new byte[] { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, (byte)(100 - id) }),
            Kind = kind, MaybeCount = maybe, Span = TimeSpan.FromSeconds(-90), Day = new DateOnly(2026, 2, 28), Time = new TimeOnly(23, 59, 1),
            Tags = ["x", $"tag{id}"], Address = new FormatAddress { Street = "Via Roma", Number = id },
        };
        FormatSample[] samples =
        [
            Sample(1, "delta", null, 1L << 60, -1.5, 10.50m, FormatKind.Archived, null),
            Sample(2, "alpha", "z", -1, 0.0, -0.1m, FormatKind.Draft, 3),
            Sample(3, "Charlie", "a", 0, double.PositiveInfinity, 10.5m, FormatKind.Published, -3),
            Sample(4, "école", null, long.MinValue, double.NaN, 0m, FormatKind.Published, null),
        ];
        using (var db = new FormatFixtureDbContext(Main(dir), Config))
        {
            foreach (var s in samples) await db.Samples.InsertAsync(s);
            await db.SaveChangesAsync();
            await db.CheckpointAsync();
        }

        var docs = samples.Select(s => new JsonObject
        {
            ["_id"] = SpecValue.Int32(s.Id), ["name"] = SpecValue.String(s.Name), ["nick"] = s.Nick is null ? null : SpecValue.String(s.Nick),
            ["big"] = SpecValue.Int64(s.Big), ["ratio"] = SpecValue.Double(s.Ratio), ["price"] = SpecValue.Decimal(s.Price), ["flag"] = SpecValue.Bool(s.Flag),
            ["createdat"] = SpecValue.DateTime(UnixMs(s.CreatedAt)), ["seenat"] = SpecValue.DateTimeOffset(s.SeenAt.ToUnixTimeMilliseconds(), 90),
            ["token"] = SpecValue.String(s.Token.ToString()), ["owner"] = SpecValue.ObjectId(s.Owner.ToByteArray()), ["kind"] = SpecValue.Int32((int)s.Kind),
            ["maybecount"] = s.MaybeCount is { } m ? SpecValue.Int32(m) : null,
            ["span"] = SpecValue.Int64(s.Span.Ticks), ["day"] = SpecValue.Int32(s.Day.DayNumber), ["time"] = SpecValue.Int64(s.Time.Ticks),
            ["tags"] = SpecValue.Array(s.Tags.Select(t => (JsonNode?)SpecValue.String(t)).ToArray()),
            ["address"] = SpecValue.Document(new() { ["street"] = SpecValue.String(s.Address.Street), ["number"] = SpecValue.Int32(s.Address.Number) }),
            ["_v"] = SpecValue.Int32(1),
        }).ToArray();
        var byId = samples.ToDictionary(s => s.Id);
        JsonObject Typed(string name, Func<FormatSample, JsonNode?> value, bool unique, params int[] order) =>
            BTree(name, TypedKeyFormat(value(byId[order[0]])!), unique, order.Select(id => (value(byId[id]), (JsonNode?)SpecValue.Int32(id))));
        return Expected(
            "A typed collection: C-BSON v2 offset tables, schema pages, and secondary indexes whose keys end with the document id (null values are not indexed).",
            Collection("samples", docs,
                Typed("by_name", s => SpecValue.String(s.Name), true, 3, 2, 1, 4),
                Typed("by_nick", s => s.Nick is null ? null : SpecValue.String(s.Nick), false, 3, 2),
                Typed("by_big", s => SpecValue.Int64(s.Big), false, 4, 2, 3, 1),
                Typed("by_ratio", s => SpecValue.Double(s.Ratio), false, 4, 1, 2, 3),
                Typed("by_price", s => SpecValue.Decimal(s.Price), false, 2, 4, 1, 3),
                Typed("by_created", s => SpecValue.DateTime(UnixMs(s.CreatedAt)), false, 1, 2, 3, 4),
                Typed("by_token", s => SpecValue.Guid(s.Token.ToString()), false, 1, 2, 3, 4),
                Typed("by_owner", s => SpecValue.ObjectId(s.Owner.ToByteArray()), false, 4, 3, 2, 1),
                Typed("by_kind", s => SpecValue.Int64((long)s.Kind), false, 2, 3, 4, 1),
                Typed("by_maybe", s => s.MaybeCount is { } m ? SpecValue.Int32(m) : null, false, 3, 2)),
            Collection("texts", []));
    }

    private static async Task<JsonObject> OverflowAsync(string dir)
    {
        string Text(int length) => string.Concat(Enumerable.Range(0, length / 6 + 1).Select(i => i.ToString("D5", CultureInfo.InvariantCulture) + " "))[..length];
        var texts = new[] { ("a", Text(100)), ("b", Text(9000)), ("c", Text(30000)) };
        using (var db = new FormatFixtureDbContext(Main(dir), Config))
        {
            foreach (var (id, text) in texts) await db.Texts.InsertAsync(new FormatText { Id = id, Text = text });
            await db.SaveChangesAsync();
            await db.CheckpointAsync();
        }
        return Expected("Documents longer than a page, continued in overflow pages: one of them on several.",
            Collection("texts", texts.Select(t => new JsonObject { ["_id"] = SpecValue.String(t.Item1), ["text"] = SpecValue.String(t.Item2), ["_v"] = SpecValue.Int32(1) }).ToArray()),
            Collection("samples", []));
    }

    private static async Task<JsonObject> BTreeAsync(string dir)
    {
        const int count = 4000;
        JsonObject Doc(int i) => new() { ["_id"] = SpecValue.Int32(i), ["n"] = SpecValue.Int32(i % 7) };
        bool Kept(int i) => i is < 200 or >= 400 && i % 10 != 3;
        using (var engine = new BLiteEngine(Main(dir), Config))
        {
            var collection = engine.GetOrCreateCollection("numbers", BsonIdType.Int32);
            await collection.CreateIndexAsync("n", "by_n");
            // 1021 is coprime with 4000: a fixed, shuffled insertion order.
            await InsertAsync(engine, "numbers", Enumerable.Range(0, count).Select(i => Doc(i * 1021 % count)), BsonIdType.Int32);
            await collection.DeleteBulkAsync(Enumerable.Range(0, count).Where(i => !Kept(i)).Select(i => new BsonId(i)));
            await engine.CommitAsync();
            await engine.CheckpointAsync();
        }
        var kept = Enumerable.Range(0, count).Where(Kept).ToArray();
        var index = BTree("by_n", 2, false, kept.OrderBy(i => i % 7).ThenBy(i => i).Select(i => ((JsonNode?)SpecValue.Int32(i % 7), (JsonNode?)SpecValue.Int32(i))));
        index["duplicateKeyOrder"] = "unspecified";
        return Expected("B+trees with several levels, many equal keys, and deletions that merged nodes and left deleted slots.",
            Collection("numbers", kept.Select(Doc).ToArray(), index));
    }

    private static async Task<JsonObject> DictionaryAsync(string dir)
    {
        var docs = Enumerable.Range(0, 12).Select(d =>
        {
            var doc = new JsonObject { ["_id"] = SpecValue.Int32(d) };
            for (int f = 0; f < 100; f++) doc[$"field_{d:D2}_{f:D2}_è"] = SpecValue.Int32(d * 100 + f);
            return doc;
        }).ToArray();
        using (var engine = new BLiteEngine(Main(dir), Config))
            await InsertAsync(engine, "wide", docs, BsonIdType.Int32);
        return Expected("1200 field names, more than one dictionary page holds.", Collection("wide", docs));
    }

    private static async Task<JsonObject> DynamicIndexesAsync(string dir)
    {
        JsonNode?[] values =
        [
            null, SpecValue.Bool(false), SpecValue.Bool(true), SpecValue.Int32(5), SpecValue.Int64(5), SpecValue.Double(5.5), SpecValue.Decimal(5.25m),
            SpecValue.Decimal(0.1m), SpecValue.Double(0.1), SpecValue.Int64((1L << 53) + 1), SpecValue.Int64(1L << 53), SpecValue.Double(double.NaN),
            SpecValue.Int64(long.MaxValue), SpecValue.String("text"), SpecValue.String(""), SpecValue.DateTime(1767225600000),
            SpecValue.DateTimeOffset(1767225600001, 60), SpecValue.ObjectId([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]), SpecValue.Array(SpecValue.Int32(1)),
        ];
        var docs = values.Select((v, i) => new JsonObject { ["_id"] = SpecValue.Int32(i), ["v"] = v?.DeepClone() }).ToArray();
        using (var engine = new BLiteEngine(Main(dir), Config))
        {
            await engine.GetOrCreateCollection("mixed", BsonIdType.Int32).CreateIndexAsync("v", "by_v");
            await InsertAsync(engine, "mixed", docs, BsonIdType.Int32);
        }
        // Numeric, date, and byte-ordered keys share one key space: this is their byte order.
        // The array (18) is not indexed.
        int[] order = [0, 14, 1, 13, 2, 17, 11, 15, 16, 8, 7, 3, 4, 6, 5, 10, 9, 12];
        order = order.OrderBy(i => SpecValue.IndexKey(values[i], dynamicFormat: true), Comparer<byte[]>.Create((a, b) => a.AsSpan().SequenceCompareTo(b))).ToArray();
        var index = BTree("by_v", 2, false, order.Select(i => (values[i], (JsonNode?)SpecValue.Int32(i))));
        index["duplicateKeyOrder"] = "unspecified";
        return Expected("A schema-less index over values of every indexable type (KeyFormat 2).", Collection("mixed", docs, index));
    }

    private static async Task<JsonObject> SpecialIndexesAsync(string dir)
    {
        var places = Enumerable.Range(0, 400).Select(i => (Id: i, Lat: i % 20 * 4.5 - 45, Lon: i / 20 * 9.0 - 90)).ToArray();
        var vectors = Enumerable.Range(0, 40).Select(i => (Id: i, V: new float[] { i, i % 5, 0.5f })).ToArray();
        var texts = new[] { "Il perché della città", "La citta e la CITTÀ, 3 volte: città!", "niente" };
        JsonObject[] placeDocs = places.Select(p => new JsonObject { ["_id"] = SpecValue.Int32(p.Id), ["pos"] = SpecValue.Array(SpecValue.Double(p.Lat), SpecValue.Double(p.Lon)) }).ToArray();
        JsonObject[] vectorDocs = vectors.Select(v => new JsonObject { ["_id"] = SpecValue.Int32(v.Id), ["v"] = SpecValue.Array(v.V.Select(f => (JsonNode?)SpecValue.Double(f)).ToArray()) }).ToArray();
        JsonObject[] textDocs = texts.Select((t, i) => new JsonObject { ["_id"] = SpecValue.Int32(i), ["body"] = SpecValue.String(t) }).ToArray();
        using (var engine = new BLiteEngine(Main(dir), Config))
        {
            await engine.GetOrCreateCollection("places", BsonIdType.Int32).CreateSpatialIndexAsync("pos", "by_pos");
            await engine.GetOrCreateCollection("vectors", BsonIdType.Int32).CreateVectorIndexAsync("v", 3, VectorMetric.L2, "by_v");
            await engine.GetOrCreateCollection("texts", BsonIdType.Int32).CreateFullTextIndexAsync("body", "by_body");
            await InsertAsync(engine, "places", placeDocs, BsonIdType.Int32);
            await InsertAsync(engine, "vectors", vectorDocs, BsonIdType.Int32);
            await InsertAsync(engine, "texts", textDocs, BsonIdType.Int32);
        }
        JsonNode Posting(string term, int id, int count, int length) => new JsonObject { ["term"] = term, ["id"] = SpecValue.Int32(id), ["count"] = count, ["length"] = length };
        return Expected("An R-tree, a vector index and a full-text index.",
            Collection("places", placeDocs, new JsonObject
            {
                ["name"] = "by_pos", ["type"] = 5,
                ["entries"] = new JsonArray(places.Select(p => (JsonNode?)new JsonObject { ["box"] = new JsonArray(p.Lat, p.Lon, p.Lat, p.Lon), ["id"] = SpecValue.Int32(p.Id) }).ToArray()),
            }),
            Collection("vectors", vectorDocs, new JsonObject
            {
                ["name"] = "by_v", ["type"] = 4, ["dimensions"] = 3, ["metric"] = 2,
                ["entries"] = new JsonArray(vectors.Select(v => (JsonNode?)new JsonObject { ["vector"] = new JsonArray(v.V.Select(f => (JsonNode?)(double)f).ToArray()), ["id"] = SpecValue.Int32(v.Id) }).ToArray()),
            }),
            Collection("texts", textDocs, new JsonObject
            {
                ["name"] = "by_body", ["type"] = 6, ["documents"] = 3, ["terms"] = 13,
                ["entries"] = new JsonArray(
                    Posting("3", 1, 1, 8), Posting("citta", 0, 1, 4), Posting("citta", 1, 3, 8), Posting("della", 0, 1, 4), Posting("e", 1, 1, 8),
                    Posting("il", 0, 1, 4), Posting("la", 1, 2, 8), Posting("niente", 2, 1, 1), Posting("perche", 0, 1, 4), Posting("volte", 1, 1, 8)),
            }));
    }

    private static async Task<JsonObject> TimeSeriesAsync(string dir)
    {
        var docs = Enumerable.Range(0, 300).Select(i => new JsonObject
        {
            ["_id"] = SpecValue.Int32(i), ["ts"] = SpecValue.DateTime(1767225600000 + i * 60000L), ["value"] = SpecValue.Double(i / 4.0),
        }).ToArray();
        using (var engine = new BLiteEngine(Main(dir), Config))
        {
            engine.GetOrCreateCollection("metrics", BsonIdType.Int32).SetTimeSeries("ts", TimeSpan.FromDays(365 * 500));
            await InsertAsync(engine, "metrics", docs, BsonIdType.Int32);
        }
        var collection = Collection("metrics", docs);
        collection["timeSeriesField"] = "ts";
        return Expected("A time series collection: documents packed in time-series pages.", collection);
    }

    private static Task<JsonObject> KeyValueAsync(string dir)
    {
        var expires = new DateTime(2999, 1, 1, 0, 0, 0, DateTimeKind.Utc);
        var pairs = Enumerable.Range(0, 60).Select(i => (Key: $"key{i:D2}", Value: Enumerable.Repeat((byte)i, 300).ToArray())).ToArray();
        using (var engine = new BLiteEngine(Main(dir), Config))
        {
            foreach (var (key, value) in pairs) engine.KvStore.Set(key, value);
            engine.KvStore.Set("è", [1, 2, 3]);
            engine.KvStore.Set("empty", []);
            engine.KvStore.Set("ttl", [9], expires - DateTime.UtcNow);
            engine.KvStore.Set("replaced", [1]);
            engine.KvStore.Set("replaced", [2, 2]);
            engine.KvStore.Set("deleted", [1]);
            engine.KvStore.Delete("deleted");
        }
        JsonNode Pair(string key, byte[] value, bool ttl = false) => new JsonObject { ["key"] = key, ["value"] = Convert.ToHexString(value), ["hasExpiry"] = ttl };
        var expected = Expected("The key-value store: two data pages or more, a deleted key, a replaced one, and one that expires in 2999.");
        expected["keyValues"] = new JsonArray([.. pairs.Select(p => Pair(p.Key, p.Value)),
            Pair("è", [1, 2, 3]), Pair("empty", []), Pair("ttl", [9], ttl: true), Pair("replaced", [2, 2])]);
        return Task.FromResult(expected);
    }

    private static async Task<JsonObject> WalAsync(string dir, bool encrypted)
    {
        var live = Directory.CreateDirectory(Path.Combine(dir, "live")).FullName;
        JsonObject Doc(int i, string s) => new() { ["_id"] = SpecValue.Int32(i), ["s"] = SpecValue.String(s) };
        // Multi-process access opens the files shared, so they can be copied while in use:
        // the copy is what a crash at this moment leaves.
        var config = Config with { AllowMultiProcessAccess = true, CryptoProvider = encrypted ? Pbkdf2() : null };
        using (var engine = new BLiteEngine(Main(live), config))
        {
            await InsertAsync(engine, "docs", [Doc(1, "checkpointed"), Doc(2, "to be replaced"), Doc(3, "to be deleted")], BsonIdType.Int32);
            var docs = engine.GetOrCreateCollection("docs", BsonIdType.Int32);
            await docs.UpdateAsync(new BsonId(2), ToDocument(engine, Doc(2, "replaced in the log")));
            await docs.DeleteAsync(new BsonId(3));
            await docs.InsertAsync(ToDocument(engine, Doc(4, "only in the log")));
            await engine.CommitAsync();
            CopyShared(Main(live), Main(dir));
            CopyShared(Path.ChangeExtension(Main(live), ".wal"), Path.ChangeExtension(Main(dir), ".wal"));
        }
        Directory.Delete(live, recursive: true);

        using (var wal = new FileStream(Path.ChangeExtension(Main(dir), ".wal"), FileMode.Append))
        {
            if (!encrypted)
            {
                // What a crash in the middle of a commit adds: a transaction without its Commit
                // record, which would blank page 1, then a record cut short.
                var uncommitted = new byte[17 + 17 + Config.PageSize];
                uncommitted[0] = 1;
                BitConverter.TryWriteBytes(uncommitted.AsSpan(1), 999_999UL);
                uncommitted[17] = 2;
                BitConverter.TryWriteBytes(uncommitted.AsSpan(18), 999_999UL);
                BitConverter.TryWriteBytes(uncommitted.AsSpan(26), 1u);
                BitConverter.TryWriteBytes(uncommitted.AsSpan(30), Config.PageSize);
                wal.Write(uncommitted);
                wal.Write([2, 1, 2, 3]);
            }
            else wal.Write([0x31, 0x20, 0, 0, 1, 2, 3]); // an envelope cut short
        }

        var expected = Expected(
            (encrypted ? "The wal case with encryption: the log has its own salt and key. " : "") +
            "Committed changes that are only in the write-ahead log, followed by " +
            (encrypted ? "a torn record." : "an uncommitted transaction and a torn record.") +
            " Reading the main file alone gives other documents.",
            Collection("docs", [Doc(1, "checkpointed"), Doc(2, "replaced in the log"), Doc(4, "only in the log")]));
        if (encrypted) expected["passphrase"] = Passphrase;
        return expected;
    }

    private static async Task<JsonObject> Page16KAsync(string dir)
    {
        var docs = Enumerable.Range(1, 200).Select(i => new JsonObject { ["_id"] = SpecValue.Int32(i), ["name"] = SpecValue.String($"name {i:D3}") }).ToArray();
        using (var engine = new BLiteEngine(Main(dir), PageFileConfig.Default with { GrowthBlockSize = Config.GrowthBlockSize }))
        {
            await engine.GetOrCreateCollection("docs", BsonIdType.Int32).CreateIndexAsync("name", "by_name");
            await InsertAsync(engine, "docs", docs, BsonIdType.Int32);
        }
        var expected = Expected("Pages of 16 KB, the default size.", Collection("docs", docs,
            BTree("by_name", 2, false, docs.Select(d => (d["name"], (JsonNode?)d["_id"]!.DeepClone())))));
        expected["pageSize"] = PageFileConfig.Default.PageSize;
        return expected;
    }

    private static async Task<JsonObject> EncryptedAsync(string dir)
    {
        JsonObject[] docs = [new() { ["_id"] = SpecValue.Int32(1), ["secret"] = SpecValue.String("in clear nowhere") }];
        using (var engine = new BLiteEngine(Main(dir), Config with { CryptoProvider = Pbkdf2() }))
            await InsertAsync(engine, "docs", docs, BsonIdType.Int32);
        var expected = Expected("One file encrypted with a passphrase (PBKDF2, 1000 iterations to keep tests fast).", Collection("docs", docs));
        expected["passphrase"] = Passphrase;
        return expected;
    }

    private static async Task<JsonObject> MultiFileAsync(string dir)
    {
        using (var engine = new BLiteEngine(Main(dir), PageFileConfig.Server(Main(dir), Config)))
            await WriteMultiFileAsync(engine);
        return MultiFileExpected("The server layout: main file, index file and one file per collection.");
    }

    private static async Task<JsonObject> MultiFileEncryptedAsync(string dir)
    {
        using (var engine = new BLiteEngine(Main(dir), CryptoOptions.FromMasterKey(MasterKey), baseConfig: Config))
            await WriteMultiFileAsync(engine);
        var expected = MultiFileExpected("The server layout encrypted with a master key: one HKDF key per file.");
        expected["masterKey"] = Convert.ToHexString(MasterKey);
        return expected;
    }

    private static JsonObject MultiFileDoc(string collection, int i) => new() { ["_id"] = SpecValue.Int32(i), ["name"] = SpecValue.String($"{collection} {i}") };

    private static async Task WriteMultiFileAsync(BLiteEngine engine)
    {
        foreach (var name in new[] { "First", "second" })
        {
            await engine.GetOrCreateCollection(name, BsonIdType.Int32).CreateIndexAsync("name", "by_name");
            await InsertAsync(engine, name, Enumerable.Range(1, 3).Select(i => MultiFileDoc(name, i)), BsonIdType.Int32);
        }
    }

    private static JsonObject MultiFileExpected(string description) => Expected(description,
        new[] { "First", "second" }.Select(name => Collection(name, Enumerable.Range(1, 3).Select(i => MultiFileDoc(name, i)).ToArray(),
            BTree("by_name", 2, false, Enumerable.Range(1, 3).Select(i => ((JsonNode?)SpecValue.String($"{name} {i}"), (JsonNode?)SpecValue.Int32(i)))))).ToArray());

    // ── expected.json ────────────────────────────────────────────────────────

    private static JsonObject Expected(string description, params JsonObject[] collections) => new()
    {
        ["description"] = description,
        ["pageSize"] = Config.PageSize,
        ["collections"] = new JsonArray(collections),
    };

    private static JsonObject Collection(string name, JsonObject[] documents, params JsonObject[] indexes) => new()
    {
        ["name"] = name,
        ["documents"] = new JsonArray(documents.Select(d => (JsonNode?)d.DeepClone()).ToArray()),
        ["indexes"] = new JsonArray(indexes),
    };

    /// <summary>The format 5.5 records for a typed index. The committed files are older and have 1.</summary>
    private static int TypedKeyFormat(JsonNode value) => value.AsObject().Single().Key switch
    {
        "string" => 17, "int32" => 18, "int64" => 19, "double" => 20, "decimal" => 21, "dateTime" => 22, "objectId" => 23, "guid" => 24,
        var type => throw new NotSupportedException(type),
    };

    private static JsonObject BTree(string name, int keyFormat, bool unique, IEnumerable<(JsonNode? Value, JsonNode? Id)> entries) => new()
    {
        ["name"] = name, ["type"] = 1, ["unique"] = unique, ["keyFormat"] = keyFormat,
        ["entries"] = new JsonArray(entries.Select(e => (JsonNode?)new JsonObject { ["value"] = e.Value?.DeepClone(), ["id"] = e.Id }).ToArray()),
    };

    /// <summary>Indented down to the documents and entries, which take one line each.</summary>
    private static string Format(JsonObject expected)
    {
        var options = new JsonSerializerOptions { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };
        var text = new System.Text.StringBuilder();
        void Write(JsonNode? node, int depth, string? key)
        {
            var pad = new string(' ', 2 * depth);
            text.Append(pad);
            if (key != null) text.Append(JsonSerializer.Serialize(key, options)).Append(": ");
            bool expand = node is JsonArray { Count: > 0 } && key is "collections" or "documents" or "indexes" or "entries" or "keyValues"
                || node is JsonObject o && (depth == 0 || o.ContainsKey("name") && (o.ContainsKey("documents") || o.ContainsKey("entries")));
            if (!expand || node is JsonArray { Count: 0 }) { text.Append(node is null ? "null" : node.ToJsonString(options)); return; }
            text.Append(node is JsonArray ? "[\n" : "{\n");
            var children = node is JsonArray array ? array.Select(n => ((string?)null, n)) : node!.AsObject().Select(p => ((string?)p.Key, p.Value));
            bool first = true;
            foreach (var (name, child) in children)
            {
                if (!first) text.Append(",\n");
                first = false;
                Write(child, depth + 1, name);
            }
            text.Append('\n').Append(pad).Append(node is JsonArray ? ']' : '}');
        }
        Write(expected, 0, null);
        return text.Append('\n').ToString();
    }

    // ── Engine helpers ───────────────────────────────────────────────────────

    private static string Main(string dir) => Path.Combine(dir, "data.db");

    private static ICryptoProvider Pbkdf2() => new AesGcmCryptoProvider(new CryptoOptions(Passphrase, iterations: 1000));

    private static long UnixMs(DateTime utc) => new DateTimeOffset(utc).ToUnixTimeMilliseconds();

    private static async Task InsertAsync(BLiteEngine engine, string collection, IEnumerable<JsonObject> docs, BsonIdType idType)
    {
        await engine.GetOrCreateCollection(collection, idType).InsertBulkAsync(docs.Select(d => ToDocument(engine, d)).ToList());
        await engine.CommitAsync();
        // Closing does not empty the log: this does, so that only the wal cases need it read.
        await engine.CheckpointAsync();
    }

    private static BsonDocument ToDocument(BLiteEngine engine, JsonObject fields)
    {
        void Register(JsonObject o)
        {
            engine.RegisterKeys(o.Select(p => p.Key));
            foreach (var (_, value) in o) RegisterValue(value);
        }
        void RegisterValue(JsonNode? value)
        {
            if (value is null) return;
            var (type, v) = value.AsObject().First();
            if (type == "document") Register(v!.AsObject());
            if (type == "array") foreach (var item in v!.AsArray()) RegisterValue(item);
        }
        Register(fields);
        return Build(engine, fields);
    }

    private static BsonDocument Build(BLiteEngine engine, JsonObject fields) =>
        engine.CreateDocument(fields.Select(p => p.Key).ToArray(), b =>
        {
            foreach (var (name, value) in fields) b.Add(name, ToBson(engine, value));
        });

    private static BsonValue ToBson(BLiteEngine engine, JsonNode? value)
    {
        if (value is null) return BsonValue.Null;
        var (type, v) = value.AsObject().First();
        string Text() => v!.GetValue<string>();
        return type switch
        {
            "int32" => BsonValue.FromInt32(v!.GetValue<int>()),
            "int64" => BsonValue.FromInt64(long.Parse(Text(), CultureInfo.InvariantCulture)),
            "double" => BsonValue.FromDouble(SpecValue.ParseDouble(Text())),
            "decimal" => BsonValue.FromDecimal(decimal.Parse(Text(), CultureInfo.InvariantCulture)),
            "bool" => BsonValue.FromBoolean(v!.GetValue<bool>()),
            "string" => BsonValue.FromString(Text()),
            "objectId" => BsonValue.FromObjectId(new ObjectId(Convert.FromHexString(Text()))),
            "binary" => BsonValue.FromBinary(Convert.FromHexString(v!["hex"]!.GetValue<string>())),
            "dateTime" => BsonValue.FromDateTime(DateTimeOffset.FromUnixTimeMilliseconds(long.Parse(Text(), CultureInfo.InvariantCulture)).UtcDateTime),
            "dateTimeOffset" => BsonValue.FromDateTimeOffset(DateTimeOffset
                .FromUnixTimeMilliseconds(long.Parse(v!["utc"]!.GetValue<string>(), CultureInfo.InvariantCulture))
                .ToOffset(TimeSpan.FromMinutes(v["offsetMinutes"]!.GetValue<int>()))),
            "array" => BsonValue.FromArray(v!.AsArray().Select(i => ToBson(engine, i)).ToList()),
            "document" => BsonValue.FromDocument(Build(engine, v!.AsObject())),
            _ => throw new NotSupportedException(type),
        };
    }

    private static void CopyShared(string from, string to)
    {
        using var source = new FileStream(from, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
        using var target = File.Create(to);
        source.CopyTo(target);
    }
}
