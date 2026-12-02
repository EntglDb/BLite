using System.IO.MemoryMappedFiles;
using System.Reflection;
using BLite.Bson;
using BLite.Core;
using BLite.Core.Indexing;
using BLite.Core.Query;
using BLite.Core.Query.Blql;
using BLite.Core.Storage;

namespace BLite.Tests;

/// <summary>
/// Keys of a <see cref="DynamicCollection"/> B-tree index (#254, #269). Every query runs on a
/// collection without the index and on one with it, holding the same documents: an index must
/// never change the answer.
/// <list type="bullet">
/// <item>#254: doubles were keyed by their little-endian bytes, so ranges and sorts on an indexed
/// double field followed byte order, and -0.0 and +0.0 had different keys.</item>
/// <item>#269: every numeric BSON type was keyed in its own encoding, so a bound of another numeric
/// type missed keys, and Decimal128 and Boolean values were not keyed at all.</item>
/// </list>
/// Indexes written in the old format are rebuilt the first time the collection is opened.
/// </summary>
public sealed class DynamicIndexNumericKeyTests : IDisposable
{
    private readonly string _dir;

    public DynamicIndexNumericKeyTests()
    {
        _dir = Path.Combine(Path.GetTempPath(), $"blite_dyn_numkey_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_dir);
    }

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { }
    }

    private string DbPath => Path.Combine(_dir, "db.blite");

    private static string Name(BsonDocument d) => d.TryGetString("name", out var n) ? n : "?";

    private static string[] Names(IEnumerable<BsonDocument> docs) => docs.Select(Name).ToArray();

    private static string[] Sorted(IEnumerable<BsonDocument> docs) => docs.Select(Name).OrderBy(n => n, StringComparer.Ordinal).ToArray();

    /// <summary>Inserts the same documents into "plain" (no index) and "indexed" (index on <paramref name="field"/>).</summary>
    private static async Task<(DynamicCollection Plain, DynamicCollection Indexed)> SeedAsync(
        BLiteEngine engine, string field, params (string Name, BsonValue Value)[] rows)
    {
        var plain = engine.GetOrCreateCollection("plain");
        var indexed = engine.GetOrCreateCollection("indexed");
        await indexed.CreateIndexAsync(field);
        foreach (var col in new[] { plain, indexed })
            foreach (var (name, value) in rows)
                await col.InsertAsync(col.CreateDocument(["name", field], b => b.AddString("name", name).Add(field, value)));
        return (plain, indexed);
    }

    /// <summary>The filter's result as a set, the same with and without the index.</summary>
    private static string[] Both(DynamicCollection plain, DynamicCollection indexed, BlqlFilter filter)
    {
        var expected = Sorted(plain.Query(filter).ToList());
        Assert.Equal(expected, Sorted(indexed.Query(filter).ToList()));
        return expected;
    }

    // ── #254: doubles ────────────────────────────────────────────────────────

    private static readonly (string, BsonValue)[] Ratios =
    [
        ("a", 0.1), ("b", 2.2), ("c", 1.3), ("d", 5.7), ("e", -3.3), ("f", 1.0000001),
        ("nz", -0.0), ("pz", 0.0), ("pinf", double.PositiveInfinity), ("ninf", double.NegativeInfinity),
        ("nan", double.NaN),
    ];

    [Fact]
    public async Task IndexedDouble_RangeFilters_MatchTheUnindexedCollection()
    {
        using var engine = new BLiteEngine(DbPath);
        var (plain, indexed) = await SeedAsync(engine, "ratio", Ratios);

        // NaN orders below every number (double.CompareTo), so it is under every upper bound.
        Assert.Equal(["a", "c", "e", "f", "nan", "ninf", "nz", "pz"], Both(plain, indexed, BlqlFilter.Lt("ratio", 2.0)));
        Assert.Equal(["b", "c", "f"], Both(plain, indexed, BlqlFilter.And(BlqlFilter.Gte("ratio", 1.0), BlqlFilter.Lt("ratio", 3.0))));
        Assert.Equal(["b", "c", "f"], Both(plain, indexed, BlqlFilterParser.Parse("{\"ratio\": {\"$gte\": 1.0, \"$lt\": 3.0}}")));
        Assert.Equal(["e", "nan", "ninf"], Both(plain, indexed, BlqlFilter.Lt("ratio", -1.5)));
        Assert.Equal(["d", "pinf"], Both(plain, indexed, BlqlFilter.Gt("ratio", 5.0)));
        Assert.Equal(["a", "b", "c", "d", "f", "nz", "pinf", "pz"], Both(plain, indexed, BlqlFilter.Gte("ratio", -0.0)));

        // -0.0 and +0.0 are one value.
        Assert.Equal(["nz", "pz"], Both(plain, indexed, BlqlFilter.Eq("ratio", 0.0)));
        Assert.Equal(["nz", "pz"], Both(plain, indexed, BlqlFilter.Eq("ratio", -0.0)));
        Assert.Equal(["pinf"], Both(plain, indexed, BlqlFilter.Eq("ratio", double.PositiveInfinity)));
        Assert.Equal(["ninf"], Both(plain, indexed, BlqlFilter.Eq("ratio", double.NegativeInfinity)));
        Assert.Equal(["nan"], Both(plain, indexed, BlqlFilter.Eq("ratio", double.NaN)));

        Assert.Equal(["b", "c", "f"], Sorted(await indexed.QueryIndexAsync("idx_ratio", 1.0, 3.0).ToListAsync()));
        Assert.Equal(["nz", "pz"], Sorted(await indexed.QueryIndexAsync("idx_ratio", -0.0, 0.0).ToListAsync()));
    }

    [Fact]
    public async Task IndexedDouble_Sorts_InNumericOrder()
    {
        using var engine = new BLiteEngine(DbPath);
        var (plain, indexed) = await SeedAsync(engine, "ratio", Ratios);

        // -0.0 and +0.0 are equal, so their relative order is not checked: compare the values.
        static double[] Values(IEnumerable<BsonDocument> docs) => docs.Select(d => d.GetValue("ratio").AsDouble).ToArray();
        double[] ascending = [double.NaN, double.NegativeInfinity, -3.3, 0.0, 0.0, 0.1, 1.0000001, 1.3, 2.2, 5.7, double.PositiveInfinity];

        Assert.Equal(ascending, Values(plain.Query().OrderBy("ratio").ToList()));
        Assert.Equal(ascending, Values(indexed.Query().OrderBy("ratio").ToList()));
        Assert.Equal(ascending.Reverse(), Values(indexed.Query().OrderByDescending("ratio").ToList()));
        Assert.Equal(["pinf", "d", "b"], Names(indexed.Query().OrderByDescending("ratio").Take(3).ToList()));
        Assert.Equal(["c", "b"], Names(indexed.Query(BlqlFilter.Gt("ratio", 1.2)).OrderBy("ratio").Take(2).ToList()));
        Assert.Equal(ascending, Values(await indexed.QueryIndexAsync("idx_ratio", null, null).ToListAsync()));
    }

    // ── #269: numeric bounds across BSON types ───────────────────────────────

    [Fact]
    public async Task IndexedInt32_BoundsOfOtherNumericTypes_MatchTheUnindexedCollection()
    {
        using var engine = new BLiteEngine(DbPath);
        var (plain, indexed) = await SeedAsync(engine, "c",
            ("m3", -3), ("p1", 1), ("p5", 5), ("p9", 9), ("p12", 12));

        Assert.Equal(["m3", "p1", "p5", "p9"], Both(plain, indexed, BlqlFilter.Lt("c", 9.5)));
        Assert.Equal(["p5"], Both(plain, indexed, BlqlFilter.Eq("c", 5.0)));
        Assert.Equal(["m3", "p1"], Both(plain, indexed, BlqlFilter.Lt("c", 5L)));
        Assert.Equal(["p12", "p5", "p9"], Both(plain, indexed, BlqlFilter.Gte("c", 5L)));
        Assert.Equal(["p5"], Both(plain, indexed, BlqlFilter.Eq("c", BsonValue.FromDecimal(5.00m))));
        Assert.Equal(["p1", "p5"], Both(plain, indexed, BlqlFilter.And(BlqlFilter.Gt("c", BsonValue.FromDecimal(-0.5m)), BlqlFilter.Lte("c", 5.0))));

        Assert.Equal(["m3", "p1", "p5", "p9"], Sorted(await indexed.QueryIndexAsync("idx_c", null, 9.5).ToListAsync()));
        Assert.Equal(["p5", "p9"], Sorted(await indexed.QueryIndexAsync("idx_c", 4.5m, 9L).ToListAsync()));
    }

    [Fact]
    public async Task IndexedMixedNumericTypes_CompareAsNumbers()
    {
        using var engine = new BLiteEngine(DbPath);
        var (plain, indexed) = await SeedAsync(engine, "n",
            ("i1", 1), ("l2", 2L), ("d25", 2.5), ("m35", BsonValue.FromDecimal(3.5m)), ("i4", 4),
            ("dneg", -7.25), ("lneg", -8L), ("mneg", BsonValue.FromDecimal(-0.001m)), ("l40", 40L), ("m100", BsonValue.FromDecimal(100m)));

        Assert.Equal(["d25", "i4", "l2", "l40", "m100", "m35"], Both(plain, indexed, BlqlFilter.Gte("n", 2)));
        Assert.Equal(["d25", "dneg", "i1", "l2", "lneg", "mneg"], Both(plain, indexed, BlqlFilter.Lt("n", 3)));
        Assert.Equal(["l2"], Both(plain, indexed, BlqlFilter.Eq("n", 2)));
        Assert.Equal(["l2"], Both(plain, indexed, BlqlFilter.Eq("n", 2.0)));
        Assert.Equal(["m35"], Both(plain, indexed, BlqlFilter.Eq("n", 3.5)));
        Assert.Equal(["d25", "i4", "m35"], Both(plain, indexed, BlqlFilter.And(BlqlFilter.Gt("n", 2L), BlqlFilter.Lte("n", BsonValue.FromDecimal(4m)))));
        Assert.Equal(["dneg", "lneg"], Both(plain, indexed, BlqlFilter.Lt("n", BsonValue.FromDecimal(-1m))));
        Assert.Equal(["l40", "m100"], Both(plain, indexed, BlqlFilter.Gt("n", 39.5)));

        string[] ascending = ["lneg", "dneg", "mneg", "i1", "l2", "d25", "m35", "i4", "l40", "m100"];
        Assert.Equal(ascending, Names(plain.Query().OrderBy("n").ToList()));
        Assert.Equal(ascending, Names(indexed.Query().OrderBy("n").ToList()));
        Assert.Equal(ascending.Reverse(), Names(indexed.Query().OrderByDescending("n").ToList()));
        Assert.Equal(["l2", "d25", "m35"], Names(await indexed.QueryIndexAsync("idx_n", 2, 3.5m).ToListAsync()));
    }

    /// <summary>
    /// Every number is keyed in one order-preserving encoding, but an Int64 or Decimal128 that a
    /// double cannot hold exactly keeps an exact key: neighbours above 2^53 neither collide in a
    /// unique index nor come back for each other's equality, and sort in order.
    /// </summary>
    [Fact]
    public async Task IndexedLargeInt64_AndLongDecimals_KeepExactKeys()
    {
        const long big = 1L << 60;
        using var engine = new BLiteEngine(DbPath);
        var col = engine.GetOrCreateCollection("ids");
        await col.CreateIndexAsync("id", unique: true);
        var rows = new (string Name, BsonValue Value)[]
        {
            ("big+1", big + 1), ("big", big), ("big-1", big - 1), ("max", long.MaxValue), ("min", long.MinValue),
            ("dec+", BsonValue.FromDecimal(0.30000000000000000000000001m)), ("dec", BsonValue.FromDecimal(0.3m)),
            ("dec-", BsonValue.FromDecimal(0.29999999999999999999999999m)), ("dbl", 0.3),
        };
        foreach (var (name, value) in rows)
            await col.InsertAsync(col.CreateDocument(["name", "id"], b => b.AddString("name", name).Add("id", value)));

        await Assert.ThrowsAnyAsync<Exception>(async () =>
            await col.InsertAsync(col.CreateDocument(["name", "id"], b => b.AddString("name", "dup").AddInt64("id", big + 1))));

        Assert.Equal(["big+1"], Names(await col.QueryIndexAsync("idx_id", big + 1, big + 1).ToListAsync()));
        Assert.Equal(["big-1"], Names(col.Query(BlqlFilter.Eq("id", big - 1)).ToList()));
        Assert.Equal(["dec"], Names(await col.QueryIndexAsync("idx_id", 0.3m, 0.3m).ToListAsync()));
        // The double 0.3 is 0.29999999999999998889776975..., below the three decimals. Read in key
        // order: BLQL's comparer compares the double with each decimal through double, as equal.
        Assert.Equal(["min", "dbl", "dec-", "dec", "dec+", "big-1", "big", "big+1", "max"],
            Names(await col.QueryIndexAsync("idx_id", null, null).ToListAsync()));
    }

    // ── #269: Decimal128 and Boolean ─────────────────────────────────────────

    [Fact]
    public async Task IndexedDecimal128_IsKeyed()
    {
        using var engine = new BLiteEngine(DbPath);
        var (plain, indexed) = await SeedAsync(engine, "price",
            ("a", BsonValue.FromDecimal(5m)), ("b", BsonValue.FromDecimal(1m)), ("c", BsonValue.FromDecimal(9.99m)),
            ("d", BsonValue.FromDecimal(-2.5m)), ("e", BsonValue.FromDecimal(5.00m)));

        // 5m and 5.00m are equal, so their relative order is not checked: compare the values.
        static decimal[] Values(IEnumerable<BsonDocument> docs) => docs.Select(d => d.GetValue("price").AsDecimal).ToArray();
        decimal[] ascending = [-2.5m, 1m, 5m, 5m, 9.99m];
        Assert.Equal(ascending, Values(plain.Query().OrderBy("price").ToList()));
        Assert.Equal(ascending, Values(indexed.Query().OrderBy("price").ToList()));
        Assert.Equal(ascending.Reverse(), Values(indexed.Query().OrderByDescending("price").ToList()));
        Assert.Equal(["d", "b"], Names(indexed.Query().OrderBy("price").Take(2).ToList()));
        Assert.Equal("c", Name(indexed.Query().OrderByDescending("price").First()));
        Assert.Equal(5, (await indexed.QueryIndexAsync("idx_price", null, null).ToListAsync()).Count);
        Assert.Equal(["a", "e"], Sorted(await indexed.QueryIndexAsync("idx_price", 5m, 5m).ToListAsync()));
        Assert.Equal(["a", "c", "e"], Sorted(await indexed.QueryIndexAsync("idx_price", 2, null).ToListAsync()));

        Assert.Equal(["a", "e"], Both(plain, indexed, BlqlFilter.Eq("price", BsonValue.FromDecimal(5m))));
        Assert.Equal(["a", "e"], Both(plain, indexed, BlqlFilter.Eq("price", 5)));
        Assert.Equal(["a", "c", "e"], Both(plain, indexed, BlqlFilter.Gt("price", 1)));
        Assert.Equal(["b", "d"], Both(plain, indexed, BlqlFilter.Lt("price", BsonValue.FromDecimal(4.99m))));
        Assert.Equal(["c"], Both(plain, indexed, BlqlFilter.Gte("price", 9.99)));
    }

    [Fact]
    public async Task IndexedBoolean_IsKeyed()
    {
        using var engine = new BLiteEngine(DbPath);
        var (plain, indexed) = await SeedAsync(engine, "flag",
            ("a", true), ("b", false), ("c", true));

        Assert.Equal("b", Name(indexed.Query().OrderBy("flag").First()));
        Assert.Equal(3, indexed.Query().OrderBy("flag").ToList().Count);
        Assert.Equal(["a", "c"], Sorted(indexed.Query().OrderByDescending("flag").Take(2).ToList()));
        Assert.Equal(3, (await indexed.QueryIndexAsync("idx_flag", null, null).ToListAsync()).Count);
        Assert.Equal(["a", "c"], Sorted(await indexed.QueryIndexAsync("idx_flag", true, true).ToListAsync()));
        Assert.Equal(["b"], Sorted(await indexed.QueryIndexAsync("idx_flag", false, false).ToListAsync()));
        Assert.Equal(["a", "c"], Both(plain, indexed, BlqlFilter.Eq("flag", true)));
        Assert.Equal(["b"], Both(plain, indexed, BlqlFilter.Eq("flag", false)));
    }

    // ── Rebuild on open ──────────────────────────────────────────────────────

    // How BLite 5.3 and earlier keyed a value in a dynamic B-tree index.
    private static IndexKey? LegacyKey(BsonValue value) => value.Type switch
    {
        BsonType.Null => IndexKey.NullSentinel,
        BsonType.Int32 => new IndexKey(value.AsInt32),
        BsonType.Int64 => new IndexKey(value.AsInt64),
        BsonType.String => new IndexKey(value.AsString),
        BsonType.Double => new IndexKey(BitConverter.GetBytes(value.AsDouble)),
        _ => null,
    };

    /// <summary>
    /// Rewrites the index the way BLite 5.3 left it: every entry under its old key, no entry for a
    /// Decimal128 or Boolean value, and no key format recorded (it reads back as legacy).
    /// </summary>
    private static async Task MakeLegacyAsync(BLiteEngine engine, DynamicCollection col, string indexName, string field)
    {
        var indexes = (System.Collections.IDictionary)typeof(DynamicCollection)
            .GetField("_secondaryIndexes", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(col)!;
        var entry = indexes[indexName]!;
        var btree = (BTreeIndex)entry.GetType().GetProperty("BTree")!.GetValue(entry)!;
        var read = typeof(DynamicCollection).GetMethod("ReadDocumentAt", BindingFlags.NonPublic | BindingFlags.Instance, [typeof(DocumentLocation), typeof(ulong)])!;

        var entries = btree.Range(IndexKey.MinKey, IndexKey.MaxKey).ToList();
        var txn = engine.Storage.BeginTransaction();
        foreach (var e in entries)
        {
            var doc = (BsonDocument)read.Invoke(col, [e.Location, 0UL])!;
            Assert.True(btree.Delete(e.Key, e.Location, txn.TransactionId));
            if (LegacyKey(doc.GetValue(field)) is { } legacy)
                btree.Insert(legacy, e.Location, txn.TransactionId);
        }
        await txn.CommitAsync();

        var meta = engine.Storage.GetCollectionMetadata(col.Name)!;
        meta.Indexes.Single(i => i.Name == indexName).KeyFormat = IndexMetadata.LegacyKeyFormat;
        engine.Storage.SaveCollectionMetadata(meta);
    }

    private static readonly (string, BsonValue)[] Mixed =
    [
        ("a", 0.1), ("b", 2.2), ("e", -3.3), ("nz", -0.0), ("pz", 0.0), ("i5", 5), ("l7", 7L),
        ("m3", BsonValue.FromDecimal(3m)), ("t", true), ("n", BsonValue.Null), ("s", "text"),
    ];

    private static async Task SeedLegacyAsync(string path)
    {
        using var engine = new BLiteEngine(path);
        var col = engine.GetOrCreateCollection("items");
        await col.CreateIndexAsync("v");
        foreach (var (name, value) in Mixed)
            await col.InsertAsync(col.CreateDocument(["name", "v"], b => b.AddString("name", name).Add("v", value)));
        await MakeLegacyAsync(engine, col, "idx_v", "v");
        await engine.CheckpointAsync(); // a read-only open cannot replay the WAL
    }

    private static void AssertQueriesAreRight(DynamicCollection col)
    {
        // Both bounds numeric: the null, Boolean and string values are out of range however BLQL
        // orders types (#267).
        Assert.Equal(["a", "e", "nz", "pz"], Sorted(col.Query(BlqlFilter.And(BlqlFilter.Gte("v", -5.0), BlqlFilter.Lt("v", 2.0))).ToList()));
        Assert.Equal(["b", "m3"], Sorted(col.Query(BlqlFilter.And(BlqlFilter.Gte("v", 1.0), BlqlFilter.Lt("v", 3.5))).ToList()));
        Assert.Equal(["i5", "l7"], Sorted(col.Query(BlqlFilter.And(BlqlFilter.Gt("v", 4.5), BlqlFilter.Lte("v", 100L))).ToList()));
        Assert.Equal(["nz", "pz"], Sorted(col.Query(BlqlFilter.Eq("v", 0)).ToList()));
        Assert.Equal(["m3"], Sorted(col.Query(BlqlFilter.Eq("v", 3.0)).ToList()));
        Assert.Equal(["t"], Sorted(col.Query(BlqlFilter.Eq("v", true)).ToList()));
        Assert.Equal(["s"], Sorted(col.Query(BlqlFilter.Eq("v", "text")).ToList()));
        var numbers = col.Query(BlqlFilter.Gte("v", -100)).OrderBy("v").ToList()
            .Where(d => d.GetValue("v").Type is BsonType.Int32 or BsonType.Int64 or BsonType.Double or BsonType.Decimal128)
            .Select(Name).ToArray();
        Assert.Equal(["e", "a", "b", "m3", "i5", "l7"], numbers.Where(n => n is not ("nz" or "pz")));
    }

    [Fact]
    public async Task LegacyDynamicIndex_IsRebuiltOnOpen()
    {
        await SeedLegacyAsync(DbPath);

        uint legacyRoot;
        using (var storage = new StorageEngine(DbPath, PageFileConfig.Default))
        {
            var stored = storage.GetCollectionMetadata("items")!.Indexes.Single();
            Assert.Equal(IndexMetadata.LegacyKeyFormat, stored.KeyFormat);
            legacyRoot = stored.RootPageId;
        }

        uint rebuiltRoot;
        using (var engine = new BLiteEngine(DbPath))
        {
            var col = engine.GetOrCreateCollection("items");
            AssertQueriesAreRight(col);
            Assert.Equal(Mixed.Length, (await col.QueryIndexAsync("idx_v", null, null).ToListAsync()).Count);
            Assert.Equal(["i5", "l7", "m3"], Sorted(await col.QueryIndexAsync("idx_v", 3, 7.5).ToListAsync()));

            var stored = engine.Storage.GetCollectionMetadata("items")!.Indexes.Single();
            Assert.NotEqual(IndexMetadata.LegacyKeyFormat, stored.KeyFormat);
            Assert.NotEqual(legacyRoot, stored.RootPageId);
            rebuiltRoot = stored.RootPageId;
        }

        // Second open: nothing left to rebuild, the rebuilt tree is kept.
        using (var engine = new BLiteEngine(DbPath))
        {
            var col = engine.GetOrCreateCollection("items");
            Assert.Equal(rebuiltRoot, engine.Storage.GetCollectionMetadata("items")!.Indexes.Single().RootPageId);
            AssertQueriesAreRight(col);
        }
    }

    /// <summary>
    /// A read-only open cannot rebuild the index: BLQL does not use it (it scans) and answers right;
    /// the next read-write open rebuilds it.
    /// </summary>
    [Fact]
    public async Task LegacyDynamicIndex_OpenedReadOnly_IsNotUsedByBlql()
    {
        await SeedLegacyAsync(DbPath);

        var readOnly = PageFileConfig.Default with { Access = MemoryMappedFileAccess.Read, AllowMultiProcessAccess = true };
        using (var engine = new BLiteEngine(DbPath, readOnly))
        {
            var col = engine.GetOrCreateCollection("items");
            AssertQueriesAreRight(col);
            // QueryIndexAsync keeps answering as before the upgrade for the keys whose encoding did not change.
            Assert.Equal(["s"], Sorted(await col.QueryIndexAsync("idx_v", "text", "text").ToListAsync()));
        }

        using (var engine = new BLiteEngine(DbPath))
        {
            AssertQueriesAreRight(engine.GetOrCreateCollection("items"));
            Assert.NotEqual(IndexMetadata.LegacyKeyFormat, engine.Storage.GetCollectionMetadata("items")!.Indexes.Single().KeyFormat);
        }
    }

    /// <summary>
    /// The indexes of a typed collection opened through the schema-less API (BLite Studio, the
    /// migration helpers) hold the typed composite keys: they are not dynamic indexes and must not
    /// be rebuilt as such, or the typed API would lose them.
    /// </summary>
    [Fact]
    public async Task TypedCollectionIndexes_AreNotRebuilt_WhenOpenedThroughTheSchemaLessApi()
    {
        using (var db = new TestDbContext(DbPath))
        {
            for (int i = 1; i <= 20; i++)
                await db.Products.InsertAsync(new Product { Id = i, Title = $"P{i}", Price = i + 0.5m });
            await db.SaveChangesAsync();
        }

        Dictionary<string, (uint Root, byte Format)> before;
        using (var storage = new StorageEngine(DbPath, PageFileConfig.Default))
        {
            var meta = storage.GetCollectionMetadata("products_collection")!;
            foreach (var idx in meta.Indexes) idx.KeyFormat = IndexMetadata.LegacyKeyFormat; // as written before 5.3
            storage.SaveCollectionMetadata(meta);
            before = meta.Indexes.ToDictionary(i => i.Name, i => (i.RootPageId, i.KeyFormat));
            Assert.NotEmpty(before);
        }

        using (var engine = new BLiteEngine(DbPath))
        {
            engine.GetOrCreateCollection("products_collection");
            var after = engine.Storage.GetCollectionMetadata("products_collection")!.Indexes
                .ToDictionary(i => i.Name, i => (i.RootPageId, i.KeyFormat));
            Assert.Equal(before, after);
        }

        using (var db = new TestDbContext(DbPath))
        {
            var hits = await db.Products.AsQueryable().Where(p => p.Price >= 10.5m && p.Price <= 12.5m).ToListAsync();
            Assert.Equal([10, 11, 12], hits.Select(p => p.Id).OrderBy(i => i));
        }
    }
}
