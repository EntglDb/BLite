using System.Text.Json;
using BLite.Bson;
using BLite.Core;
using BLite.Core.Storage;
#if ENCRYPTION
using BLite.Core.Encryption;
#endif

namespace BLite.Compat;

/// <summary>What a release stored: the writer records it, because releases differ in what they accept.</summary>
public sealed class Manifest
{
    public Dictionary<int, int> Orders { get; set; } = []; // id -> revision
    public List<string> Notes { get; set; } = [];
    public List<int> Bookings { get; set; } = [];
    public List<int> Places { get; set; } = [];
    public List<int> PlacesByLocation { get; set; } = []; // those the indexes find, see Cases.ReadBackAsync
    public List<int> PlacesByVector { get; set; } = [];
    public List<int> Readings { get; set; } = [];
    public List<int> Events { get; set; } = [];
    public List<string> Keys { get; set; } = [];
    public List<int> Articles { get; set; } = [];

    public static Manifest Load(string dir) => JsonSerializer.Deserialize<Manifest>(File.ReadAllText(Path.Combine(dir, "manifest.json")))!;
    public void Save(string dir) => File.WriteAllText(Path.Combine(dir, "manifest.json"), JsonSerializer.Serialize(this));
}

/// <summary>The databases that every release writes. Only uses API that all of them have, but for the symbols BLite.Compat.csproj defines by version.</summary>
public static class Cases
{
    public const string Passphrase = "compat passphrase";

    /// <summary>Written by an application that ended without closing the database: part of it is only in the log.</summary>
    public const string Crash = "crash";

    public static readonly string[] All =
    [
        "typed",      // a DocumentDbContext, default page size
        "small-pages",
        "mixed",      // the same, then changed through the schema-less API
        "dynamic",    // the schema-less API and the key-value store
        "server",     // several files
#if ENCRYPTION
        "encrypted",
#endif
#if FULLTEXT
        "full-text",
#endif
        Crash,        // last: it is left open
    ];

    private static CompatContext? s_leftOpen;

    public static string DatabasePath(string dir) => Path.Combine(dir, "data.db");

    /// <summary>With a long lock timeout, for the databases of many releases are written and checked at once.</summary>
    public static PageFileConfig Config(string name, string path) =>
        Layout(name, path)
#if LOCK_TIMEOUT
            with { LockTimeout = new LockTimeout { ReadTimeoutMs = 60_000, WriteTimeoutMs = 60_000 } }
#endif
        ;

    private static PageFileConfig Layout(string name, string path) => name switch
    {
        "small-pages" => PageFileConfig.Small,
        "server" => PageFileConfig.Server(path),
#if ENCRYPTION
        "encrypted" => PageFileConfig.Default with { CryptoProvider = new AesGcmCryptoProvider(new CryptoOptions(Passphrase)) },
#endif
        _ => PageFileConfig.Default,
    };

    public static async Task WriteAsync(string name, string dir)
    {
        Directory.CreateDirectory(dir);
        var path = DatabasePath(dir);
        var manifest = new Manifest();
        if (name == "dynamic")
        {
            using var engine = new BLiteEngine(path, Config(name, path));
            await WriteDynamicAsync(engine, manifest);
        }
#if FULLTEXT
        else if (name == "full-text")
        {
            using var context = new SearchContext(path, Config(name, path));
            await WriteArticlesAsync(context, manifest);
        }
#endif
        else
        {
            var context = new CompatContext(path, Config(name, path));
            await WriteTypedAsync(context, manifest);
            if (name == Crash) s_leftOpen = context;
            else context.Dispose();
        }
        if (name == "mixed")
        {
            using var engine = new BLiteEngine(path, Config(name, path));
            await ChangeThroughSchemaLessApiAsync(engine, manifest);
        }
        manifest.Save(dir);
    }

    /// <summary>
    /// Takes out of the manifest what the release that wrote the database does not find in it, and
    /// counts it in <paramref name="lost"/>: some releases lose documents or keys, or build a spatial
    /// or vector index that misses some. That is not expected of the current source either. Works on
    /// a copy, in another process than the one that wrote it.
    /// </summary>
    public static async Task ReadBackAsync(string name, string dir, Dictionary<string, int> lost)
    {
        if (name is "dynamic" or "full-text") return;
        var manifest = Manifest.Load(dir);
        var copy = CopyToTemporary(dir);
        try
        {
            using var db = new CompatContext(DatabasePath(copy), Config(name, DatabasePath(copy)));
#if RELEASED // the current source must find everything
            foreach (var id in manifest.Orders.Keys.ToList())
                if (await db.Orders.FindByIdAsync(id) == null) Lose("orders", manifest.Orders.Remove(id));
            foreach (var id in manifest.Notes.ToList())
                if (await db.Notes.FindByIdAsync(id) == null) Lose("notes", manifest.Notes.Remove(id));
            foreach (var id in manifest.Bookings.ToList())
                if (await db.Bookings.FindByIdAsync(id) == null) Lose("bookings", manifest.Bookings.Remove(id));
            foreach (var id in manifest.Places.ToList())
                if (await db.Places.FindByIdAsync(id) == null) Lose("places", manifest.Places.Remove(id));
            foreach (var id in manifest.Readings.ToList())
                if (await db.Readings.FindByIdAsync(id) == null) Lose("readings", manifest.Readings.Remove(id));
#endif
            foreach (var id in manifest.Places)
            {
                var place = Place.Make(id);
                if (await HasAsync(db.Places.NearAsync("by_location", place.Location, 1), id)) manifest.PlacesByLocation.Add(id);
                else Lose("places by location", true);
                if (await HasAsync(db.Places.VectorSearchAsync("by_embedding", place.Embedding, 1), id)) manifest.PlacesByVector.Add(id);
                else Lose("places by vector", true);
            }
        }
        finally { Directory.Delete(copy, recursive: true); }
        manifest.Save(dir);

        void Lose(string what, bool _) => lost[what] = lost.GetValueOrDefault(what) + 1;

        static async Task<bool> HasAsync(IAsyncEnumerable<Place> places, int id)
        {
            var found = false;
            await foreach (var place in places) found |= place.Id == id;
            return found;
        }
    }

    public static string CopyToTemporary(string dir)
    {
        var copy = Directory.CreateTempSubdirectory("blite-compat-").FullName;
        foreach (var file in Directory.GetFiles(dir, "*", SearchOption.AllDirectories))
        {
            var target = Path.Combine(copy, Path.GetRelativePath(dir, file));
            Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            File.Copy(file, target);
        }
        return copy;
    }

    private static async Task WriteTypedAsync(CompatContext db, Manifest manifest)
    {
        await db.Orders.InsertBulkAsync(Enumerable.Range(1, 300).Select(i => Order.Make(i, 0)));
        for (var i = 301; i <= 400; i++) await db.Orders.InsertAsync(Order.Make(i, 0));
        for (var i = 1; i <= 400; i++) manifest.Orders[i] = 0;

        // Repeated unique values: refused by some releases and stored by others.
        for (var i = 1001; i <= 1005; i++)
        {
            try { await db.Orders.InsertAsync(Order.Make(i, 0)); }
            catch (Exception) { continue; }
            manifest.Orders[i] = 0;
        }

        for (var i = 3; i < 400; i += 10)
        {
            await db.Orders.UpdateAsync(Order.Make(i, 1));
            manifest.Orders[i] = 1;
        }
        for (var i = 7; i < 400; i += 10)
        {
            await db.Orders.DeleteAsync(i);
            manifest.Orders.Remove(i);
        }
        for (var i = 1; i <= 30; i++) // an id of 0 asks for a new one
        {
            await db.Notes.InsertAsync(Note.Make("note/" + i));
            manifest.Notes.Add("note/" + i);
            await db.Places.InsertAsync(Place.Make(i));
            manifest.Places.Add(i);
            await db.Readings.InsertAsync(Reading.Make(i));
            manifest.Readings.Add(i);
            try { await db.Bookings.InsertAsync(Booking.Make(i)); }
            catch (Exception) { continue; }
            manifest.Bookings.Add(i);
        }
        await db.SaveChangesAsync();
    }

#if FULLTEXT
    private static async Task WriteArticlesAsync(SearchContext db, Manifest manifest)
    {
        for (var i = 1; i <= 60; i++)
        {
            await db.Articles.InsertAsync(Article.Make(i));
            manifest.Articles.Add(i);
        }
        for (var i = 7; i <= 60; i += 10)
        {
            await db.Articles.DeleteAsync(i);
            manifest.Articles.Remove(i);
        }
        await db.SaveChangesAsync();
    }
#endif

    private static async Task ChangeThroughSchemaLessApiAsync(BLiteEngine engine, Manifest manifest)
    {
        var orders = engine.GetOrCreateCollection("orders", BsonIdType.Int32);
        for (var i = 9; i < 400; i += 10)
        {
            await orders.DeleteAsync(new BsonId(i));
            manifest.Orders.Remove(i);
        }
        var notes = engine.GetOrCreateCollection("notes", BsonIdType.String);
        for (var i = 1; i <= 30; i += 3)
        {
            var document = (await notes.FindByIdAsync(new BsonId("note/" + i)))!;
            await notes.DeleteAsync(new BsonId("note/" + i));
            await notes.InsertAsync(document);
        }
        await engine.CommitAsync();
    }

    private static async Task WriteDynamicAsync(BLiteEngine engine, Manifest manifest)
    {
        var events = engine.GetOrCreateCollection("events", BsonIdType.Int32);
        await events.CreateIndexAsync("name", "by_name");
        await events.CreateIndexAsync("value", "by_value");
        for (var i = 0; i < 300; i++)
        {
            await events.InsertAsync(MakeEvent(engine, i));
            manifest.Events.Add(i);
        }
        for (var i = 7; i < 300; i += 10)
        {
            await events.DeleteAsync(new BsonId(i));
            manifest.Events.Remove(i);
        }
        await events.CreateIndexAsync("code", "by_code", unique: true); // over existing documents
        await engine.CommitAsync();

        for (var i = 0; i < 200; i++)
        {
            engine.KvStore.Set("key" + i, KeyValue("key" + i));
            manifest.Keys.Add("key" + i);
        }
        engine.KvStore.Delete("key5");
        manifest.Keys.Remove("key5");
    }

    public static byte[] KeyValue(string key) => [.. Enumerable.Range(0, 10 + key.GetHashCodeStable() % 200).Select(i => (byte)(i + key.Length))];

    private static int GetHashCodeStable(this string s) => s.Aggregate(7, (h, c) => (h * 31 + c) & 0xFFFFFF);

    /// <summary>Numbers of four types under one index, as a schema-less collection allows.</summary>
    public static BsonDocument MakeEvent(BLiteEngine engine, int i) =>
        engine.CreateDocument(["_id", "name", "value", "code", "city", "at"], b =>
        {
            b.AddId(new BsonId(i)).AddString("name", "name " + i % 10).AddString("code", $"E{i:0000}");
            _ = (i % 4) switch
            {
                0 => b.AddInt32("value", i),
                1 => b.AddInt64("value", i),
                2 => b.AddDouble("value", i),
                _ => b.AddString("value", "text " + i),
            };
            b.AddDocument("city", c => c.AddString("name", "city " + i % 5)).AddDateTime("at", new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc).AddDays(i));
        });
}
