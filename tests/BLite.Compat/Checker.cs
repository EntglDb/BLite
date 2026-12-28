#if !RELEASED
using System.Collections.Concurrent;
using System.IO.MemoryMappedFiles;
using System.Linq.Expressions;
using System.Text.Json;
using BLite.Bson;
using BLite.Core;
using BLite.Core.Query;

namespace BLite.Compat;

/// <summary>
/// Opens databases of released versions with the current source, and checks that everything they
/// stored is found: by id, by query, through each index, before and after new writes.
/// </summary>
public static class Checker
{
    public static async Task<int> RunAsync(string root)
    {
        var databases = Directory.GetDirectories(root)
            .SelectMany(release => Directory.GetDirectories(release).Select(dir => (Release: Path.GetFileName(release), Case: Path.GetFileName(dir), Dir: dir)))
            .ToList();
        if (databases.Count == 0) { Console.Error.WriteLine($"No databases in {root}"); return 2; }

        var failures = new ConcurrentDictionary<(string, string), string>();
        await Parallel.ForEachAsync(databases, new ParallelOptions { MaxDegreeOfParallelism = Environment.ProcessorCount }, async (db, _) =>
        {
            foreach (var (step, check) in Steps(db.Case))
            {
                var copy = Cases.CopyToTemporary(db.Dir);
                try
                {
                    await check(copy, Manifest.Load(copy));
                }
                catch (Exception ex)
                {
                    failures[(db.Release, db.Case + ", " + step)] = ex is CheckFailedException ? ex.Message : Describe(ex);
                }
                finally { Directory.Delete(copy, recursive: true); }
            }
        });

        foreach (var release in databases.GroupBy(d => d.Release).OrderBy(g => SortKey(g.Key)))
        {
            var failed = failures.Where(f => f.Key.Item1 == release.Key).OrderBy(f => f.Key.Item2).ToList();
            Console.WriteLine($"{(failed.Count == 0 ? "ok    " : "FAILED")} {release.Key} ({release.Count()} databases)");
            foreach (var (key, message) in failed) Console.WriteLine($"         {key.Item2}: {message.ReplaceLineEndings("\n             ")}");
        }
        return failures.IsEmpty ? 0 : 1;
    }

    /// <summary>The exception and where in the engine it was thrown.</summary>
    private static string Describe(Exception ex)
    {
        var frames = (ex.StackTrace ?? "").Split('\n').Where(l => l.Contains("BLite.")).Take(5);
        var inner = ex.InnerException == null ? "" : "\ncaused by " + Describe(ex.InnerException);
        return $"{ex.GetType().Name}: {ex.Message}\n{string.Join('\n', frames.Select(f => f.Trim()))}{inner}";
    }

    private static (int, Version) SortKey(string release) => Version.TryParse(release, out var v) ? (0, v) : (1, new Version());

    private static IEnumerable<(string Name, Func<string, Manifest, Task> Check)> Steps(string name)
    {
        if (name == "dynamic")
        {
            yield return ("schema-less", (dir, m) => CheckDynamicAsync(name, dir, m));
            yield break;
        }
        if (name == "full-text")
        {
            yield return ("typed", (dir, m) => CheckArticlesAsync(name, dir, m));
            yield break;
        }
        yield return ("read-only", (dir, m) => CheckReadOnlyAsync(name, dir, m));
        yield return ("typed", (dir, m) => CheckTypedAsync(name, dir, m));
        yield return ("schema-less", (dir, m) => CheckTypedThroughEngineAsync(name, dir, m));
    }

    // ── Typed ────────────────────────────────────────────────────────────────

    private static CompatContext Open(string name, string dir) => new(Cases.DatabasePath(dir), Cases.Config(name, Cases.DatabasePath(dir)));

    private static async Task CheckTypedAsync(string name, string dir, Manifest m)
    {
        using (var db = Open(name, dir))
        {
            await VerifyAsync(db, m, "first open");

            await db.Orders.InsertBulkAsync(Enumerable.Range(700, 20).Select(i => Order.Make(i, 0)));
            for (var i = 700; i < 720; i++) m.Orders[i] = 0;
            foreach (var id in new[] { 1, 13, 50, 700 }) // 1 shares its unique values if the release accepted that
            {
                await db.Orders.UpdateAsync(Order.Make(id, 2));
                m.Orders[id] = 2;
            }
            foreach (var id in new[] { 2, 100, 701 })
            {
                Check(await db.Orders.DeleteAsync(id), $"order {id} not deleted");
                m.Orders.Remove(id);
            }
            try
            {
                await db.Orders.InsertAsync(Order.Make(1702, 0));
                throw new CheckFailedException("a repeated unique value was accepted");
            }
            catch (BLiteValidationException) { }
            await db.Notes.InsertAsync(Note.Make("new"));
            m.Notes.Add("new");
            await db.Bookings.InsertAsync(Booking.Make(40));
            m.Bookings.Add(40);
            await db.Places.InsertAsync(Place.Make(40));
            m.Places.Add(40);
            m.PlacesByLocation.Add(40);
            m.PlacesByVector.Clear(); // a new entry may change which neighbours an approximate search reaches
            await db.Readings.InsertAsync(Reading.Make(40));
            m.Readings.Add(40);
            await db.SaveChangesAsync();
            await VerifyAsync(db, m, "after writing");
        }
        using (var db = Open(name, dir)) await VerifyAsync(db, m, "reopened");
    }

    private static async Task CheckReadOnlyAsync(string name, string dir, Manifest m)
    {
        var path = Cases.DatabasePath(dir);
        var before = Snapshot();
        using (var db = new CompatContext(path, Cases.Config(name, path) with { Access = MemoryMappedFileAccess.Read }))
        {
            await VerifyDocumentsAsync(db, m, "read-only");
            await VerifyQueriesAsync(db, m, "read-only");
        }
        foreach (var (file, content) in before)
            Check(content.SequenceEqual(File.ReadAllBytes(file)), $"read-only: {Path.GetFileName(file)} was changed");
        using (var db = Open(name, dir)) await VerifyAsync(db, m, "after a read-only open");

        Dictionary<string, byte[]> Snapshot() =>
            Directory.GetFiles(dir, "*", SearchOption.AllDirectories).ToDictionary(f => f, File.ReadAllBytes);
    }

    private static async Task CheckTypedThroughEngineAsync(string name, string dir, Manifest m)
    {
        var path = Cases.DatabasePath(dir);
        using var engine = new BLiteEngine(path, Cases.Config(name, path));
        var orders = engine.GetOrCreateCollection("orders", BsonIdType.Int32);
        Same(m.Orders.Count, await orders.CountAsync(), "count of orders");
        foreach (var id in m.Orders.Keys)
        {
            var document = await orders.FindByIdAsync(new BsonId(id));
            Check(document != null, $"order {id} not found");
            Check(document!.TryGetInt32("number", out var number) && number == id % 1000, $"order {id} has another number");
        }
        Same(m.Notes.Count, await engine.GetOrCreateCollection("notes", BsonIdType.String).CountAsync(), "count of notes");
    }

    private static async Task VerifyDocumentsAsync(CompatContext db, Manifest m, string when)
    {
        Same(m.Orders.Count, await db.Orders.CountAsync(), when + ": count of orders");
        foreach (var (id, revision) in m.Orders)
            SameJson(Order.Make(id, revision), await db.Orders.FindByIdAsync(id), $"{when}: order {id}");
        Same(m.Orders.Count, (await db.Orders.AsQueryable().ToListAsync()).Count, when + ": scan of orders");
        foreach (var id in m.Notes) SameJson(Note.Make(id), await db.Notes.FindByIdAsync(id), $"{when}: note {id}");
        Same(m.Notes.Count, await db.Notes.CountAsync(), when + ": count of notes");
        foreach (var id in m.Bookings) SameJson(Booking.Make(id), await db.Bookings.FindByIdAsync(id), $"{when}: booking {id}");
        Same(m.Bookings.Count, await db.Bookings.CountAsync(), when + ": count of bookings");
        foreach (var id in m.Places) SameJson(Place.Make(id), await db.Places.FindByIdAsync(id), $"{when}: place {id}");
        foreach (var id in m.Readings) SameJson(Reading.Make(id), await db.Readings.FindByIdAsync(id), $"{when}: reading {id}");
    }

    private static async Task VerifyAsync(CompatContext db, Manifest m, string when)
    {
        await VerifyDocumentsAsync(db, m, when);
        await VerifyQueriesAsync(db, m, when);

        // Each index on its own: all its entries, and one key of each compound index.
        var orders = m.Orders.Select(o => Order.Make(o.Key, o.Value)).ToList();
        Same(7, db.Orders.GetIndexes().Count(), when + ": indexes of orders");
        foreach (var index in db.Orders.GetIndexes())
        {
            var found = await db.Orders.QueryIndexAsync(index.Name, null, null).ToListAsync();
            var expected = index.Name == "idx_Discount" ? orders.Where(o => o.Discount != null) : orders;
            SameIds(expected, found, $"{when}: entries of {index.Name}");
        }
        foreach (var order in orders.Where(o => o.Id % 10 == 3))
        {
            object created = new object[] { order.Customer, order.Created };
            SameIds(orders.Where(o => o.Created == order.Created), await db.Orders.QueryIndexAsync("idx_Customer_Created", created, created).ToListAsync(), $"{when}: customer and date of {order.Id}");
        }
        foreach (var id in m.Bookings)
        {
            object key = new object[] { Booking.Make(id).Room, id };
            Same(id.ToString(), string.Join(' ', (await db.Bookings.QueryIndexAsync("idx_Room_Day", key, key).ToListAsync()).Select(b => b.Id)), $"{when}: room and day of {id}");
        }
    }

    /// <summary>Queries that choose an index themselves, or read the documents.</summary>
    private static async Task VerifyQueriesAsync(CompatContext db, Manifest m, string when)
    {
        var orders = m.Orders.Select(o => Order.Make(o.Key, o.Value)).ToList();
        var date = new DateTime(2020, 1, 5, 0, 0, 0, DateTimeKind.Utc);
        Expression<Func<Order, bool>>[] queries =
        [
            o => o.Code == "C0001", o => o.Code == "C0013-r1", o => o.Code == "C0007",
            o => o.Customer == "customer 3",
            o => o.Total >= -500m && o.Total < 250.5m, o => o.Total < -900m,
            o => o.Weight < -5, o => o.Weight > 20,
            o => o.Created >= date,
            o => o.Discount == 3, o => o.Discount > 4, o => o.Discount == null,
            o => o.Customer == "customer 3" && o.Created >= date,
            o => o.Remark == null, o => o.Status == OrderStatus.Paid, o => o.Address.City == "city 4",
        ];
        foreach (var query in queries)
            SameIds(orders.Where(query.Compile()), await db.Orders.AsQueryable().Where(query).ToListAsync(), $"{when}: {query.Body}");
        Same(string.Join(' ', orders.OrderByDescending(o => o.Weight).ThenBy(o => o.Id).Take(5).Select(o => o.Weight)),
            string.Join(' ', (await db.Orders.AsQueryable().OrderByDescending(o => o.Weight).Take(5).ToListAsync()).Select(o => o.Weight)), when + ": top 5 by weight");

        foreach (var id in m.Notes)
        {
            var text = Note.Make(id).Text;
            Same(id, string.Join(' ', (await db.Notes.AsQueryable().Where(n => n.Text == text).ToListAsync()).Select(n => n.Id)), $"{when}: note by text");
        }
        foreach (var id in m.PlacesByLocation)
            SameIds([id], (await db.Places.NearAsync("by_location", Place.Make(id).Location, 1).ToListAsync()).Select(p => p.Id), $"{when}: near place {id}");
        foreach (var id in m.PlacesByVector)
            SameIds([id], (await db.Places.VectorSearchAsync("by_embedding", Place.Make(id).Embedding, 1).ToListAsync()).Select(p => p.Id), $"{when}: vector of place {id}");
        // The graph of an earlier release may not reach five.
        var neighbours = (await db.Places.VectorSearchAsync("by_embedding", Place.Make(15).Embedding, 5).ToListAsync()).Select(p => p.Id).ToList();
        Check(neighbours.Count is > 0 and <= 5 && neighbours.Distinct().Count() == neighbours.Count && neighbours.All(m.Places.Contains), $"{when}: the places nearest to 15 are [{string.Join(' ', neighbours)}]");
    }

    private static async Task CheckArticlesAsync(string name, string dir, Manifest m)
    {
        var path = Cases.DatabasePath(dir);
        using (var db = new SearchContext(path, Cases.Config(name, path) with { Access = MemoryMappedFileAccess.Read })) await VerifyAsync(db, "read-only");
        using (var db = new SearchContext(path, Cases.Config(name, path)))
        {
            await VerifyAsync(db, "first open");
            await db.Articles.InsertAsync(Article.Make(100));
            m.Articles.Add(100);
            Check(await db.Articles.DeleteAsync(2), "article 2 not deleted");
            m.Articles.Remove(2);
            await db.SaveChangesAsync();
            await VerifyAsync(db, "after writing");
        }
        using (var db = new SearchContext(path, Cases.Config(name, path))) await VerifyAsync(db, "reopened");

        async Task VerifyAsync(SearchContext db, string when)
        {
            foreach (var id in m.Articles)
            {
                SameJson(Article.Make(id), await db.Articles.FindByIdAsync(id), $"{when}: article {id}");
                SameIds([id], (await db.Articles.FullTextSearchAsync("by_words", "number" + id, 10).ToListAsync()).Select(r => r.Document.Id), $"{when}: article {id} by word");
            }
            SameIds(m.Articles, (await db.Articles.FullTextSearchAsync("by_words", "universita common", 1000).ToListAsync()).Select(r => r.Document.Id), when + ": articles by common words");
        }
    }

    // ── Schema-less and key-value ────────────────────────────────────────────

    private static async Task CheckDynamicAsync(string name, string dir, Manifest m)
    {
        var path = Cases.DatabasePath(dir);
        using (var engine = new BLiteEngine(path, Cases.Config(name, path)))
        {
            await VerifyDynamicAsync(engine, m, "first open");
            var events = engine.GetOrCreateCollection("events", BsonIdType.Int32);
            for (var i = 300; i < 320; i++)
            {
                await events.InsertAsync(Cases.MakeEvent(engine, i));
                m.Events.Add(i);
            }
            Check(await events.DeleteAsync(new BsonId(4)), "event 4 not deleted");
            m.Events.Remove(4);
            await engine.CommitAsync();
            engine.KvStore.Set("new", Cases.KeyValue("new"));
            engine.KvStore.Delete("key6");
            m.Keys.Add("new");
            m.Keys.Remove("key6");
            await VerifyDynamicAsync(engine, m, "after writing");
        }
        using (var engine = new BLiteEngine(path, Cases.Config(name, path))) await VerifyDynamicAsync(engine, m, "reopened");
    }

    private static async Task VerifyDynamicAsync(BLiteEngine engine, Manifest m, string when)
    {
        var events = engine.GetOrCreateCollection("events", BsonIdType.Int32);
        Same(m.Events.Count, await events.CountAsync(), when + ": count of events");
        foreach (var id in m.Events)
        {
            var document = await events.FindByIdAsync(new BsonId(id));
            Check(document != null, $"{when}: event {id} not found");
            Check(document!.RawData.SequenceEqual(Cases.MakeEvent(engine, id)), $"{when}: event {id} differs");
        }

        SameIds(m.Events.Where(i => i % 10 == 3), await IdsAsync("by_name", "name 3", "name 3"), when + ": by_name");
        SameIds(m.Events.Where(i => i % 4 != 3 && i is >= 50 and <= 120), await IdsAsync("by_value", 50, 120), when + ": by_value");
        SameIds(m.Events.Where(i => i == 42), await IdsAsync("by_code", "E0042", "E0042"), when + ": by_code");

        SameIds(m.Keys, engine.KvStore.ScanKeys(), when + ": keys");
        foreach (var key in m.Keys)
            Check(engine.KvStore.Get(key)?.SequenceEqual(Cases.KeyValue(key)) == true, $"{when}: value of {key}");

        async Task<List<int>> IdsAsync(string index, object min, object max) =>
            (await events.QueryIndexAsync(index, min, max).ToListAsync()).Select(d => d.TryGetInt32("_id", out var id) ? id : -1).ToList();
    }

    private static bool SequenceEqual(this ReadOnlyMemory<byte> a, BsonDocument b) => a.Span.SequenceEqual(b.RawData.Span);

    // ── Helpers ──────────────────────────────────────────────────────────────

    private static void Check(bool condition, string message)
    {
        if (!condition) throw new CheckFailedException(message);
    }

    private static void Same<T>(T expected, T actual, string what) =>
        Check(EqualityComparer<T>.Default.Equals(expected, actual), $"{what}: expected {expected}, found {actual}");

    private static readonly JsonSerializerOptions s_json = new() { IncludeFields = true };

    private static void SameJson<T>(T expected, T? actual, string what)
    {
        string e = JsonSerializer.Serialize(expected, s_json), a = JsonSerializer.Serialize(actual, s_json);
        if (e == a) return;
        var at = e.Zip(a).TakeWhile(p => p.First == p.Second).Count();
        throw new CheckFailedException($"{what}: expected …{Part(e, at)}, found …{Part(a, at)}");

        static string Part(string s, int at) => s[Math.Max(0, Math.Min(at, s.Length) - 30)..Math.Min(s.Length, at + 40)];
    }

    private static void SameIds(IEnumerable<Order> expected, IEnumerable<Order> actual, string what) => SameIds(expected.Select(o => o.Id), actual.Select(o => o.Id), what);

    private static void SameIds<T>(IEnumerable<T> expected, IEnumerable<T> actual, string what)
    {
        List<T> e = [.. expected.Order()], a = [.. actual.Order()];
        if (e.SequenceEqual(a)) return;
        throw new CheckFailedException($"{what}: expected {e.Count}, found {a.Count}; missing [{string.Join(' ', e.Except(a).Take(5))}], extra [{string.Join(' ', a.Except(e).Take(5))}]");
    }
}

public sealed class CheckFailedException(string message) : Exception(message);
#endif
