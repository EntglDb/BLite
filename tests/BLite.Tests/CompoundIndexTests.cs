using System.Globalization;
using System.Linq.Expressions;
using System.Reflection;
using BLite.Core;
using BLite.Core.Collections;
using BLite.Core.Indexing;
using BLite.Core.Query;
using BLite.Core.Storage;
using BLite.Shared;

namespace BLite.Tests;

/// <summary>
/// B-tree indexes on several properties. Up to 5.4 an index loaded from the file gave every document
/// the same key, so a unique one refused the second document, and a query on the first property
/// looked for its value among keys of another form and found nothing.
/// </summary>
public sealed class CompoundIndexTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"blite_compound_{Guid.NewGuid():N}");

    public CompoundIndexTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best-effort */ }
    }

    private string DbPath => Path.Combine(_dir, "db.blite");

    private static CiBooking Booking(int id, string guest, int room) => new()
    {
        Id = id, Guest = guest, Room = room, Price = room + 0.5m, Note = id % 2 == 0 ? null : $"note {id}",
        Start = new DateTime(2026, 1, 1, 8, 0, 0, DateTimeKind.Utc).AddMilliseconds(id), Hour = new TimeOnly(10, 0, 0, id),
        Place = id % 3 == 0 ? null : new CiPlace { City = $"city {id}" }
    };

    /// <summary>Runs the action in a context of its own, with the indexes declared or created at runtime.</summary>
    private async Task WithBookingsAsync(bool declared, Func<DocumentDbContext, DocumentCollection<int, CiBooking>, Task> action)
    {
        if (declared)
        {
            using var db = new CiModelContext(DbPath);
            await action(db, db.Bookings);
        }
        else
        {
            using var db = new CiPlainContext(DbPath);
            if (db.Bookings.IndexManager.GetIndex("guest_room") == null)
            {
                await db.Bookings.CreateIndexAsync(x => new { x.Guest, x.Room }, "guest_room", unique: true);
                await db.Bookings.CreateIndexAsync(x => new { When = x.Start, x.Hour, x.Price, x.Note, x.Place!.City }, "others");
            }
            await action(db, db.Bookings);
        }
    }

    private static async Task<List<int>> IdsAsync(DocumentCollection<int, CiBooking> bookings, Expression<Func<CiBooking, bool>> filter)
        => (await bookings.AsQueryable().Where(filter).ToListAsync()).Select(b => b.Id).Order().ToList();

    private static async Task<List<int>> RangeAsync(DocumentCollection<int, CiBooking> bookings, object? min, object? max)
        => (await bookings.QueryIndexAsync("guest_room", min, max).ToListAsync()).Select(b => b.Id).ToList();

    /// <summary>One entry per document that has a key, none of them equal without its id.</summary>
    private static async Task AssertEntriesAsync(DocumentCollection<int, CiBooking> bookings)
    {
        var all = await bookings.FindAllAsync().ToListAsync();
        foreach (var (name, count) in new[] { ("guest_room", all.Count), ("others", all.Count(b => b.Place != null)) })
        {
            var index = bookings.IndexManager.GetIndex(name)!;
            Assert.Equal(TypedIndexKey.FormatOf(TypedKeyKind.Compound), index.KeyFormat);
            var keys = index.BTreeIndex!.Range(IndexKey.MinKey, IndexKey.MaxKey).Select(e => Convert.ToHexString(e.Key.Data[..^5])).ToList();
            Assert.Equal(count, keys.Count);
            Assert.Equal(count, keys.Distinct().Count());
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Index_WorksInTheFirstSessionAndAfterReopening(bool declared)
    {
        await WithBookingsAsync(declared, async (db, bookings) =>
        {
            foreach (var booking in new[] { Booking(1, "anna", 1), Booking(2, "anna", 2), Booking(3, "bruno", 1) })
                await bookings.InsertAsync(booking);
            await db.SaveChangesAsync();
            Assert.Equal([1, 2], await IdsAsync(bookings, b => b.Guest == "anna"));
        });

        await WithBookingsAsync(declared, async (db, bookings) =>
        {
            Assert.Equal([1, 2], await IdsAsync(bookings, b => b.Guest == "anna"));
            var guests = new List<string> { "anna", "bruno" };
            Assert.Equal([1, 2, 3], await IdsAsync(bookings, b => guests.Contains(b.Guest)));

            await bookings.InsertAsync(Booking(4, "bruno", 2));
            await bookings.InsertAsync(Booking(5, "carla", 1));
            await Assert.ThrowsAsync<BLiteValidationException>(async () => await bookings.InsertAsync(Booking(9, "anna", 1)));
            await Assert.ThrowsAsync<BLiteValidationException>(async () => await bookings.UpdateAsync(Booking(5, "anna", 2)));

            // The pair of a changed or deleted document is free again, also for one of the first session.
            await bookings.UpdateAsync(Booking(1, "anna", 7));
            await bookings.DeleteAsync(3);
            var longer = Booking(2, "anna", 2);
            longer.Place = new CiPlace { City = new string('x', 700) };
            await bookings.UpdateAsync(longer);
            await bookings.InsertAsync(Booking(7, "anna", 1));
            await bookings.InsertAsync(Booking(8, "bruno", 1));
            await db.SaveChangesAsync();
            await AssertEntriesAsync(bookings);
        });

        await WithBookingsAsync(declared, async (_, bookings) =>
        {
            await AssertEntriesAsync(bookings);
            Assert.Equal([1, 2, 7], await IdsAsync(bookings, b => b.Guest == "anna"));
        });
    }

    [Fact]
    public async Task QueryIndex_TakesAValuePerProperty_AndFollowsTheirOrder()
    {
        await WithBookingsAsync(declared: true, async (db, bookings) =>
        {
            foreach (var booking in new[] { Booking(1, "b", 1), Booking(2, "a", 10), Booking(3, "a", 9), Booking(4, "ab", 1), Booking(5, "a", -1) })
                await bookings.InsertAsync(booking);
            await db.SaveChangesAsync();
        });

        await WithBookingsAsync(declared: true, async (_, bookings) =>
        {
            Assert.Equal([5, 3, 2, 4, 1], await RangeAsync(bookings, null, null));
            Assert.Equal([3], await RangeAsync(bookings, new { Guest = "a", Room = 9 }, new { Guest = "a", Room = 9 }));
            Assert.Equal([3, 2, 4], await RangeAsync(bookings, ("a", 0), new object[] { "ab", 5 }));
            await Assert.ThrowsAsync<ArgumentException>(() => RangeAsync(bookings, "a", "a"));
        });
    }

    [Fact]
    public async Task Values_AreKeptApart_AndNullsAreEqual()
    {
        using var db = new CiPlainContext(DbPath);
        await db.Bookings.CreateIndexAsync(x => new { x.Guest, x.Note }, "texts", unique: true);
        await db.Bookings.CreateIndexAsync(x => new { x.Start, x.Hour }, "times", unique: true);

        CiBooking With(int id, string guest, string? note)
        {
            var booking = Booking(id, guest, 1);
            booking.Note = note;
            return booking;
        }

        await db.Bookings.InsertAsync(With(1, "a", "b, Note = c"));
        await db.Bookings.InsertAsync(With(2, "a, Note = b", "c"));
        await db.Bookings.InsertAsync(With(3, "a\0", ""));
        await db.Bookings.InsertAsync(With(4, "a", "\0"));
        await db.Bookings.InsertAsync(With(5, "a", ""));
        await db.Bookings.InsertAsync(With(6, "a", null));
        await Assert.ThrowsAsync<BLiteValidationException>(async () => await db.Bookings.InsertAsync(With(7, "a", null)));

        // The first four differ from this one by milliseconds only.
        var sameTime = With(8, "z", "z");
        sameTime.Start = Booking(2, "", 0).Start;
        await db.Bookings.InsertAsync(sameTime);
        var equal = With(9, "y", "y");
        (equal.Start, equal.Hour) = (sameTime.Start, sameTime.Hour);
        await Assert.ThrowsAsync<BLiteValidationException>(async () => await db.Bookings.InsertAsync(equal));
    }

    [Fact]
    public async Task Keys_DoNotDependOnTheCulture()
    {
        var culture = CultureInfo.CurrentCulture;
        try
        {
            CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo("it-IT");
            await WithBookingsAsync(declared: true, async (db, bookings) =>
            {
                await bookings.InsertAsync(Booking(1, "anna", 1));
                await db.SaveChangesAsync();
            });
            CultureInfo.CurrentCulture = CultureInfo.GetCultureInfo("en-US");
            await WithBookingsAsync(declared: true, async (db, bookings) =>
            {
                await bookings.DeleteAsync(1);
                await db.SaveChangesAsync();
                await AssertEntriesAsync(bookings); // no entry left behind
            });
        }
        finally
        {
            CultureInfo.CurrentCulture = culture;
        }
    }

    [Fact]
    public void SmallNegativeNumbers_DoNotDependOnTheCulture()
    {
        using var db = new CiPlainContext(DbPath);
        var index = db.Bookings.CreateIndexAsync(x => new { x.Guest, x.Room }, "any").GetAwaiter().GetResult();
        var convert = index.GetType().GetMethod("ConvertToIndexKey", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var culture = CultureInfo.CurrentCulture;
        try
        {
            var other = (CultureInfo)CultureInfo.InvariantCulture.Clone();
            other.NumberFormat.NegativeSign = "\u2212"; // as in Swedish
            CultureInfo.CurrentCulture = other;
            var key = (IndexKey)convert.Invoke(index, [new object[] { (short)-3, (sbyte)-4 }])!;
            Assert.Equal(TypedIndexKey.OfValues([new IndexKey("-3"), new IndexKey("-4")]), key);
        }
        finally
        {
            CultureInfo.CurrentCulture = culture;
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task IndexOfAnEarlierRelease_IsRebuilt(bool declared)
    {
        await WithBookingsAsync(declared, async (db, bookings) =>
        {
            await bookings.InsertBulkAsync([Booking(1, "anna", 1), Booking(2, "anna", 2), Booking(4, "bruno", 1)]);
            await db.SaveChangesAsync();

            // 5.4 wrote the text of the anonymous type, or of an array once the index had been loaded.
            var tree = bookings.IndexManager.GetIndex("guest_room")!.BTreeIndex!;
            using var transaction = db.BeginTransaction();
            foreach (var (entry, i) in tree.Range(IndexKey.MinKey, IndexKey.MaxKey).ToList().Select((e, i) => (e, i)))
            {
                Assert.True(tree.Delete(entry.Key, entry.Location, transaction.TransactionId));
                var text = i == 0 ? "{ Guest = anna, Room = 1 }" : "System.Object[]";
                tree.Insert(TypedIndexKey.Compose(new IndexKey(text), new IndexKey(entry.Key.Data[^4..].ToArray())), entry.Location, transaction.TransactionId);
            }
            await transaction.CommitAsync();
        });
        using (var storage = new StorageEngine(DbPath, PageFileConfig.Default))
        {
            var metadata = storage.GetCollectionMetadata("ci_bookings")!;
            foreach (var index in metadata.Indexes) index.KeyFormat = IndexMetadata.CurrentKeyFormat;
            storage.SaveCollectionMetadata(metadata);
        }

        uint root = 0;
        await WithBookingsAsync(declared, async (_, bookings) =>
        {
            await AssertEntriesAsync(bookings);
            await Assert.ThrowsAsync<BLiteValidationException>(async () => await bookings.InsertAsync(Booking(9, "bruno", 1)));
            root = bookings.IndexManager.GetIndex("guest_room")!.RootPageId;
        });
        await WithBookingsAsync(declared, (_, bookings) =>
        {
            Assert.Equal(root, bookings.IndexManager.GetIndex("guest_room")!.RootPageId); // once
            return Task.CompletedTask;
        });
    }

    [Fact]
    public async Task Migration_KeepsTheIndex()
    {
        await WithBookingsAsync(declared: false, async (db, bookings) =>
        {
            await bookings.InsertBulkAsync([Booking(1, "anna", 1), Booking(2, "anna", 2)]); // the same first value
            await db.SaveChangesAsync();
        });
        var target = Path.Combine(_dir, "copy.blite");
        await BLiteMigration.ToMultiFileAsync(DbPath, PageFileConfig.Server(DbPath));
        await BLiteMigration.ToSingleFileAsync(DbPath, PageFileConfig.Server(DbPath), target, PageFileConfig.Default);

        using var copy = new CiPlainContext(target);
        await AssertEntriesAsync(copy.Bookings);
        await Assert.ThrowsAsync<BLiteValidationException>(async () => await copy.Bookings.InsertAsync(Booking(9, "anna", 2)));
    }

    [Fact]
    public async Task KeyThatIsNotAProperty_IsRefused()
    {
        using var db = new CiPlainContext(DbPath);
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await db.Bookings.CreateIndexAsync(x => new { x.Room, Guest = x.Guest.ToUpper() }, "upper"));
        Assert.Null(db.Bookings.IndexManager.GetIndex("upper"));

        // One property in an anonymous type is that property.
        await db.Bookings.CreateIndexAsync(x => new { x.Room }, "room");
        await db.Bookings.InsertAsync(Booking(1, "anna", 3));
        await db.SaveChangesAsync();
        Assert.Equal([1], await IdsAsync(db.Bookings, b => b.Room == 3));
    }
}
