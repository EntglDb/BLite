using BLite.Core;
using BLite.Bson;
using BLite.Core.Query;
using BLite.Shared;

namespace BLite.Tests;

/// <summary>
/// Regression tests for #153: inserting into a collection that did not exist when the
/// file was created must work on an existing database file.
/// </summary>
public class SchemaEvolutionTests : IDisposable
{
    private readonly string _path = Path.Combine(Path.GetTempPath(), $"blite_evo_{Guid.NewGuid():N}.db");

    public void Dispose()
    {
        foreach (var f in new[] { _path, Path.ChangeExtension(_path, ".wal") })
            if (File.Exists(f)) File.Delete(f);
    }

    [Fact]
    public async Task NewCollectionAddedInV2_KeepsExistingDataAndAcceptsInserts()
    {
        using (var v1 = new EvoV1DbContext(_path))
        {
            await v1.A.InsertAsync(new EvoA { Name = "one" });
            await v1.SaveChangesAsync();
        }

        using (var v2 = new EvoV2DbContext(_path))
        {
            await v2.B.InsertAsync(new EvoB { Name = "two" });
            await v2.SaveChangesAsync();
        }

        using var check = new EvoV2DbContext(_path);
        Assert.Equal("one", Assert.Single(await check.A.AsQueryable().ToListAsync()).Name);
        Assert.Equal("two", Assert.Single(await check.B.AsQueryable().ToListAsync()).Name);
    }

    [Fact]
    public async Task InsertAfterOrphanCollectionIsDropped_DoesNotRouteToFreedPages()
    {
        using (var v1 = new EvoV1DbContext(_path))
        {
            await v1.A.InsertAsync(new EvoA { Name = "one" });
            await v1.SaveChangesAsync();
        }

        // This context does not declare A, so A is an orphan; dropping it explicitly frees its
        // pages. The free-space index must not keep advertising A's (now freed) data page.
        using (var onlyB = new EvoOnlyBDbContext(_path))
        {
            Assert.Equal(new[] { "evoas" }, onlyB.DropOrphanCollections());
            await onlyB.B.InsertAsync(new EvoB { Name = "two" });
            await onlyB.SaveChangesAsync();
        }

        using var check = new EvoOnlyBDbContext(_path);
        Assert.Equal("two", Assert.Single(await check.B.AsQueryable().ToListAsync()).Name);
        Assert.Empty(check.ListOrphanCollections());
    }

    // ── #348: opening a context must not drop the collections it does not declare ──

    [Fact]
    public async Task SubsetContext_Open_KeepsUndeclaredCollections()
    {
        using (var full = new EvoV2DbContext(_path))
        {
            await full.A.InsertAsync(new EvoA { Name = "a1" });
            await full.B.InsertAsync(new EvoB { Name = "b1" });
            await full.SaveChangesAsync();
        }

        // An older build / subset context that only knows A, used read-only.
        using (var subset = new EvoV1DbContext(_path))
        {
            Assert.Equal("a1", Assert.Single(await subset.A.AsQueryable().ToListAsync()).Name);
        }

        using var reopened = new EvoV2DbContext(_path);
        Assert.Equal("a1", Assert.Single(await reopened.A.AsQueryable().ToListAsync()).Name);
        Assert.Equal("b1", Assert.Single(await reopened.B.AsQueryable().ToListAsync()).Name);
    }

    [Fact]
    public async Task ContextOpen_KeepsCollectionsCreatedByEngine()
    {
        using (var engine = new BLiteEngine(_path))
        {
            var dyn = engine.GetOrCreateCollection("dynamic_col");
            await dyn.InsertAsync(dyn.CreateDocument(["_id", "v"], b => b.AddInt32("v", 7)));
        }

        using (var ctx = new EvoV1DbContext(_path))
        {
            await ctx.A.InsertAsync(new EvoA { Name = "a1" });
            await ctx.SaveChangesAsync();
        }

        using var check = new BLiteEngine(_path);
        Assert.Contains("dynamic_col", check.ListCollections());
        var docs = new List<BsonDocument>();
        await foreach (var d in check.GetOrCreateCollection("dynamic_col").FindAllAsync()) docs.Add(d);
        Assert.Single(docs);
    }

    [Fact]
    public async Task ListOrphanCollections_ReportsWithoutDropping()
    {
        using (var full = new EvoV2DbContext(_path))
        {
            await full.A.InsertAsync(new EvoA { Name = "a1" });
            await full.B.InsertAsync(new EvoB { Name = "b1" });
            await full.SaveChangesAsync();
        }

        using (var subset = new EvoV1DbContext(_path))
        {
            Assert.Equal(new[] { "evobs" }, subset.ListOrphanCollections());
            // Listing twice changes nothing.
            Assert.Equal(new[] { "evobs" }, subset.ListOrphanCollections());
        }

        using var reopened = new EvoV2DbContext(_path);
        Assert.Empty(reopened.ListOrphanCollections());
        Assert.Equal("b1", Assert.Single(await reopened.B.AsQueryable().ToListAsync()).Name);
    }

    [Fact]
    public async Task DropOrphanCollections_DropsUndeclaredAndReturnsNames()
    {
        using (var full = new EvoV2DbContext(_path))
        {
            await full.A.InsertAsync(new EvoA { Name = "a1" });
            await full.B.InsertAsync(new EvoB { Name = "b1" });
            await full.SaveChangesAsync();
        }

        using (var subset = new EvoV1DbContext(_path))
        {
            Assert.Equal(new[] { "evobs" }, subset.DropOrphanCollections());
            Assert.Empty(subset.ListOrphanCollections());
            Assert.Empty(subset.DropOrphanCollections());
            Assert.Equal("a1", Assert.Single(await subset.A.AsQueryable().ToListAsync()).Name);
        }

        using var reopened = new EvoV2DbContext(_path);
        Assert.Equal("a1", Assert.Single(await reopened.A.AsQueryable().ToListAsync()).Name);
        Assert.Empty(await reopened.B.AsQueryable().ToListAsync());
    }

    [Fact]
    public void OrphanCollectionApi_ThrowsWhenDisposed()
    {
        var ctx = new EvoV1DbContext(_path);
        ctx.Dispose();
        Assert.Throws<ObjectDisposedException>(() => ctx.ListOrphanCollections());
        Assert.Throws<ObjectDisposedException>(() => ctx.DropOrphanCollections());
    }
}
