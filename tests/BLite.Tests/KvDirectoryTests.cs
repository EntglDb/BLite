using BLite.Core;
using BLite.Core.Encryption;
using BLite.Core.KeyValue;
using BLite.Core.Storage;

namespace BLite.Tests;

/// <summary>
/// The directory of the key-value pages, when it needs more than one page (#361). With 8 KB pages
/// a directory page lists about 430 data pages, and a value of <see cref="ValueSize"/> bytes takes a
/// whole page, so the number of keys is the number of pages.
/// </summary>
public sealed class KvDirectoryTests : IDisposable
{
    private const int ValueSize = 7000;
    private const int KeyCount  = 1000;

    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"kvdir_{Guid.NewGuid():N}");

    public KvDirectoryTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best-effort */ }
    }

    private BLiteEngine Open(string kind, bool readOnly = false)
    {
        var path   = Path.Combine(_dir, "kv.db");
        var config = PageFileConfig.Small;
        if (readOnly) config = config with { Access = System.IO.MemoryMappedFiles.MemoryMappedFileAccess.Read };
        return kind switch
        {
            "encrypted"  => new BLiteEngine(path, CryptoOptions.FromMasterKey(new byte[32]), null, config),
            "multi-file" => new BLiteEngine(path, PageFileConfig.Server(path, config)),
            _            => new BLiteEngine(path, config),
        };
    }

    private static byte[] Value(int i, int version = 0)
    {
        var value = new byte[ValueSize];
        BitConverter.TryWriteBytes(value, i);
        BitConverter.TryWriteBytes(value.AsSpan(4), version);
        return value;
    }

    private static void AssertValue(BLiteEngine engine, int i, int version = 0)
    {
        var value = engine.KvStore.Get($"k{i}");
        Assert.True(value != null, $"k{i} is missing");
        Assert.Equal((i, version), (BitConverter.ToInt32(value, 0), BitConverter.ToInt32(value, 4)));
    }

    private void Fill(string kind, int count = KeyCount)
    {
        using var engine = Open(kind);
        for (int i = 0; i < count; i++) engine.KvStore.Set($"k{i}", Value(i));
    }

    private static List<uint> DirectoryPages(StorageEngine storage)
    {
        var pages = new List<uint>();
        var buf   = new byte[storage.PageSize];
        storage.ReadPage(0, null, buf);
        for (var id = PageHeader.ReadFrom(buf).KvRootPageId; id != 0; id = KvPage.GetNextPageId(buf))
        {
            pages.Add(id);
            storage.ReadPage(id, null, buf);
        }
        return pages;
    }

    /// <summary>
    /// Leaves the file as releases up to 5.4 wrote it: one directory page, and nothing about the
    /// data pages that did not fit. With <paramref name="keepPages"/> the other directory pages stay
    /// in the file, unlinked, as after a crash in the middle of a recovery.
    /// </summary>
    private void DropAllButFirstDirectoryPage(string kind, bool keepPages = false)
    {
        using var engine = Open(kind);
        var pages = DirectoryPages(engine.Storage);
        Assert.True(pages.Count > 1);

        var buf = new byte[engine.Storage.PageSize];
        engine.Storage.ReadPage(pages[0], null, buf);
        KvPage.SetNextPageId(buf, 0);
        engine.Storage.WritePageImmediate(pages[0], buf);

        if (keepPages) return;
        foreach (var id in pages.Skip(1))
            engine.Storage.WritePageImmediate(id, new byte[buf.Length]);
    }

    [Theory]
    [InlineData("single")]
    [InlineData("encrypted")]
    [InlineData("multi-file")]
    public void KeysBeyondTheFirstDirectoryPage_AreThereAfterReopening(string kind)
    {
        Fill(kind);

        using var engine = Open(kind);
        Assert.True(DirectoryPages(engine.Storage).Count >= 3);
        Assert.Equal(KeyCount, engine.KvStore.ScanKeys().Count());
        for (int i = 0; i < KeyCount; i++) AssertValue(engine, i);
    }

    [Fact]
    public void KeysInLaterDirectoryPages_AreUpdatedDeletedPurgedAndAdded()
    {
        Fill("single");
        using (var engine = Open("single"))
        {
            var kv = engine.KvStore;
            kv.Set("k900", Value(900, version: 1));
            Assert.True(kv.Delete("k901"));
            kv.PurgeExpired();
            kv.PurgeExpired();
            var batch = kv.Batch();
            for (int i = KeyCount; i < KeyCount + 100; i++) batch.Set($"k{i}", Value(i));
            batch.Delete("k902").Execute();
        }

        using var reopened = Open("single");
        Assert.Null(reopened.KvStore.Get("k901"));
        Assert.Null(reopened.KvStore.Get("k902"));
        Assert.Equal(KeyCount + 98, reopened.KvStore.ScanKeys().Count());
        for (int i = 0; i < KeyCount + 100; i++)
            if (i is not (901 or 902)) AssertValue(reopened, i, version: i == 900 ? 1 : 0);
    }

    [Theory]
    [InlineData("single", false)]
    [InlineData("single", true)]
    [InlineData("encrypted", false)]
    [InlineData("multi-file", false)]
    public void PagesLostByAnEarlierRelease_AreFoundAgain(string kind, bool interruptedRecovery)
    {
        Fill(kind);
        DropAllButFirstDirectoryPage(kind, interruptedRecovery);

        // The first open finds them, the second reads them from the directory.
        for (int open = 0; open < 2; open++)
        {
            using var engine = Open(kind);
            Assert.True(DirectoryPages(engine.Storage).Count >= 3);
            Assert.Equal(KeyCount, engine.KvStore.ScanKeys().Count());
            for (int i = 0; i < KeyCount; i++) AssertValue(engine, i);
        }
    }

    [Fact]
    public void PagesLostByAnEarlierRelease_AreReadableInAReadOnlyDatabase()
    {
        Fill("single");
        DropAllButFirstDirectoryPage("single");

        using var engine = Open("single", readOnly: true);
        Assert.Single(DirectoryPages(engine.Storage));
        for (int i = 0; i < KeyCount; i++) AssertValue(engine, i);
    }

    [Fact]
    public void KeySetAgainAfterItWasLost_KeepsItsNewerEntry()
    {
        Fill("single");
        DropAllButFirstDirectoryPage("single");

        using (var engine = Open("single"))
        {
            var storage = engine.Storage;
            var expired = DateTime.UtcNow.AddMinutes(-1).Ticks;

            // Set again in a page of the directory, as an earlier release did where it had room.
            var first = DirectoryPages(storage)[0];
            var buf   = new byte[storage.PageSize];
            storage.ReadPage(first, null, buf);
            var slot   = KvPage.SlotAt((ReadOnlySpan<byte>)buf, 0);
            var listed = BitConverter.ToUInt32(KvPage.GetValueSpan(buf, slot));
            AddEntry(storage, listed, "k997", BitConverter.GetBytes(1L), 0);
            AddEntry(storage, listed, "k996", BitConverter.GetBytes(1L), expired);

            // Set again in later pages, which were lost in their turn.
            AddEntry(storage, NewPage(storage), "k999", BitConverter.GetBytes(1L), 0);
            AddEntry(storage, NewPage(storage), "k999", BitConverter.GetBytes(2L), 0);
            AddEntry(storage, NewPage(storage), "k998", BitConverter.GetBytes(1L), expired);
        }
        DropAllButFirstDirectoryPage("single");

        for (int open = 0; open < 2; open++)
        {
            using var engine = Open("single");
            Assert.Equal(1L, BitConverter.ToInt64(engine.KvStore.Get("k997")!));
            Assert.Equal(2L, BitConverter.ToInt64(engine.KvStore.Get("k999")!));
            Assert.Null(engine.KvStore.Get("k996"));
            Assert.Null(engine.KvStore.Get("k998"));
            Assert.Equal(KeyCount - 2, engine.KvStore.ScanKeys().Count());
            engine.KvStore.PurgeExpired();
            Assert.Null(engine.KvStore.Get("k996"));
            Assert.Null(engine.KvStore.Get("k998"));
        }
    }

    private static uint NewPage(StorageEngine storage)
    {
        var id  = storage.AllocatePage();
        var buf = new byte[storage.PageSize];
        KvPage.Initialize(buf, id);
        storage.WritePageImmediate(id, buf);
        return id;
    }

    private static void AddEntry(StorageEngine storage, uint pageId, string key, byte[] value, long expiryTicks)
    {
        var buf = new byte[storage.PageSize];
        storage.ReadPage(pageId, null, buf);
        Assert.True(KvPage.TryInsert(buf, System.Text.Encoding.UTF8.GetBytes(key), value, expiryTicks));
        storage.WritePageImmediate(pageId, buf);
    }
}
