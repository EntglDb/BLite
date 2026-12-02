using System.Reflection;
using BLite.Bson;
using BLite.Core.Storage;
using BLite.Core.Transactions;
using BLite.Shared;
using Microsoft.Win32.SafeHandles;

namespace BLite.Tests;

/// <summary>
/// When the WAL is synced to disk (#260). <see cref="FileStream.FlushAsync(CancellationToken)"/>, which
/// every commit calls, hands the records to the OS and does not sync, so a power loss could drop a
/// commit while a page it freed stayed freed in the page file. A power loss cannot be simulated
/// here; these tests record the calls the WAL makes on its stream and check their order:
/// <list type="bullet">
/// <item><description><see cref="WalSyncMode.Normal"/> (the default) acknowledges a commit without a
/// sync, as before, so commit latency is unchanged;</description></item>
/// <item><description><see cref="WalSyncMode.EveryCommit"/> syncs every commit before acknowledging
/// it;</description></item>
/// <item><description>in every mode the WAL is synced before a freed page reaches the page file,
/// before a checkpoint copies pages and truncates the WAL, and on a clean close.</description></item>
/// </list>
/// The WAL crash test (<c>Oracles/WalCrashTests</c>) checks what survives each crash point.
/// </summary>
public sealed class WalCommitSyncTests : IDisposable
{
    private const BindingFlags Private = BindingFlags.NonPublic | BindingFlags.Instance;
    private static readonly FieldInfo s_engineWal = typeof(StorageEngine).GetField("_wal", Private)!;
    private static readonly FieldInfo s_enginePageFile = typeof(StorageEngine).GetField("_pageFile", Private)!;
    private static readonly FieldInfo s_walStream = typeof(WriteAheadLog).GetField("_walStream", Private)!;
    private static readonly FieldInfo s_firstFreePage = typeof(PageFile).GetField("_firstFreePageId", Private)!;

    private readonly string _dir;

    public WalCommitSyncTests()
    {
        _dir = Path.Combine(Path.GetTempPath(), $"blite_walsync_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_dir);
    }

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { }
    }

    /// <summary>Opens a context whose WAL writes through a <see cref="RecordingWalStream"/>.</summary>
    private (TestDbContext Db, RecordingWalStream Wal) OpenRecorded(WalSyncMode? mode = null)
    {
        var config = mode is { } m ? PageFileConfig.Default with { WalSync = m } : PageFileConfig.Default;
        var db = new TestDbContext(Path.Combine(_dir, "db.blite"), config);
        var wal = (WriteAheadLog)s_engineWal.GetValue(db.Storage)!;
        var original = (FileStream)s_walStream.GetValue(wal)!;
        original.Flush();
        var recording = new RecordingWalStream(original.SafeFileHandle, original.Position);
        // Both streams share the handle: the WAL disposes the new one, the old one must not close it.
        GC.SuppressFinalize(original);
        s_walStream.SetValue(wal, recording);
        return (db, recording);
    }

    private static int Count(RecordingWalStream wal, string e) => wal.Events.Count(x => x == e);

    private static void AssertSyncedAfterLastWrite(RecordingWalStream wal, string what)
    {
        var events = wal.Events;
        var lastWrite = events.FindLastIndex(e => e is "write" or "set-length");
        Assert.True(lastWrite >= 0, $"{what}: nothing was written to the WAL");
        var lastSync = events.FindLastIndex(e => e == "sync");
        Assert.True(lastSync > lastWrite,
            $"{what} returned before the WAL was synced to disk; WAL calls: {string.Join(", ", events)}");
    }

    private static User NewUser(string name = "a") => new() { Id = ObjectId.NewObjectId(), Name = name, Age = 1 };

    [Fact]
    public async Task Default_Mode_Is_Normal_And_Acknowledges_Commits_Without_Syncing()
    {
        Assert.Equal(WalSyncMode.Normal, default(PageFileConfig).WalSync);
        Assert.Equal(WalSyncMode.Normal, PageFileConfig.Default.WalSync);

        var (db, wal) = OpenRecorded();
        using (db)
        {
            for (int i = 0; i < 10; i++)
                await db.Users.InsertAsync(NewUser());
            using (var tx = await db.BeginTransactionAsync())
            {
                await db.Users.InsertAsync(NewUser(), tx);
                await tx.CommitAsync();
            }

            Assert.Contains("write", wal.Events);
            Assert.Equal(0, Count(wal, "sync"));
        }
    }

    [Fact]
    public async Task EveryCommit_Mode_Syncs_Each_AutoCommit_Before_It_Returns()
    {
        var (db, wal) = OpenRecorded(WalSyncMode.EveryCommit);
        using (db)
        {
            for (int i = 0; i < 10; i++)
            {
                var before = Count(wal, "sync");
                await db.Users.InsertAsync(NewUser());
                Assert.True(Count(wal, "sync") > before, $"insert {i} was not synced");
                AssertSyncedAfterLastWrite(wal, $"InsertAsync {i}");
            }
        }
    }

    [Fact]
    public async Task EveryCommit_Mode_Syncs_A_Transaction_Before_CommitAsync_Returns()
    {
        var (db, wal) = OpenRecorded(WalSyncMode.EveryCommit);
        using (db)
        {
            using var tx = await db.BeginTransactionAsync();
            await db.Users.InsertAsync(NewUser("a"), tx);
            await db.Users.InsertAsync(NewUser("b"), tx);
            wal.Events.Clear();

            await tx.CommitAsync();

            AssertSyncedAfterLastWrite(wal, "CommitAsync");
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Default_Mode_Syncs_The_Wal_Before_A_Freed_Page_Reaches_The_Page_File(bool explicitTransaction)
    {
        var (db, wal) = OpenRecorded();
        using (db)
        {
            // An overflow chain whose pages are checkpointed: the WAL holds no image of them, so
            // deleting the document frees them straight into the page file when the delete commits.
            var big = new User { Id = ObjectId.NewObjectId(), Name = new string('x', 60_000), Age = 1 };
            await db.Users.InsertAsync(big);
            await db.CheckpointAsync();

            var pageFile = (PageFile)s_enginePageFile.GetValue(db.Storage)!;
            var freeHeadBefore = (uint)s_firstFreePage.GetValue(pageFile)!;
            var freeHeadAtFirstSync = (uint?)null;
            wal.OnSync = () => freeHeadAtFirstSync ??= (uint)s_firstFreePage.GetValue(pageFile)!;
            wal.Events.Clear();

            if (explicitTransaction)
            {
                using var tx = await db.BeginTransactionAsync();
                await db.Users.DeleteAsync(big.Id, tx);
                await tx.CommitAsync();
            }
            else
            {
                await db.Users.DeleteAsync(big.Id);
            }

            Assert.NotEqual(freeHeadBefore, (uint)s_firstFreePage.GetValue(pageFile)!); // pages were freed
            AssertSyncedAfterLastWrite(wal, "a delete that frees pages");
            Assert.Equal(freeHeadBefore, freeHeadAtFirstSync); // synced before the first free
        }
    }

    [Fact]
    public async Task Default_Mode_Syncs_The_Wal_Before_A_Checkpoint_Copies_Pages_And_Syncs_The_Truncation()
    {
        var (db, wal) = OpenRecorded();
        using (db)
        {
            await db.Users.InsertAsync(NewUser());
            Assert.Equal(0, Count(wal, "sync"));
            wal.Events.Clear();

            await db.CheckpointAsync();

            var firstSync = wal.Events.IndexOf("sync");
            var truncation = wal.Events.IndexOf("set-length");
            Assert.True(truncation >= 0, $"the checkpoint did not truncate the WAL; WAL calls: {string.Join(", ", wal.Events)}");
            Assert.True(firstSync >= 0 && firstSync < truncation,
                $"the WAL must be synced before the checkpoint copies its pages; WAL calls: {string.Join(", ", wal.Events)}");
            AssertSyncedAfterLastWrite(wal, "CheckpointAsync");
        }
    }

    [Fact]
    public async Task EveryCommit_Mode_Syncs_The_Truncation()
    {
        var (db, wal) = OpenRecorded(WalSyncMode.EveryCommit);
        using (db)
        {
            await db.Users.InsertAsync(NewUser());
            wal.Events.Clear();

            await db.CheckpointAsync();

            Assert.Contains("set-length", wal.Events);
            AssertSyncedAfterLastWrite(wal, "CheckpointAsync");
        }
    }

    /// <summary>
    /// Past MaxWalSize every commit requests a checkpoint, and a checkpoint that waits for the
    /// disk always has commits land during it, so it never drained the WAL: no truncation, and a
    /// sync after every commit. The checkpoint finishes under the commit lock instead, so the WAL
    /// keeps truncating and syncs stay at a few per checkpoint.
    /// </summary>
    [Fact]
    public async Task Default_Mode_Keeps_Truncating_Past_MaxWalSize_Without_A_Sync_Per_Commit()
    {
        var (db, wal) = OpenRecorded();
        using (db)
        {
            // Each commit writes whole pages to the WAL, so a few thousand fill MaxWalSize (16 MB)
            // several times. Before the fix the WAL stopped truncating after the first time.
            int inserted = 0;
            while (Count(wal, "set-length") < 3 && inserted < 20_000)
                await db.Users.InsertAsync(NewUser("user-" + inserted++));

            var truncations = Count(wal, "set-length");
            var syncs = Count(wal, "sync");
            Assert.True(truncations >= 3, $"the WAL was truncated {truncations} times in {inserted} commits");
            // A few syncs per checkpoint, never one per commit.
            Assert.True(syncs * 10 < inserted, $"{syncs} syncs for {truncations} truncations in {inserted} commits");
        }
    }

    [Fact]
    public async Task Default_Mode_Syncs_The_Wal_On_A_Clean_Close()
    {
        var (db, wal) = OpenRecorded();
        await db.Users.InsertAsync(NewUser());
        Assert.Equal(0, Count(wal, "sync"));

        db.Dispose();

        AssertSyncedAfterLastWrite(wal, "Dispose");
    }

    /// <summary>
    /// An unbuffered stream over the WAL's handle that records, in order, each write it passes to
    /// the OS, each truncation, each flush that only hands bytes to the OS (<c>flush</c>) and each
    /// flush to disk (<c>sync</c>).
    /// </summary>
    private sealed class RecordingWalStream : FileStream
    {
        private readonly object _gate = new();
        private readonly List<string> _events = new();

        public RecordingWalStream(SafeFileHandle handle, long position) : base(handle, FileAccess.ReadWrite, bufferSize: 0)
        {
            Position = position;
        }

        public List<string> Events
        {
            get { lock (_gate) return _events; }
        }

        /// <summary>Called before each sync, to observe the state the sync is ordered against.</summary>
        public Action? OnSync { get; set; }

        private void Add(string e)
        {
            lock (_gate) _events.Add(e);
        }

        // FileStream routes a derived stream's span writes through the array overload, so the
        // array overload is the one that reaches the OS.
        public override void Write(ReadOnlySpan<byte> buffer)
        {
            var copy = buffer.ToArray();
            Write(copy, 0, copy.Length);
        }

        public override void Write(byte[] buffer, int offset, int count)
        {
            base.Write(buffer, offset, count);
            Add("write");
        }

        public override void WriteByte(byte value) => Write(new[] { value });

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            Write(buffer.Span);
            return ValueTask.CompletedTask;
        }

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
        {
            Write(buffer, offset, count);
            return Task.CompletedTask;
        }

        public override void SetLength(long value)
        {
            base.SetLength(value);
            Add("set-length");
        }

        public override void Flush() => Flush(false);

        public override void Flush(bool flushToDisk)
        {
            if (flushToDisk) OnSync?.Invoke();
            base.Flush(flushToDisk);
            Add(flushToDisk ? "sync" : "flush");
        }

        public override Task FlushAsync(CancellationToken cancellationToken)
        {
            Add("flush");
            return base.FlushAsync(cancellationToken);
        }
    }
}
