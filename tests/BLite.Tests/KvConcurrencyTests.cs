using BLite.Core;
using BLite.Core.KeyValue;

namespace BLite.Tests;

/// <summary>The key-value store used by several threads at the same time.</summary>
public sealed class KvConcurrencyTests : IDisposable
{
    private readonly string _path = Path.Combine(Path.GetTempPath(), $"kvconc_{Guid.NewGuid():N}.db");

    public void Dispose()
    {
        File.Delete(_path);
        File.Delete(Path.ChangeExtension(_path, ".wal"));
    }

    [Fact]
    public void DeletedKeys_DoNotComeBack_WhenAnotherThreadWrites()
    {
        // Few keys at a time, so that both threads change the same page.
        const int rounds = 20, perRound = 100, count = rounds * perRound;
        using (var engine = new BLiteEngine(_path))
        {
            var kv = engine.KvStore;
            for (int r = 0; r < rounds; r++)
            {
                for (int i = 0; i < perRound; i++) kv.Set($"deleted{r}-{i}", new byte[20]);
                using var start = new Barrier(2);
                Parallel.Invoke(
                    () => { start.SignalAndWait(); for (int i = 0; i < perRound; i++) kv.Set($"added{r}-{i}", new byte[20]); },
                    () => { start.SignalAndWait(); for (int i = 0; i < perRound; i++) kv.Delete($"deleted{r}-{i}"); });
            }
        }

        using var reopened = new BLiteEngine(_path);
        Assert.Empty(reopened.KvStore.ScanKeys("deleted"));
        Assert.Equal(count, reopened.KvStore.ScanKeys("added").Count());
    }

    [Fact]
    public async Task KeyBeingUpdated_IsNeverMissing()
    {
        using var engine = new BLiteEngine(_path);
        var kv = engine.KvStore;
        kv.Set("key", BitConverter.GetBytes(0));

        var missing = await ReadWhile(
            () => { for (int i = 1; i <= 5000; i++) kv.Set("key", BitConverter.GetBytes(i)); },
            () => kv.Get("key") is null || !kv.Exists("key"));

        Assert.Equal(0, missing);
        Assert.Equal(5000, BitConverter.ToInt32(kv.Get("key")!));
    }

    [Fact]
    public async Task Purge_DoesNotDisturbReaders()
    {
        const int count = 300;
        using var engine = new BLiteEngine(_path);
        var kv = engine.KvStore;
        for (int i = 0; i < count; i++)
        {
            kv.Set($"removed{i}", new byte[8]);
            kv.Set($"key{i}", BitConverter.GetBytes(i));
        }

        var next  = 0;
        var wrong = await ReadWhile(
            () =>
            {
                for (int i = 0; i < count; i++) { kv.Delete($"removed{i}"); kv.PurgeExpired(); }
            },
            () =>
            {
                var i = next++ % count;
                return kv.Get($"key{i}") is not { Length: 4 } value || BitConverter.ToInt32(value) != i;
            });

        Assert.Equal(0, wrong);
    }

    /// <summary>Repeats <paramref name="isWrong"/> on another thread while <paramref name="write"/>
    /// runs, and returns how many times it was true.</summary>
    private static async Task<int> ReadWhile(Action write, Func<bool> isWrong)
    {
        using var started = new ManualResetEventSlim();
        var done   = false;
        var reader = Task.Run(() =>
        {
            var count = 0;
            do
            {
                if (isWrong()) count++;
                started.Set();
            }
            while (!Volatile.Read(ref done));
            return count;
        });

        started.Wait();
        try { write(); }
        finally { Volatile.Write(ref done, true); }
        return await reader;
    }
}
