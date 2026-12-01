using System.Collections.Concurrent;
using BLite.Bson;
using BLite.Core;
using BLite.Core.Storage;

namespace BLite.Tests;

/// <summary>
/// Regression for #325: in collection-per-file mode each collection has its own free-space
/// index, and the commit/rollback handlers that update it run when the caller commits, outside
/// the collection lock. Concurrent explicit transactions on one collection must not corrupt it.
/// </summary>
public class CollectionPerFileConcurrentTransactionTests : IDisposable
{
    // Concurrent explicit transactions on one collection can still overwrite each other's
    // pages (#304); if that hits a split of the primary index, the tree can be left with a
    // cycle and a later lookup never returns. Each round therefore uses a new database whose
    // collection stays below one B-tree node (BTreeIndex.MaxEntriesPerNode = 64), so the
    // primary index never splits and only the free-space index is under test.
    private const int Writers = 8;
    private const int TransactionsPerWriter = 7;
    // The race needs two writers to meet inside the free-space index, which one short round
    // does not always produce on a small runner, so the test runs rounds until it does.
    private const int Rounds = 200;

    private readonly string _tempDir;

    public CollectionPerFileConcurrentTransactionTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), $"blite_cpf_txn_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_tempDir);
    }

    public void Dispose()
    {
        try { Directory.Delete(_tempDir, recursive: true); } catch { /* best-effort */ }
    }

    [Fact]
    public async Task ConcurrentExplicitTransactions_OnOneCollection_DoNotCorruptFreeSpaceIndex()
    {
        var errors = new ConcurrentQueue<Exception>();
        for (int round = 0; round < Rounds && errors.IsEmpty; round++)
        {
            var start = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var dbPath = Path.Combine(_tempDir, $"round{round}", "server.db");
            Directory.CreateDirectory(Path.GetDirectoryName(dbPath)!);
            using var engine = new BLiteEngine(dbPath, PageFileConfig.Server(dbPath));
            var col = engine.GetOrCreateCollection("items", BsonIdType.Int32);

            var tasks = Enumerable.Range(0, Writers).Select(w => Task.Run(async () =>
            {
                await start.Task;
                for (int i = 0; i < TransactionsPerWriter; i++)
                {
                    try
                    {
                        using var txn = await engine.BeginTransactionAsync();
                        int id = w * TransactionsPerWriter + i + 1;
                        await col.InsertAsync(col.CreateDocument(["_id", "v"], b => b
                            .AddId((BsonId)id)
                            .AddInt32("v", id)), txn);
                        await txn.CommitAsync();
                    }
                    // A rejected commit of two transactions that wrote the same page (write-write
                    // conflict detection, #304) is expected and retryable; it is not this defect.
                    catch (Exception ex) when (ex.GetType().Name != "BLiteTransactionConflictException")
                    {
                        errors.Enqueue(ex);
                    }
                    catch
                    {
                    }
                }
            })).ToArray();

            start.SetResult();
            await Task.WhenAll(tasks);
        }

        Assert.True(errors.IsEmpty,
            $"{errors.Count} transactions failed; first: {errors.FirstOrDefault()}");
    }
}
