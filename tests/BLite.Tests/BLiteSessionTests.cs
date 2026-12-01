using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using BLite.Bson;
using BLite.Core;
using BLite.Core.Storage;

namespace BLite.Tests;

/// <summary>
/// Tests for <see cref="BLiteSession"/> — the per-client session abstraction that
/// enables concurrent, independent transaction contexts on a shared <see cref="BLiteEngine"/>.
/// </summary>
public class BLiteSessionTests : IDisposable
{
    private readonly string _dbPath;
    private readonly BLiteEngine _engine;

    public BLiteSessionTests()
    {
        _dbPath = System.IO.Path.Combine(System.IO.Path.GetTempPath(), $"blite_session_{Guid.NewGuid()}.db");
        _engine = new BLiteEngine(_dbPath);
    }

    public void Dispose()
    {
        _engine.Dispose();
        TryDelete(_dbPath);
        TryDelete(System.IO.Path.ChangeExtension(_dbPath, ".wal"));
    }

    private static void TryDelete(string path)
    {
        try { if (System.IO.File.Exists(path)) System.IO.File.Delete(path); } catch { }
    }

    // ─────────────────────────────────────────────────────────────────────────
    // 1. Basic session lifecycle
    // ─────────────────────────────────────────────────────────────────────────

    [Fact]
    public void OpenSession_ReturnsNewSession()
    {
        using var session = _engine.OpenSession();
        Assert.NotNull(session);
    }

    [Fact]
    public void OpenSession_ReturnsIndependentInstances()
    {
        using var s1 = _engine.OpenSession();
        using var s2 = _engine.OpenSession();
        Assert.NotSame(s1, s2);
    }

    [Fact]
    public void Dispose_RollsBackActiveTransaction()
    {
        var session = _engine.OpenSession();
        var txn = session.BeginTransaction();
        Assert.NotNull(txn);

        // Dispose without committing → should roll back
        session.Dispose();

        // Subsequent call should throw ObjectDisposedException
        Assert.Throws<ObjectDisposedException>(() => session.BeginTransaction());
    }

    [Fact]
    public void Dispose_CalledTwice_DoesNotThrow()
    {
        var session = _engine.OpenSession();
        session.Dispose();
        session.Dispose(); // second Dispose should be a no-op
    }

    // ─────────────────────────────────────────────────────────────────────────
    // 2. Per-session transaction isolation
    // ─────────────────────────────────────────────────────────────────────────

    [Fact]
    public async Task BeginTransaction_TwoSessions_HaveIndependentTransactionIds()
    {
        using var s1 = _engine.OpenSession();
        using var s2 = _engine.OpenSession();

        var t1 = await s1.BeginTransactionAsync();
        var t2 = await s2.BeginTransactionAsync();

        Assert.NotEqual(t1.TransactionId, t2.TransactionId);
    }

    [Fact]
    public async Task CommittingOneSession_DoesNotAffectOtherSessionsTransaction()
    {
        using var s1 = _engine.OpenSession();
        using var s2 = _engine.OpenSession();

        await s1.BeginTransactionAsync();
        await s2.BeginTransactionAsync();

        // Commit session 1 — session 2's transaction must remain active
        await s1.CommitAsync();
        Assert.NotNull(s2.CurrentTransaction);
    }

    [Fact]
    public async Task RollingBackOneSession_DoesNotAffectOtherSessions()
    {
        using var s1 = _engine.OpenSession();
        using var s2 = _engine.OpenSession();

        await s1.BeginTransactionAsync();
        var t2 = await s2.BeginTransactionAsync();

        s1.Rollback();

        Assert.Equal(t2.TransactionId, s2.CurrentTransaction!.TransactionId);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // 2b. Rollback completes before it returns (#307)
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Runs <paramref name="rollback"/> on 300 transactions while another task keeps committing
    /// to a second collection, and counts the transactions that are still
    /// <see cref="BLite.Core.Transactions.TransactionState.Active"/> when the rollback call has
    /// returned. Without the fix Rollback() dropped the ValueTask, and the WAL abort record,
    /// the state change and the free-space-index restore ran later: 59–85 of 300 under load.
    /// </summary>
    private async Task<int> CountTransactionsStillActiveAfterRollback(Func<BLiteSession, Task> rollback)
    {
        var doc = _engine.CreateDocument(["name"], b => b.AddString("name", "rolled back"));
        using var stop = new System.Threading.CancellationTokenSource();
        var load = Task.Run(async () =>
        {
            var other = _engine.GetOrCreateCollection("load");
            while (!stop.IsCancellationRequested)
            {
                var txn = _engine.BeginTransaction();
                await other.InsertAsync(_engine.CreateDocument(["n"], b => b.AddInt32("n", 1)), txn);
                await txn.CommitAsync();
            }
        });

        int stillActive = 0;
        try
        {
            for (int i = 0; i < 300; i++)
            {
                using var session = _engine.OpenSession();
                var txn = session.BeginTransaction();
                await session.InsertAsync("orders", doc);
                await rollback(session);
                if (txn.State != BLite.Core.Transactions.TransactionState.Aborted) stillActive++;
            }
        }
        finally
        {
            stop.Cancel();
            await load;
        }
        return stillActive;
    }

    [Fact]
    public async Task RollbackAsync_TransactionIsAborted_WhenItReturns()
    {
        var stillActive = await CountTransactionsStillActiveAfterRollback(s => s.RollbackAsync().AsTask());
        Assert.Equal(0, stillActive);
    }

    [Fact]
    public async Task Rollback_TransactionIsAborted_WhenItReturns()
    {
        var stillActive = await CountTransactionsStillActiveAfterRollback(s => { s.Rollback(); return Task.CompletedTask; });
        Assert.Equal(0, stillActive);
    }

    [Fact]
    public async Task Dispose_TransactionIsAborted_WhenItReturns()
    {
        var stillActive = await CountTransactionsStillActiveAfterRollback(s => { s.Dispose(); return Task.CompletedTask; });
        Assert.Equal(0, stillActive);
    }

    [Fact]
    public async Task RollbackAsync_DiscardsTheWrites_AndClearsCurrentTransaction()
    {
        using var session = _engine.OpenSession();
        session.BeginTransaction();
        var doc = _engine.CreateDocument(["name"], b => b.AddString("name", "gone"));
        var id = await session.InsertAsync("orders", doc);

        await session.RollbackAsync();

        Assert.Null(session.CurrentTransaction);
        Assert.Null(await session.FindByIdAsync("orders", id));
        // The session is usable again: a new transaction can be started and committed.
        session.BeginTransaction();
        var id2 = await session.InsertAsync("orders", doc);
        await session.CommitAsync();
        Assert.NotNull(await session.FindByIdAsync("orders", id2));
    }

    [Fact]
    public async Task RollbackAsync_WithoutTransaction_IsANoOp()
    {
        using var session = _engine.OpenSession();
        await session.RollbackAsync();
        session.Rollback();
        Assert.Null(session.CurrentTransaction);
    }

    [Fact]
    public async Task RollbackAsync_CalledTwice_RollsBackOnce()
    {
        using var session = _engine.OpenSession();
        var txn = session.BeginTransaction();
        var first = session.RollbackAsync();
        var second = session.RollbackAsync();   // nothing left to roll back
        await first;
        await second;
        Assert.Equal(BLite.Core.Transactions.TransactionState.Aborted, txn.State);
    }

    [Fact]
    public async Task RollbackAsync_CancelledToken_Throws_AndLeavesTheTransactionActive()
    {
        using var session = _engine.OpenSession();
        var txn = session.BeginTransaction();
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => session.RollbackAsync(cts.Token).AsTask());

        Assert.Same(txn, session.CurrentTransaction);
        Assert.Equal(BLite.Core.Transactions.TransactionState.Active, txn.State);
        await session.RollbackAsync();
        Assert.Equal(BLite.Core.Transactions.TransactionState.Aborted, txn.State);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // 3. CRUD via sessions — Insert / FindById / UpdateAsync / Delete
    // ─────────────────────────────────────────────────────────────────────────

    [Fact]
    public async Task Insert_AndFindById_RoundTrip()
    {
        using var session = _engine.OpenSession();

        var doc = _engine.CreateDocument(["name", "value"], b => b
            .AddString("name", "Alice")
            .AddInt32("value", 42));

        var id = await session.InsertAsync("users", doc);
        var found = await session.FindByIdAsync("users", id);

        Assert.NotNull(found);
    }

    [Fact]
    public async Task Update_PersistsChange()
    {
        using var session = _engine.OpenSession();

        var doc = _engine.CreateDocument(["name"], b => b.AddString("name", "Bob"));
        var id = await session.InsertAsync("persons", doc);

        var updated = _engine.CreateDocument(["name"], b => b.AddString("name", "Robert"));
        var result = await session.UpdateAsync("persons", id, updated);

        Assert.True(result);
    }

    [Fact]
    public async Task Delete_RemovesDocument()
    {
        using var session = _engine.OpenSession();

        var doc = _engine.CreateDocument(["tag"], b => b.AddString("tag", "temp"));
        var id = await session.InsertAsync("tags", doc);

        var deleted = await session.DeleteAsync("tags", id);
        Assert.True(deleted);

        var found = await session.FindByIdAsync("tags", id);
        Assert.Null(found);
    }

    [Fact]
    public async Task FindAll_ReturnsInsertedDocuments()
    {
        using var session = _engine.OpenSession();

        await session.InsertAsync("items", _engine.CreateDocument(["x"], b => b.AddInt32("x", 1)));
        await session.InsertAsync("items", _engine.CreateDocument(["x"], b => b.AddInt32("x", 2)));
        await session.InsertAsync("items", _engine.CreateDocument(["x"], b => b.AddInt32("x", 3)));

        var all = (await session.FindAllAsync("items").ToListAsync());
        Assert.Equal(3, all.Count);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // 4. Multiple concurrent sessions on the same collection
    // ─────────────────────────────────────────────────────────────────────────

    [Fact]
    public async Task TwoSessions_WriteToSameCollection_BothCommit()
    {
        using var s1 = _engine.OpenSession();
        using var s2 = _engine.OpenSession();

        var id1 = await s1.InsertAsync("messages", _engine.CreateDocument(["author"], b => b.AddString("author", "Alice")));
        var id2 = await s2.InsertAsync("messages", _engine.CreateDocument(["author"], b => b.AddString("author", "Bob")));

        // Both sessions should have committed successfully
        Assert.False(id1.IsEmpty);
        Assert.False(id2.IsEmpty);
        Assert.NotEqual(id1, id2);
    }

    [Fact]
    public async Task WrittenBySessionA_VisibleToSessionBAfterCommit()
    {
        using var s1 = _engine.OpenSession();

        var id = await s1.InsertAsync("notes", _engine.CreateDocument(["msg"], b => b.AddString("msg", "hello")));
        // Open s2 after s1 has already committed
        using var s2 = _engine.OpenSession();
        var found = await s2.FindByIdAsync("notes", id);

        Assert.NotNull(found);
    }

    [Fact]
    public async Task ConcurrentAsyncSessions_AllInsertSuccessfully()
    {
        const int sessionCount = 10;
        const string coll = "concurrent";

        // Pre-register the key before spawning concurrent tasks to avoid any
        // dictionary-growth races in the global C-BSON key map.
        _engine.RegisterKeys(["n"]);

        var tasks = Enumerable.Range(0, sessionCount).Select(async i =>
        {
            using var session = _engine.OpenSession();
            var doc = _engine.CreateDocument(["n"], b => b.AddInt32("n", i));
            return await session.InsertAsync(coll, doc);
        });

        var ids = await Task.WhenAll(tasks);

        // All IDs must be distinct
        Assert.Equal(sessionCount, ids.Distinct().Count());
    }

    // ─────────────────────────────────────────────────────────────────────────
    // 5. Manual transaction scoping across operations
    // ─────────────────────────────────────────────────────────────────────────

    [Fact]
    public async Task ManualTransaction_RollbackPreventsVisibility()
    {
        using var session = _engine.OpenSession();
        using var reader = _engine.OpenSession();

        var col = session.GetOrCreateCollection("kv");
        var txn = await session.BeginTransactionAsync();
        var doc = _engine.CreateDocument(["k"], b => b.AddInt32("k", 99));
        var id = await col.InsertAsync(doc, txn);
        await txn.RollbackAsync();

        // After rollback the document must not be visible from another session
        var found = await reader.FindByIdAsync("kv", id);
        Assert.Null(found);
    }

    [Fact]
    public async Task ManualTransaction_CommitMakesChangesVisible()
    {
        using var writer = _engine.OpenSession();
        using var reader = _engine.OpenSession();

        var col = writer.GetOrCreateCollection("shared");
        await writer.BeginTransactionAsync();
        var doc = _engine.CreateDocument(["v"], b => b.AddInt32("v", 7));
        var id = await col.InsertAsync(doc);
        await writer.CommitAsync();

        var found = await reader.FindByIdAsync("shared", id);
        Assert.NotNull(found);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // 6. Bulk operations
    // ─────────────────────────────────────────────────────────────────────────

    [Fact]
    public async Task InsertBulk_AndFindAll_ReturnCorrectCount()
    {
        using var session = _engine.OpenSession();

        var docs = Enumerable.Range(0, 20)
            .Select(i => _engine.CreateDocument(["i"], b => b.AddInt32("i", i)))
            .ToList();

        var ids = await session.InsertBulkAsync("bulk_coll", docs);

        Assert.Equal(20, ids.Count);
        Assert.Equal(20, (await session.FindAllAsync("bulk_coll").ToListAsync()).Count);
    }

    [Fact]
    public async Task InsertBulkAsync_InsertsAllDocuments()
    {
        using var session = _engine.OpenSession();

        var docs = Enumerable.Range(0, 5)
            .Select(i => _engine.CreateDocument(["z"], b => b.AddInt32("z", i)))
            .ToList();

        var ids = await session.InsertBulkAsync("async_bulk", docs);

        Assert.Equal(5, ids.Count);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // 7. Session with Server-mode (PageFileConfig.Server) engine
    // ─────────────────────────────────────────────────────────────────────────

    [Fact]
    public async Task ServerModeEngine_SessionInsertAndRead_Works()
    {
        var dir = System.IO.Path.Combine(System.IO.Path.GetTempPath(), $"blite_srv_{Guid.NewGuid()}");
        System.IO.Directory.CreateDirectory(dir);
        var dbPath = System.IO.Path.Combine(dir, "srv.db");

        try
        {
            var config = PageFileConfig.Server(dbPath);
            using var engine = new BLiteEngine(dbPath, config);

            using var s1 = engine.OpenSession();
            using var s2 = engine.OpenSession();

            var id1 = await s1.InsertAsync("events",
                engine.CreateDocument(["payload"], b => b.AddString("payload", "event-1")));
            var id2 = await s2.InsertAsync("events",
                engine.CreateDocument(["payload"], b => b.AddString("payload", "event-2")));

            var found1 = await s2.FindByIdAsync("events", id1);
            var found2 = await s1.FindByIdAsync("events", id2);

            Assert.NotNull(found1);
            Assert.NotNull(found2);
        }
        finally
        {
            try { System.IO.Directory.Delete(dir, recursive: true); } catch { }
        }
    }

    // ─────────────────────────────────────────────────────────────────────────
    // 8. Engine and sessions share one DynamicCollection per name (#305)
    // ─────────────────────────────────────────────────────────────────────────

    private static BsonDocument Person(DynamicCollection col, int age)
        => col.CreateDocument(["age"], b => b.AddInt32("age", age));

    [Fact]
    public async Task IndexCreatedThroughEngine_IndexesWritesThroughASessionCollectionOpenedBefore()
    {
        var col = _engine.GetOrCreateCollection("people");
        await col.InsertAsync(Person(col, 1));

        using var session = _engine.OpenSession();
        var scol = session.GetOrCreateCollection("people");
        await col.CreateIndexAsync("age", name: "idx_age");
        await col.InsertAsync(Person(col, 5));
        await scol.InsertAsync(Person(scol, 5));
        await session.CommitAsync();

        Assert.Equal(2, await col.QueryIndexAsync("idx_age", 5, 5).CountAsync());
        Assert.Equal(2, await scol.QueryIndexAsync("idx_age", 5, 5).CountAsync());
    }

    [Fact]
    public async Task IndexCreatedThroughSession_IndexesWritesThroughTheEngineCollectionOpenedBefore()
    {
        var col = _engine.GetOrCreateCollection("people");

        using var session = _engine.OpenSession();
        var scol = session.GetOrCreateCollection("people");
        await scol.CreateIndexAsync("age", name: "idx_age");
        await col.InsertAsync(Person(col, 7));
        await _engine.CommitAsync();

        Assert.Equal(1, await scol.QueryIndexAsync("idx_age", 7, 7).CountAsync());
    }

    [Fact]
    public async Task SessionCommit_KeepsAnIndexCreatedThroughTheEngine_AcrossReopen()
    {
        var path = System.IO.Path.Combine(System.IO.Path.GetTempPath(), $"blite_session_idx_{Guid.NewGuid()}.db");
        try
        {
            using (var engine = new BLiteEngine(path))
            {
                var col = engine.GetOrCreateCollection("people");
                await col.InsertAsync(Person(col, 1));

                using var session = engine.OpenSession();
                var scol = session.GetOrCreateCollection("people");
                await col.CreateIndexAsync("age", name: "idx_age");
                await scol.InsertAsync(Person(scol, 5));
                await session.CommitAsync();
                // No engine.CommitAsync(): the session's commit is the last metadata write.
            }

            using (var engine = new BLiteEngine(path))
            {
                var col = engine.GetOrCreateCollection("people");
                Assert.Contains("idx_age", col.ListIndexes());
                Assert.Equal(1, await col.QueryIndexAsync("idx_age", 5, 5).CountAsync());
            }
        }
        finally
        {
            TryDelete(path);
            TryDelete(System.IO.Path.ChangeExtension(path, ".wal"));
        }
    }

    [Fact]
    public async Task DisposingASession_LeavesTheEngineCollectionUsable()
    {
        var col = _engine.GetOrCreateCollection("people");
        using (var session = _engine.OpenSession())
        {
            var scol = session.GetOrCreateCollection("people");
            await scol.InsertAsync(Person(scol, 1));
            await session.CommitAsync();
        }

        await col.InsertAsync(Person(col, 2));
        Assert.Equal(2, await col.CountAsync());
    }

    [Fact]
    public async Task SessionCommit_AfterTheEngineDropsACollection_DoesNotRecreateIt()
    {
        using var session = _engine.OpenSession();
        var scol = session.GetOrCreateCollection("people");
        await scol.InsertAsync(Person(scol, 1));
        await session.CommitAsync();

        Assert.True(_engine.DropCollection("people"));
        await session.CommitAsync();

        Assert.Null(_engine.GetCollectionMetadata("people"));
        Assert.Null(session.GetCollection("people"));
    }
}
