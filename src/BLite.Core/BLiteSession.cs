using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using BLite.Bson;
using BLite.Core.Collections;
using BLite.Core.Storage;
using BLite.Core.Transactions;

namespace BLite.Core;

/// <summary>
/// Represents an isolated client session backed by a shared <see cref="BLiteEngine"/>.
/// <para>
/// In server mode, the BLite.Server layer creates one <see cref="BLiteEngine"/> per database
/// and one <see cref="BLiteSession"/> per connected client via
/// <see cref="BLiteEngine.OpenSession"/>. Each session carries its own transaction context so
/// multiple clients can run independent, concurrent transactions against the same database.
/// </para>
/// <para>
/// In single-process embedded mode the <see cref="BLiteEngine"/> itself serves as both engine
/// and implicit session; <see cref="BLiteSession"/> is only required when the kernel is shared
/// across several independent callers.
/// </para>
/// </summary>
public sealed class BLiteSession : ITransactionHolder, IDisposable
{
    private readonly StorageEngine _storage;
    private readonly FreeSpaceIndexProvider _freeSpaceIndexes;
    private readonly ConcurrentDictionary<string, Lazy<DynamicCollection>> _collections =
        new(StringComparer.OrdinalIgnoreCase);
    // Set for a session opened by a BLiteEngine: the session uses the engine's DynamicCollection
    // instances, so a collection has one index list, one write lock and one metadata writer whichever
    // object it is reached through (#305). A DynamicCollection keeps no transaction of its own (each
    // write takes the transaction as an argument), so sharing it keeps transactions per session.
    // The names of the collections this session has opened are kept in _engineCollections.
    private readonly BLiteEngine? _engine;
    private readonly ConcurrentDictionary<string, byte> _engineCollections =
        new(StringComparer.OrdinalIgnoreCase);
    private ITransaction? _currentTransaction;
    private bool _disposed;

    internal BLiteSession(StorageEngine storage, FreeSpaceIndexProvider freeSpaceIndexes, BLiteEngine? engine = null)
    {
        _storage = storage ?? throw new ArgumentNullException(nameof(storage));
        _freeSpaceIndexes = freeSpaceIndexes ?? throw new ArgumentNullException(nameof(freeSpaceIndexes));
        _engine = engine;
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Current transaction
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Gets the current transaction for this session, or <c>null</c> when no transaction is
    /// active.
    /// </summary>
    public ITransaction? CurrentTransaction
    {
        get
        {
            ThrowIfDisposed();
            return _currentTransaction != null && _currentTransaction.State == TransactionState.Active
                ? _currentTransaction : null;
        }
        private set => _currentTransaction = value;
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Transaction management
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Begins a new transaction for this session, or returns the already-active one.
    /// </summary>
    public ITransaction BeginTransaction()
    {
        ThrowIfDisposed();
        if (CurrentTransaction != null)
            return CurrentTransaction;
        CurrentTransaction = _storage.BeginTransaction();
        return CurrentTransaction!;
    }

    /// <summary>
    /// Begins a new transaction asynchronously for this session, or returns the already-active one.
    /// </summary>
    public ValueTask<ITransaction> BeginTransactionAsync(CancellationToken ct = default)
    {
        ThrowIfDisposed();
        if (CurrentTransaction != null)
            return new ValueTask<ITransaction>(CurrentTransaction);
        CurrentTransaction = _storage.BeginTransaction(IsolationLevel.ReadCommitted);
        return new ValueTask<ITransaction>(CurrentTransaction!);
    }

    /// <summary>
    /// Asynchronously commits the active transaction.
    /// </summary>
    public async ValueTask CommitAsync(CancellationToken ct = default)
    {
        ThrowIfDisposed();
        foreach (var lazy in _collections.Values)
            lazy.Value.PersistIndexMetadata();
        // A collection the engine has dropped since is skipped: persisting its metadata would
        // recreate its catalog entry.
        foreach (var name in _engineCollections.Keys)
            _engine!.GetCollection(name)?.PersistIndexMetadata();
        if (CurrentTransaction != null)
        {
            try { await CurrentTransaction.CommitAsync(ct); }
            finally { CurrentTransaction = null; }
        }
    }

    /// <summary>
    /// Rolls back the active transaction, discarding all uncommitted changes. When the returned
    /// task completes, the rollback is complete: the abort record is in the WAL, the transaction is
    /// <see cref="TransactionState.Aborted"/> and its rollback handlers have run. A failure of that
    /// work is thrown to the caller. Does nothing when no transaction is active.
    /// </summary>
    /// <param name="ct">
    /// Checked before the rollback starts: a cancelled token throws <see cref="OperationCanceledException"/>
    /// and leaves the transaction active. A rollback that has started is not cancelled.
    /// </param>
    public ValueTask RollbackAsync(CancellationToken ct = default)
    {
        ThrowIfDisposed();
        ct.ThrowIfCancellationRequested();
        var transaction = CurrentTransaction;
        if (transaction == null)
            return default;

        // Forget the transaction before the rollback runs, so a second Rollback or a concurrent
        // CommitAsync on this session cannot act on a transaction that is already rolling back.
        CurrentTransaction = null;
        return transaction.RollbackAsync();
    }

    /// <summary>
    /// Rolls back the active transaction, discarding all uncommitted changes, and blocks until the
    /// rollback is complete. Prefer <see cref="RollbackAsync"/> in asynchronous code.
    /// </summary>
    public void Rollback() => RollbackAsync().GetAwaiter().GetResult();

    // ─────────────────────────────────────────────────────────────────────────
    // ITransactionHolder
    // ─────────────────────────────────────────────────────────────────────────

    ValueTask<ITransaction> ITransactionHolder.GetCurrentTransactionOrStartAsync()
    {
        var current = CurrentTransaction;
        if (current != null)
            return new ValueTask<ITransaction>(current);

        // Slow path: no active transaction yet — start one synchronously (no real I/O).
        CurrentTransaction = _storage.BeginTransaction(IsolationLevel.ReadCommitted);
        return new ValueTask<ITransaction>(CurrentTransaction!);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Collection management
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Gets or creates a dynamic collection by name. For a session opened by a
    /// <see cref="BLiteEngine"/> this is the engine's own instance for that name, so indexes created
    /// through the engine or any of its sessions apply to every write. Its operations use the
    /// transaction passed to them; the session's convenience methods pass this session's transaction.
    /// </summary>
    public DynamicCollection GetOrCreateCollection(string name, BsonIdType idType = BsonIdType.ObjectId)
    {
        ThrowIfDisposed();
        if (string.IsNullOrWhiteSpace(name))
            throw new ArgumentNullException(nameof(name));

        if (_engine != null)
        {
            var shared = _engine.GetOrCreateCollection(name, idType);
            _engineCollections.TryAdd(name, 0);
            return shared;
        }

        return _collections.GetOrAdd(name,
            n => new Lazy<DynamicCollection>(
                () => new DynamicCollection(_storage, this, n, idType, _freeSpaceIndexes.GetIndex()),
                System.Threading.LazyThreadSafetyMode.ExecutionAndPublication)).Value;
    }

    /// <summary>
    /// Gets a dynamic collection by name if it was previously opened in this session,
    /// returning <c>null</c> otherwise.
    /// </summary>
    public DynamicCollection? GetCollection(string name)
    {
        ThrowIfDisposed();
        if (_engine != null)
            return _engineCollections.ContainsKey(name) ? _engine.GetCollection(name) : null;
        return _collections.TryGetValue(name, out var lazy) ? lazy.Value : null;
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Convenience CRUD — collection + auto-commit
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>Inserts a document and commits immediately.</summary>

    /// <summary>Inserts a document and commits asynchronously.</summary>
    public async ValueTask<BsonId> InsertAsync(
        string collectionName, BsonDocument document, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        var col = GetOrCreateCollection(collectionName);
        var id = await col.InsertAsync(document, CurrentTransaction, ct);
        if (CurrentTransaction == null) await CommitAsync(ct);
        return id;
    }

    /// <summary>Inserts multiple documents and commits asynchronously.</summary>
    public async Task<List<BsonId>> InsertBulkAsync(
        string collectionName, IEnumerable<BsonDocument> documents, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        var col = GetOrCreateCollection(collectionName);
        var ids = await col.InsertBulkAsync(documents, CurrentTransaction, ct);
        if (CurrentTransaction == null) await CommitAsync(ct);
        return ids;
    }

    /// <summary>Finds a document by ID asynchronously.</summary>
    public ValueTask<BsonDocument?> FindByIdAsync(
        string collectionName, BsonId id, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        return GetOrCreateCollection(collectionName).FindByIdAsync(id, ct);
    }

    /// <summary>Asynchronously streams all documents in the named collection.</summary>
    public IAsyncEnumerable<BsonDocument> FindAllAsync(
        string collectionName, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        return GetOrCreateCollection(collectionName).FindAllAsync(ct);
    }

    /// <summary>Asynchronously yields documents matching the predicate.</summary>
    public IAsyncEnumerable<BsonDocument> FindAsync(
        string collectionName, Func<BsonDocument, bool> predicate, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        return GetOrCreateCollection(collectionName).FindAsync(predicate, ct);
    }

    /// <summary>Updates a document and commits asynchronously.</summary>
    public async ValueTask<bool> UpdateAsync(
        string collectionName, BsonId id, BsonDocument document, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        var col = GetOrCreateCollection(collectionName);
        var result = await col.UpdateAsync(id, document, CurrentTransaction, ct);
        if (CurrentTransaction == null) await CommitAsync(ct);
        return result;
    }

    /// <summary>Updates multiple documents and commits asynchronously.</summary>
    public async Task<int> UpdateBulkAsync(
        string collectionName,
        IEnumerable<(BsonId Id, BsonDocument Document)> updates,
        CancellationToken ct = default)
    {
        ThrowIfDisposed();
        var col = GetOrCreateCollection(collectionName);
        var count = await col.UpdateBulkAsync(updates, CurrentTransaction, ct);
        if (CurrentTransaction == null) await CommitAsync(ct);
        return count;
    }

    /// <summary>Deletes a document and commits asynchronously.</summary>
    public async ValueTask<bool> DeleteAsync(
        string collectionName, BsonId id, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        var col = GetOrCreateCollection(collectionName);
        var result = await col.DeleteAsync(id, CurrentTransaction, ct);
        if (CurrentTransaction == null) await CommitAsync(ct);
        return result;
    }

    /// <summary>Deletes multiple documents and commits asynchronously.</summary>
    public async Task<int> DeleteBulkAsync(
        string collectionName, IEnumerable<BsonId> ids, CancellationToken ct = default)
    {
        ThrowIfDisposed();
        var col = GetOrCreateCollection(collectionName);
        var count = await col.DeleteBulkAsync(ids, CurrentTransaction, ct);
        if (CurrentTransaction == null) await CommitAsync(ct);
        return count;
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Disposal
    // ─────────────────────────────────────────────────────────────────────────

    private void ThrowIfDisposed()
    {
        if (_disposed)
            throw new ObjectDisposedException(nameof(BLiteSession));
    }

    /// <summary>
    /// Disposes this session. Any uncommitted transaction is rolled back automatically.
    /// The underlying <see cref="BLiteEngine"/> (and its storage) is <b>not</b> affected.
    /// </summary>
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;

        // Roll back any uncommitted transaction so the engine's WAL stays clean, and wait for it:
        // the transaction must be aborted when Dispose returns, as with Rollback().
        if (_currentTransaction?.State == TransactionState.Active)
        {
            try { _currentTransaction.RollbackAsync().GetAwaiter().GetResult(); }
            catch { /* best-effort */ }
        }
        _currentTransaction = null;

        foreach (var lazy in _collections.Values)
        {
            try { lazy.Value.Dispose(); }
            catch { /* best-effort */ }
        }
        _collections.Clear();
        // The engine's collections belong to the engine, which disposes them.
        _engineCollections.Clear();

        GC.SuppressFinalize(this);
    }
}
