using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using BLite.Bson;
using BLite.Core.Text;
using BLite.Core.Audit;
using BLite.Core.CDC;
using BLite.Core.Collections;
using BLite.Core.Indexing;
using BLite.Core.Indexing.Internal;
using BLite.Core.Query;
using BLite.Core.Retention;
using BLite.Core.Storage;
using BLite.Core.Transactions;

namespace BLite.Core;

/// <summary>Typed descriptor for a secondary index on a DynamicCollection.</summary>
public sealed record DynamicIndexDescriptor(
    string Name,
    IndexType Type,
    string FieldPath,
    int Dimensions,
    VectorMetric Metric,
    bool IsUnique = false)
{
    public bool IsVector => Type == IndexType.Vector;
    public bool IsSpatial => Type == IndexType.Spatial;
    public bool IsFullText => Type == IndexType.FullText;
    public bool IsStandard => Type == IndexType.BTree;
}

/// <summary>
/// Schema-less document collection for dynamic/server mode.
/// Operates on BsonDocument and BsonId — no compile-time type information required.
/// Sits alongside DocumentCollection&lt;TId, T&gt; as an equally valid alternative
/// that insists directly on the StorageEngine.
/// </summary>
public sealed partial class DynamicCollection : IDisposable
{
    private readonly StorageEngine _storage;
    private readonly ITransactionHolder _transactionHolder;
    private readonly BTreeIndex _primaryIndex;
    private readonly string _collectionName;
    private readonly BsonIdType _idType;
    // Shared with every other object that writes to this collection (#304), see StorageEngine.GetCollectionWriteLock.
    private readonly SemaphoreSlim _collectionLock;
    private int WriteLockTimeoutMs => _storage.LockTimeout.WriteTimeoutMs;
    private readonly FreeSpaceIndex _fsi;
    // Cached delegate — avoids per-call closure allocation when passed to _fsi.FindPage.
    private readonly Func<uint, ulong, bool> _isPageLocked;
    private readonly int _maxDocumentSizeForSinglePage;

    /// <summary>
    /// The largest document, in BSON bytes, this collection writes: one page minus its header,
    /// slot and reserve (about 16 KB with the default page size). A larger document is rejected
    /// with <see cref="BLiteValidationException"/>. A typed <c>DocumentCollection</c> stores larger
    /// documents across overflow pages, and this collection reads those (#301); it does not
    /// write them, so such a document cannot be copied into a <c>DynamicCollection</c>.
    /// </summary>
    internal int MaxDocumentSize { get; }
    private uint _currentDataPage;
    private bool _isTimeSeries;

    // ── Generalized Retention Policy ─────────────────────────────────────────
    private RetentionPolicy? _retentionPolicy;
    private Timer? _retentionTimer;
    private int _retentionRunning; // 0=idle, 1=running (Interlocked flag)

    // ── Discriminated union for secondary indexes ─────────────────────────────
    private enum DynamicIndexKind { BTree, Vector, Spatial, FullText }

    private sealed class DynamicSecondaryIndex
    {
        public DynamicIndexKind Kind { get; }
        public string FieldPath => Path.Name;
        public FieldPath Path { get; }
        public IndexOptions Options { get; }
        public BTreeIndex? BTree { get; }
        public VectorSearchIndex? Vector { get; }
        public RTreeIndex? Spatial { get; }
        public FullTextIndex? FullText { get; }
        /// <summary>
        /// Key format of a full-text or B-tree index's pages, persisted as its <see cref="IndexMetadata.KeyFormat"/>.
        /// Kept per index so persisting the metadata never marks an index that still awaits its
        /// rebuild as current, nor changes the format of a typed collection's index.
        /// </summary>
        public byte KeyFormat { get; init; } = FullTextIndex.FormatVersion;

        /// <summary>
        /// A B-tree index written by the dynamic API of BLite 5.3 or earlier that could not be
        /// rebuilt because the database is open read-only: BLQL does not use it, and
        /// <see cref="QueryIndexAsync"/> encodes its bounds the old way.
        /// </summary>
        public bool HasLegacyKeys { get; init; }

        /// <summary>
        /// A B-tree index of a typed collection: its keys end with the document id and depend on the
        /// .NET type of the property. Writes go through the methods of DynamicCollection.TypedIndexes.cs,
        /// reads scan the documents instead (#362).
        /// </summary>
        public bool HasTypedKeys => Kind == DynamicIndexKind.BTree && KeyFormat != IndexMetadata.DynamicKeyFormat && !HasLegacyKeys;

        /// <summary>How to derive the typed keys, once known (see <see cref="ResolveTypedKeys"/>).</summary>
        public TypedKeySource? TypedKeys { get; set; }

        /// <summary>The type to assume if neither the index nor its entries tell it (see <see cref="AssumeTypedKeyKinds"/>).</summary>
        public TypedKeyKind? AssumedKind { get; set; }

        public uint RootPageId => BTree?.RootPageId ?? Vector?.RootPageId ?? Spatial?.RootPageId ?? FullText?.RootPageId ?? 0;

        public DynamicSecondaryIndex(BTreeIndex btree, string fieldPath, IndexOptions options)
        { Kind = DynamicIndexKind.BTree; BTree = btree; Path = new FieldPath(fieldPath); Options = options; KeyFormat = IndexMetadata.DynamicKeyFormat; }

        public DynamicSecondaryIndex(VectorSearchIndex vector, string fieldPath, IndexOptions options)
        { Kind = DynamicIndexKind.Vector; Vector = vector; Path = new FieldPath(fieldPath); Options = options; }

        public DynamicSecondaryIndex(RTreeIndex spatial, string fieldPath, IndexOptions options)
        { Kind = DynamicIndexKind.Spatial; Spatial = spatial; Path = new FieldPath(fieldPath); Options = options; }

        public DynamicSecondaryIndex(FullTextIndex fullText, string fieldPath, IndexOptions options)
        { Kind = DynamicIndexKind.FullText; FullText = fullText; Path = new FieldPath(fieldPath); Options = options; }
    }

    // Secondary indexes: name → DynamicSecondaryIndex
    private readonly Dictionary<string, DynamicSecondaryIndex> _secondaryIndexes = new(StringComparer.OrdinalIgnoreCase);

    // ── Internal access for extension methods ─────────────────────────────
    internal Metrics.MetricsDispatcher? MetricsDispatcher => _storage.MetricsDispatcher;

    /// <summary>
    /// Creates or opens a dynamic collection.
    /// </summary>
    /// <param name="storage">The storage engine instance</param>
    /// <param name="transactionHolder">Transaction holder for ACID operations</param>
    /// <param name="collectionName">Name of the collection</param>
    /// <param name="idType">The BSON type used for the _id field (default: ObjectId)</param>
    public DynamicCollection(StorageEngine storage, ITransactionHolder transactionHolder, string collectionName, BsonIdType idType = BsonIdType.ObjectId)
        : this(storage, transactionHolder, collectionName, idType, null)
    {
    }

    internal DynamicCollection(StorageEngine storage, ITransactionHolder transactionHolder, string collectionName, BsonIdType idType, FreeSpaceIndex? freeSpaceIndex)
    {
        _storage = storage ?? throw new ArgumentNullException(nameof(storage));
        _transactionHolder = transactionHolder ?? throw new ArgumentNullException(nameof(transactionHolder));
        _collectionName = collectionName ?? throw new ArgumentNullException(nameof(collectionName));
        _collectionLock = _storage.GetCollectionWriteLock(_collectionName);
        _idType = idType;
        _maxDocumentSizeForSinglePage = _storage.PageSize - 128;
        MaxDocumentSize = _maxDocumentSizeForSinglePage - SlotEntry.Size;
        _fsi = freeSpaceIndex ?? new FreeSpaceIndex(_storage.PageSize, serializeAccess: true);
        _isPageLocked = _storage.IsPageLocked;

        // Multi-process mode: create or open the catalog entry and index roots of the collection
        // under the cross-process open lock (#216). No-op in single-process mode.
        using var openLock = _storage.EnterOpenLock();

        // Load or create collection metadata
        var staleFullTextIndexes = new List<string>();
        var uncheckedBTreeIndexes = new List<string>();
        var metadata = _storage.GetCollectionMetadata(_collectionName);
        uint primaryRootPageId = 0;

        if (metadata != null)
        {
            // Refuse a collection that requires features this version cannot maintain, before
            // anything below writes to it.
            CollectionFeatures.EnsureCanOpen(metadata, _storage.IsReadOnly);

            primaryRootPageId = metadata.PrimaryRootPageId;
            _isTimeSeries = metadata.IsTimeSeries;

            // Restore generalized retention policy and set up the scheduled timer if needed.
            if (metadata.GeneralRetentionPolicy != null)
                ApplyRetentionPolicyConfig(metadata.GeneralRetentionPolicy);

            // Restore secondary indexes from metadata
            foreach (var idxMeta in metadata.Indexes)
            {
                if (idxMeta.PropertyPaths.Length == 0) continue;
                var fieldPath = idxMeta.PropertyPaths[0];
                var indexName = idxMeta.Name; // capture for closure

                switch (idxMeta.Type)
                {
                    case IndexType.BTree:
                    {
                        var opts = idxMeta.IsUnique
                            ? IndexOptions.CreateUnique(idxMeta.PropertyPaths)
                            : IndexOptions.CreateBTree(idxMeta.PropertyPaths);
                        var btree = new BTreeIndex(_storage, opts, idxMeta.RootPageId);
                        _secondaryIndexes[idxMeta.Name] = new DynamicSecondaryIndex(btree, fieldPath, opts) { KeyFormat = idxMeta.KeyFormat };
                        if (idxMeta.KeyFormat < IndexMetadata.CheckedTypedKeyFormat && idxMeta.KeyFormat != IndexMetadata.DynamicKeyFormat)
                            uncheckedBTreeIndexes.Add(idxMeta.Name);
                        break;
                    }
                    case IndexType.Vector:
                    {
                        var opts = IndexOptions.CreateVector(idxMeta.Dimensions, idxMeta.Metric, 16, 200, idxMeta.PropertyPaths);
                        var vector = new VectorSearchIndex(_storage, opts, idxMeta.RootPageId);
                        _secondaryIndexes[idxMeta.Name] = new DynamicSecondaryIndex(vector, fieldPath, opts);
                        break;
                    }
                    case IndexType.Spatial:
                    {
                        var opts = IndexOptions.CreateSpatial(idxMeta.PropertyPaths);
                        var spatial = new RTreeIndex(_storage, opts, idxMeta.RootPageId);
                        _secondaryIndexes[idxMeta.Name] = new DynamicSecondaryIndex(spatial, fieldPath, opts);
                        break;
                    }
                    case IndexType.FullText:
                    {
                        var opts = IndexOptions.CreateBTree(idxMeta.PropertyPaths);
                        var fullText = new FullTextIndex(_storage, opts, idxMeta.RootPageId);
                        _secondaryIndexes[idxMeta.Name] = new DynamicSecondaryIndex(fullText, fieldPath, opts) { KeyFormat = idxMeta.KeyFormat };
                        if (idxMeta.KeyFormat != FullTextIndex.FormatVersion || fullText.HasForeignKeys())
                            staleFullTextIndexes.Add(idxMeta.Name);
                        break;
                    }
                }
            }
        }
        else
        {
            metadata = new CollectionMetadata { Name = _collectionName };
            _storage.SaveCollectionMetadata(metadata);
        }

        var indexOptions = IndexOptions.CreateUnique("_id");
        // Root page ids are fixed for the lifetime of an index: a root split rewrites the root page
        // in place, so the ids persisted here never go stale and nothing needs saving on splits.
        _primaryIndex = new BTreeIndex(_storage, indexOptions, primaryRootPageId);

        // Persist root pages that were newly allocated by the index constructors (a fresh primary
        // index, or a secondary index persisted before its root was allocated eagerly).
        var rootsChanged = false;
        if (metadata.PrimaryRootPageId != _primaryIndex.RootPageId)
        {
            metadata.PrimaryRootPageId = _primaryIndex.RootPageId;
            rootsChanged = true;
        }
        foreach (var idxMeta in metadata.Indexes)
        {
            if (_secondaryIndexes.TryGetValue(idxMeta.Name, out var idx) && idx.RootPageId != idxMeta.RootPageId)
            {
                idxMeta.RootPageId = idx.RootPageId;
                rootsChanged = true;
            }
        }
        // Re-record the features the indexes require if a release that predates them rewrote the
        // record and dropped them (a read-only open cannot, and the indexes still protect it).
        if (!_storage.IsReadOnly && CollectionFeatures.SyncIndexFeatures(metadata))
            rootsChanged = true;
        // Only the root ids are patched in place so index entries this constructor does not
        // restore (unknown types, no property paths) are preserved as stored.
        if (rootsChanged)
            _storage.SaveCollectionMetadata(metadata);

        // A full-text index written with another analyzer or key layout is rebuilt: deleting a
        // document relies on reproducing the keys it was indexed under.
        foreach (var name in staleFullTextIndexes)
            RebuildIndex(name);

        // A B-tree index the dynamic API wrote before DynamicKeyFormat holds keys queries no longer
        // produce (doubles as little-endian bytes, each numeric type in its own encoding) and no
        // entry for Decimal128 or Boolean values: it is rebuilt (#254, #269). A read-only open
        // cannot, so the index is marked and BLQL scans instead of reading it.
        foreach (var name in uncheckedBTreeIndexes)
        {
            if (!WrittenByDynamicApi(_secondaryIndexes[name], metadata)) continue;

            if (!_storage.IsReadOnly)
            {
                try
                {
                    RebuildIndex(name);
                }
                catch (Exception ex)
                {
                    throw new InvalidOperationException(
                        $"Failed to rebuild index '{name}' of collection '{_collectionName}' in its current key format; the rebuild is retried on the next open.", ex);
                }
            }
            else
            {
                var old = _secondaryIndexes[name];
                _secondaryIndexes[name] = new DynamicSecondaryIndex(old.BTree!, old.FieldPath, old.Options)
                {
                    KeyFormat = old.KeyFormat,
                    HasLegacyKeys = true
                };
            }
        }

        // Rebuild the free-space index from existing page headers on cold start.
        RebuildFreeSpaceIndex();
    }

    /// <summary>
    /// Whether the B-tree index <paramref name="index"/>, persisted without
    /// <see cref="IndexMetadata.DynamicKeyFormat"/>, was written by this API rather than being a
    /// typed collection's index, whose keys carry the document id and must not be rebuilt as
    /// dynamic keys (BLite Studio and the migration helpers open typed collections through this API).
    /// The entries decide: a dynamic index keys the document's value alone, in the old or the
    /// current encoding, and has no typed entry. An index with both is a typed one this API wrote to
    /// up to 5.4 (#362), and the typed collection repairs it. An entry that is neither says nothing:
    /// earlier releases left some behind when a document was deleted, and its place may be empty or
    /// hold another document now. Without any that does, e.g. in an empty index, the index is rebuilt
    /// unless the collection has a typed schema.
    /// </summary>
    private bool WrittenByDynamicApi(DynamicSecondaryIndex index, CollectionMetadata metadata)
    {
        if (index.Options.Fields.Length > 1) return false; // this API creates none
        var dynamicEntries = false;
        foreach (var entry in index.BTree!.Range(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, 0UL))
        {
            var doc = ReadDocumentAt(entry.Location, 0UL);
            if (doc == null) continue;
            if (index.Path.TryGetNestedValue(doc, out var value)
                && ((DynamicIndexKey.LegacyFromBsonValue(value) is { } legacy && legacy.Equals(entry.Key))
                    || (DynamicIndexKey.FromBsonValue(value) is { } current && current.Equals(entry.Key))))
                dynamicEntries = true;
            else if (doc.TryGetId(out var id) && TypedIndexKey.EndsWithId(entry.Key, new IndexKey(id.ToBytes())))
                return false;
        }
        return dynamicEntries || metadata.SchemaRootPageId == 0;
    }

    /// <summary>
    /// Rebuilds full-text or B-tree index <paramref name="name"/> into a fresh tree, swaps it in once
    /// the rebuild committed, persists it with the current format version and frees the old tree.
    /// If the rebuild or the swap fails, the fresh tree's pages are freed and the old index stays
    /// persisted as it was, so the next open retries.
    /// </summary>
    private void RebuildIndex(string name)
    {
        var old = _secondaryIndexes[name];
        var fresh = old.Kind == DynamicIndexKind.BTree
            ? new DynamicSecondaryIndex(new BTreeIndex(_storage, old.Options), old.FieldPath, old.Options)
            : new DynamicSecondaryIndex(new FullTextIndex(_storage, old.Options), old.FieldPath, old.Options);
        // Run on the thread pool so a captured SynchronizationContext cannot deadlock the wait.
        Task.Run(() => FillUnregisteredIndexAsync(fresh)).GetAwaiter().GetResult();

        var oldPages = CollectIndexPages(old);
        PublishIndex(name, fresh, old);
        foreach (var pageId in oldPages)
            _storage.FreePage(pageId);
    }

    /// <summary>
    /// Fills a full-text or B-tree index that is not registered yet from every document, in its own
    /// transaction, and commits it. If a document cannot be read or indexed, or the commit fails,
    /// every page of the index is freed, including the pages its splits added, and the exception
    /// propagates.
    /// </summary>
    private async Task FillUnregisteredIndexAsync(DynamicSecondaryIndex index)
    {
        var transaction = _storage.BeginTransaction(IsolationLevel.ReadCommitted);
        try
        {
            foreach (var e in _primaryIndex.Range(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, transaction.TransactionId))
            {
                var doc = ReadDocumentAt(e.Location, transaction.TransactionId);
                if (doc != null) IndexInsert(index, doc, e.Location, transaction);
            }
            await transaction.CommitAsync().ConfigureAwait(false);
        }
        catch
        {
            // Collect the pages through the transaction before rolling it back: pages added by
            // splits are allocated outside the transaction but linked only from nodes written in
            // it, so after the rollback they could not be found any more.
            IReadOnlyList<uint> pages = Array.Empty<uint>();
            try { pages = CollectIndexPages(index, transaction.TransactionId); }
            catch { /* best-effort: never mask the original failure */ }

            try { await transaction.RollbackAsync().ConfigureAwait(false); }
            catch { /* best-effort: never mask the original failure */ }

            FreePagesBestEffort(pages);
            throw;
        }
    }

    /// <summary>
    /// Registers the filled index <paramref name="index"/> under <paramref name="name"/>
    /// in place of <paramref name="previous"/> (null: none) and persists the metadata. If that
    /// fails, the previous registration is restored, the index's pages are freed and the exception
    /// propagates.
    /// </summary>
    private void PublishIndex(string name, DynamicSecondaryIndex index, DynamicSecondaryIndex? previous)
    {
        _secondaryIndexes[name] = index;
        try
        {
            PersistIndexMetadata();
        }
        catch
        {
            if (previous != null) _secondaryIndexes[name] = previous;
            else _secondaryIndexes.Remove(name);

            IReadOnlyList<uint> pages = Array.Empty<uint>();
            try { pages = CollectIndexPages(index); }
            catch { /* best-effort: never mask the original failure */ }
            FreePagesBestEffort(pages);
            throw;
        }
    }

    /// <summary>
    /// The pages of <paramref name="index"/>'s tree as <paramref name="transactionId"/> sees it
    /// (0: committed state), whatever its kind. Walks the tree without taking its lock: callers
    /// hold the collection lock, or drop the index before any writer can reach it.
    /// </summary>
    private static IReadOnlyList<uint> CollectIndexPages(DynamicSecondaryIndex index, ulong transactionId = 0)
    {
        return index.Kind switch
        {
            DynamicIndexKind.BTree    => index.BTree!.CollectAllPages(transactionId),
            DynamicIndexKind.Vector   => index.Vector!.CollectAllPages(transactionId),
            DynamicIndexKind.Spatial  => index.Spatial!.CollectAllPages(transactionId),
            DynamicIndexKind.FullText => index.FullText!.CollectAllPages(transactionId),
            _                         => Array.Empty<uint>()
        };
    }

    private void FreePagesBestEffort(IReadOnlyList<uint> pages)
    {
        try
        {
            foreach (var pageId in pages)
                _storage.FreePage(pageId);
        }
        catch { /* best-effort: never mask the original failure */ }
    }

    private void RebuildFreeSpaceIndex()
    {
        // Read only the fixed-size page header (24 bytes) rather than renting a full-page
        // buffer.  Using a stack-allocated span avoids any heap allocation and reduces
        // memory traffic: we copy 24 bytes per page instead of the full page size.
        Span<byte> hdrBuf = stackalloc byte[SlottedPageHeader.Size];
        uint lastDataPage = 0;

        foreach (var pageId in _storage.GetCollectionPageIds(_collectionName))
        {
            _storage.ReadPageHeader(pageId, null, hdrBuf);
            var hdr = SlottedPageHeader.ReadFrom(hdrBuf);

            if (hdr.PageType == PageType.Data)
            {
                _fsi.Update(pageId, hdr.AvailableFreeSpace);
                lastDataPage = pageId;
            }
        }

        if (lastDataPage != 0)
            _currentDataPage = lastDataPage;
    }

    /// <summary>The collection name.</summary>
    public string Name => _collectionName;

    /// <summary>The ID type used by this collection.</summary>
    public BsonIdType IdType => _idType;

    /// <summary>Whether this collection is configured as a TimeSeries collection.</summary>
    public bool IsTimeSeries => _isTimeSeries;

    /// <summary>
    /// Returns the current TimeSeries configuration (retention policy and TTL field name).
    /// Returns <c>(0, null)</c> when the collection is not a TimeSeries.
    /// </summary>
    public (long RetentionPolicyMs, string? TtlFieldName) GetTimeSeriesConfig()
    {
        var meta = _storage.GetCollectionMetadata(_collectionName);
        if (meta == null || !meta.IsTimeSeries) return (0, null);
        return (meta.RetentionPolicyMs, meta.TtlFieldName);
    }

    /// <summary>
    /// Configures the collection as a TimeSeries with a retention policy (TTL).
    /// </summary>
    public void SetTimeSeries(string ttlFieldName, TimeSpan retentionPolicy)
    {
        var meta = _storage.GetCollectionMetadata(_collectionName);
        if (meta == null) meta = new CollectionMetadata { Name = _collectionName };
        meta.IsTimeSeries = true;
        meta.TtlFieldName = ttlFieldName;
        meta.RetentionPolicyMs = (long)retentionPolicy.TotalMilliseconds;
        meta.LastPruningTimestamp = DateTime.UtcNow.Ticks;
        _storage.SaveCollectionMetadata(meta);
        _isTimeSeries = true; // UpdateAsync in-memory flag so subsequent inserts route to TS path
    }

    /// <summary>
    /// Forces pruning of expired TimeSeries documents immediately, regardless of insert counters.
    /// Primarily intended for testing; in production, pruning is triggered automatically on insert.
    /// NOTE (v1 known limitation): the primary BTree index retains stale entries for pruned pages.
    /// FindAll will silently skip null results from freed pages, so reads remain safe.
    /// </summary>
    public async Task ForcePruneAsync()
    {
        if (!_isTimeSeries)
            throw new InvalidOperationException("ForcePrune is only valid on TimeSeries collections.");

        var meta = _storage.GetCollectionMetadata(_collectionName);
        if (meta == null || meta.RetentionPolicyMs <= 0) return;

        var transaction = _storage.BeginTransaction(IsolationLevel.ReadCommitted);
        _storage.PruneTimeSeries(meta, transaction);
        meta.InsertedSinceLastPruning = 0;
        meta.LastPruningTimestamp = DateTime.UtcNow.Ticks;
        _storage.SaveCollectionMetadata(meta);
        await transaction.CommitAsync();
    }

    #region Retention Policy

    private static readonly TimeSpan DefaultScheduledInterval = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Configures a generalized retention policy for this collection.
    /// The policy is persisted in collection metadata and survives engine restarts.
    /// </summary>
    /// <param name="configure">Action that configures the retention policy via the fluent builder.</param>
    public void SetRetentionPolicy(Action<RetentionPolicyBuilder> configure)
    {
        if (configure == null) throw new ArgumentNullException(nameof(configure));
        var builder = new RetentionPolicyBuilder();
        configure(builder);
        var policy = builder.Build();

        var meta = _storage.GetCollectionMetadata(_collectionName)
                   ?? new CollectionMetadata { Name = _collectionName };
        meta.GeneralRetentionPolicy = policy;
        _storage.SaveCollectionMetadata(meta);

        ApplyRetentionPolicyConfig(policy);
    }

    /// <summary>
    /// Immediately runs the retention policy regardless of any triggers.
    /// Primarily intended for testing; in production, retention is triggered automatically.
    /// </summary>
    public async Task ForceApplyRetentionPolicyAsync(CancellationToken ct = default)
    {
        // Load from persisted metadata if not yet set in memory.
        if (_retentionPolicy == null)
        {
            var metaPolicy = _storage.GetCollectionMetadata(_collectionName)?.GeneralRetentionPolicy;
            if (metaPolicy == null) return;
            ApplyRetentionPolicyConfig(metaPolicy);
        }

        if (!await _collectionLock.WaitAsync(WriteLockTimeoutMs, ct))
            throw new TimeoutException("Timed out acquiring collection lock (ForceApplyRetentionPolicy).");
        try
        {
            await ApplyRetentionPolicyCoreAsync(ct);
        }
        finally
        {
            _collectionLock.Release();
        }
    }

    /// <summary>
    /// Sets up the in-memory retention policy reference and starts/stops the scheduled timer.
    /// Called from the constructor (when restoring persisted policy) and from SetRetentionPolicy.
    /// </summary>
    private void ApplyRetentionPolicyConfig(RetentionPolicy policy)
    {
        _retentionPolicy = policy;

        // Dispose any existing timer before (re)configuring.
        _retentionTimer?.Dispose();
        _retentionTimer = null;

        if ((policy.Triggers & RetentionTrigger.Scheduled) != 0 && !_storage.IsReadOnly)
        {
            var interval = policy.ScheduledIntervalMs > 0
                ? TimeSpan.FromMilliseconds(policy.ScheduledIntervalMs)
                : DefaultScheduledInterval;

            _retentionTimer = new Timer(
                callback: _ => _ = RunScheduledRetentionAsync(),
                state: null,
                dueTime: interval,
                period: interval);
        }
    }

    private async Task RunScheduledRetentionAsync()
    {
        // Non-overlapping: skip this run if a previous one is still in progress.
        if (Interlocked.CompareExchange(ref _retentionRunning, 1, 0) != 0)
            return;
        try
        {
            if (_retentionPolicy == null) return;

            if (!await _collectionLock.WaitAsync(WriteLockTimeoutMs))
                return; // skip if lock is not available quickly
            try
            {
                await ApplyRetentionPolicyCoreAsync(CancellationToken.None);
            }
            finally
            {
                _collectionLock.Release();
            }
        }
        catch (OperationCanceledException)
        {
            // Ignore cancellation in background retention execution.
        }
        catch (Exception ex) when (!IsFatalException(ex))
        {
            // Swallow non-fatal exceptions (including ObjectDisposedException during Dispose)
            // so background retention can never destabilise the process.
        }
        finally
        {
            Interlocked.Exchange(ref _retentionRunning, 0);
        }
    }

    private static bool IsFatalException(Exception ex) =>
        ex is OutOfMemoryException
        or StackOverflowException
        or AccessViolationException
        or AppDomainUnloadedException
        or BadImageFormatException
        or CannotUnloadAppDomainException
        or InvalidProgramException
        or ThreadAbortException;

    /// <summary>
    /// OnInsert retention, run after the insert has committed. A conflict here is retention's, not
    /// the insert's: the insert must not throw <see cref="BLiteTransactionConflictException"/>, whose
    /// contract is that nothing was written. Retention scans the whole collection on every run, so
    /// what this run could not delete is deleted by the next insert or scheduled run.
    /// </summary>
    private async Task ApplyRetentionAfterInsertAsync(CancellationToken ct)
    {
        try
        {
            await ApplyRetentionPolicyCoreAsync(ct);
        }
        catch (BLiteTransactionConflictException)
        {
            // Every attempt lost a conflict; leave the excess to the next run.
        }
    }

    /// <summary>
    /// Core retention enforcement logic. Must be called with the collection lock held. A commit
    /// rejected as a conflict (#304) runs again, rescanning the collection, like an auto-commit write.
    /// </summary>
    private async Task ApplyRetentionPolicyCoreAsync(CancellationToken ct)
    {
        for (int attempt = 1; ; attempt++)
        {
            try
            {
                await ApplyRetentionPolicyOnceAsync(ct);
                return;
            }
            catch (BLiteTransactionConflictException) when (attempt < WriteFailure.AutoCommitAttempts)
            {
                // Rolled back and nothing written: scan and delete again.
            }
        }
    }

    private async Task ApplyRetentionPolicyOnceAsync(CancellationToken ct)
    {
        var policy = _retentionPolicy!;
        FieldPath? timestampPath = policy.TimestampField != null ? new FieldPath(policy.TimestampField) : null;

        // ── 1. Collect all document IDs and (optionally) timestamps ──────────
        var entries = new List<(BsonId Id, long TimestampTicks)>();
        long nowTicks = DateTime.UtcNow.Ticks;

        foreach (var entry in _primaryIndex.Range(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, 0UL))
        {
            ct.ThrowIfCancellationRequested();
            BsonId id;
            long ticks = 0;

            if (timestampPath != null || policy.MaxAgeMs > 0)
            {
                var doc = ReadDocumentAt(entry.Location, 0UL);
                if (doc == null) continue;

                if (!TryExtractId(doc, out id))
                {
                    // IndexKey.Data includes a 1-byte prefix; strip it to get the raw key bytes.
                    var rawKeyBytes = entry.Key.Data.Length > 1
                        ? entry.Key.Data.Slice(1)
                        : entry.Key.Data;
                    id = BsonId.FromBytes(rawKeyBytes, _idType);
                }

                if (timestampPath is { } path && path.TryGetNestedValue(doc, out var tsVal))
                {
                    ticks = tsVal.Type switch
                    {
                        BsonType.DateTime or BsonType.DateTimeOffset => tsVal.AsDateTime.Ticks,
                        BsonType.Int64    => tsVal.AsInt64,
                        _                 => 0
                    };
                }
            }
            else
            {
                // IndexKey.Data includes a 1-byte prefix; strip it to get the raw key bytes.
                var rawKeyBytes = entry.Key.Data.Length > 1
                    ? entry.Key.Data.Slice(1)
                    : entry.Key.Data;
                id = BsonId.FromBytes(rawKeyBytes, _idType);
            }

            entries.Add((id, ticks));
        }

        var toDelete = new HashSet<BsonId>();

        // ── 2. MaxAge — delete documents older than the cutoff ───────────────
        if (policy.MaxAgeMs > 0 && policy.TimestampField != null)
        {
            long cutoff = nowTicks - (policy.MaxAgeMs * TimeSpan.TicksPerMillisecond);
            foreach (var (id, ticks) in entries)
            {
                ct.ThrowIfCancellationRequested();
                // ticks == 0 means the timestamp field was absent or unreadable → exempt
                if (ticks > 0 && ticks < cutoff)
                    toDelete.Add(id);
            }
        }

        // ── 3. MaxDocumentCount — delete oldest documents over the limit ─────
        if (policy.MaxDocumentCount > 0 && entries.Count > policy.MaxDocumentCount)
        {
            var excess = (int)(entries.Count - policy.MaxDocumentCount);
            // Sort by timestamp ascending (oldest first). If no timestamp, keep primary-index
            // order which is equivalent to insertion order for ObjectId-keyed collections.
            var ordered = policy.TimestampField != null
                ? entries.OrderBy(e => e.TimestampTicks == 0 ? long.MaxValue : e.TimestampTicks)
                : entries.AsEnumerable();

            foreach (var (id, _) in ordered.Take(excess))
            {
                ct.ThrowIfCancellationRequested();
                toDelete.Add(id);
            }
        }

        // ── 4. MaxSizeBytes — delete oldest documents until size is within limit
        if (policy.MaxSizeBytes > 0)
        {
            long estimatedBytes = EstimateCollectionSizeBytes();
            if (estimatedBytes > policy.MaxSizeBytes)
            {
                var ordered = policy.TimestampField != null
                    ? entries.OrderBy(e => e.TimestampTicks == 0 ? long.MaxValue : e.TimestampTicks)
                    : entries.AsEnumerable();

                foreach (var (id, _) in ordered)
                {
                    ct.ThrowIfCancellationRequested();
                    if (estimatedBytes <= policy.MaxSizeBytes) break;
                    toDelete.Add(id);
                    // Rough estimate: assume average document size reduces pages linearly
                    estimatedBytes -= _storage.PageSize / Math.Max(entries.Count, 1);
                }
            }
        }

        if (toDelete.Count == 0) return;

        // ── 5. Delete the collected IDs in a single transaction ──────────────
        var transaction = _storage.BeginTransaction(IsolationLevel.ReadCommitted);
        try
        {
            foreach (var id in toDelete)
            {
                ct.ThrowIfCancellationRequested();
                var key = new IndexKey(id.ToBytes());
                if (!_primaryIndex.TryFind(key, out var loc, transaction.TransactionId))
                    continue;

                var doc = ReadDocumentAt(loc, transaction.TransactionId);
                _primaryIndex.Delete(key, loc, transaction.TransactionId);

                if (doc != null)
                {
                    foreach (var (_, idx) in _secondaryIndexes)
                        IndexDelete(idx, doc, loc, transaction);
                }

                DeleteSlot(loc, transaction);
                await NotifyCdcAsync(OperationType.Delete, id, transaction);
            }
            await transaction.CommitAsync(ct);
        }
        catch (Exception ex)
        {
            // A rejected commit has already rolled the transaction back.
            await WriteFailure.HandleAsync(transaction, ownsTransaction: true, ex);
            throw;
        }
    }

    /// <summary>
    /// Tries to extract the primary key <see cref="BsonId"/> from a document's "_id" field.
    /// Returns <see langword="false"/> if the field is absent or empty.
    /// </summary>
    private static bool TryExtractId(BsonDocument doc, out BsonId id)
    {
        return doc.TryGetId(out id) && !id.IsEmpty;
    }

    /// <summary>
    /// Estimates the total size of this collection's data pages in bytes.
    /// </summary>
    private long EstimateCollectionSizeBytes()
    {
        long count = 0;
        var hdrBuf = new byte[SlottedPageHeader.Size];
        foreach (var pageId in _storage.GetCollectionPageIds(_collectionName))
        {
            _storage.ReadPageHeader(pageId, null, hdrBuf);
            var h = SlottedPageHeader.ReadFrom(hdrBuf);
            if (h.PageType == PageType.Data)
                count++;
        }
        return count * _storage.PageSize;
    }

    #endregion

    /// <summary>
    /// Applies a BLQL projection to a document using the database-level key maps.
    /// </summary>
    internal BsonDocument ProjectDocument(BsonDocument source, Query.Blql.BlqlProjection projection)
        => projection.Apply(source, _storage.GetKeyMap(), _storage.GetKeyReverseMap());

    /// <summary>
    /// Creates a BsonDocument using the storage engine's key dictionary.
    /// Field names are automatically registered in the C-BSON key map.
    /// </summary>
    /// <param name="fieldNames">All field names that will be used in the document</param>
    /// <param name="buildAction">Builder action to populate the document</param>
    /// <returns>A new BsonDocument ready for insertion</returns>
    public BsonDocument CreateDocument(string[] fieldNames, Action<BsonDocumentBuilder> buildAction)
    {
        _storage.RegisterKeys(fieldNames);
        return BsonDocument.Create(_storage.GetFrozenKeyMap(), _storage.GetKeyReverseMap(), buildAction);
    }

    #region Insert

    private async Task<BsonId> InsertCore(BsonDocument document, ITransaction transaction)
    {
        // Extract or generate ID
        BsonId id;
        if (!document.TryGetId(out id) || id.IsEmpty)
        {
            id = BsonId.NewId(_idType);
            // We need to rebuild the document with the _id field prepended
            document = PrependId(document, id);
        }

        // Everything that can reject the document is checked before any page is written, so a
        // rejected insert leaves nothing behind (BLiteValidationException keeps the transaction usable).
        var key = new IndexKey(id.ToBytes());
        ValidateWrite(id, key, document, oldDocument: null, isInsert: true, transaction);

        // Write raw BSON to storage
        var docData = document.RawData;
        DocumentLocation location = default;

        if (_isTimeSeries)
        {
            var loc = _storage.InsertTimeSeries(_collectionName, document, transaction);
            location = new DocumentLocation(loc.PageId, (ushort)loc.SlotIndex);
        }
        else if (docData.Length + SlotEntry.Size <= _maxDocumentSizeForSinglePage)
        {
            var pageId = FindPageWithSpace(docData.Length + SlotEntry.Size, transaction.TransactionId);
            if (pageId == 0) pageId = AllocateNewDataPage(transaction);
            ushort slotIndex;
            try
            {
                slotIndex = InsertIntoPage(pageId, docData, transaction);
            }
            catch (InvalidOperationException ex) when (ex.Message.StartsWith("Not enough space in page", StringComparison.Ordinal))
            {
                // The FSI entry was stale (e.g., a recycled page from a previously dropped
                // collection still appeared to have free space).  InsertIntoPage already
                // corrected the FSI; fall back to a freshly allocated page.
                pageId = AllocateNewDataPage(transaction);
                slotIndex = InsertIntoPage(pageId, docData, transaction);
            }
            location = new DocumentLocation(pageId, slotIndex);
        }
        else
        {
            // Unreachable: ValidateWrite rejects documents that do not fit in a page.
            throw new BLiteValidationException($"Document size {docData.Length} exceeds the {_maxDocumentSizeForSinglePage - SlotEntry.Size} bytes a DynamicCollection document may occupy (one page). DynamicCollection does not write overflow pages; a typed DocumentCollection does.");
        }

        // Index the _id
        _primaryIndex.Insert(key, location, transaction.TransactionId);

        // UpdateAsync secondary indexes
        foreach (var (_, idx) in _secondaryIndexes)
            IndexInsert(idx, document, location, transaction);

        await NotifyCdcAsync(OperationType.Insert, id, transaction, document.RawData);
        return id;
    }

    private BsonDocument PrependId(BsonDocument document, BsonId id)
    {
        // Register _id key if not already present
        _storage.RegisterKeys(new[] { "_id" });

        // Estimate size: existing doc + id field overhead
        var estimatedSize = document.RawData.Length + 64;
        var buffer = new byte[estimatedSize];
        var writer = new BsonSpanWriter(buffer, _storage.GetFrozenKeyMap());

        var sizePos = writer.BeginDocument();
        id.WriteTo(ref writer, "_id");

        // Copy all existing fields (skip _id if present)
        var reader = document.GetReader();
        reader.ReadDocumentSize();
        while (reader.Remaining > 1)
        {
            var type = reader.ReadBsonType();
            if (type == BsonType.EndOfDocument) break;
            var name = reader.ReadElementHeader();
            if (name == "_id")
            {
                reader.SkipValue(type);
                continue;
            }
            var value = BsonValue.ReadFrom(ref reader, type);
            value.WriteTo(ref writer, name);
        }

        writer.EndDocument(sizePos);

        return new BsonDocument(buffer[..writer.Position], _storage.GetKeyReverseMap(), _storage.GetKeyMap());
    }

    public ValueTask<BsonId> InsertAsync(BsonDocument document, CancellationToken ct = default)
    {
        return InsertAsync(document, null, ct);
    }
    /// <summary>
    /// Inserts a BsonDocument into the collection asynchronously.
    /// If the document has no _id field, one is auto-generated.
    /// Returns the BsonId of the inserted document.
    /// </summary>
    /// <remarks>
    /// With a caller-owned <paramref name="transaction"/>: if the call throws
    /// <see cref="BLiteValidationException"/> (duplicate key, vector dimension mismatch, document or
    /// key too large), it wrote nothing and the transaction stays active, so the caller can catch it,
    /// carry on and commit. Any other failure while writing rolls the transaction back
    /// (<see cref="ITransaction.State"/> becomes <see cref="TransactionState.Aborted"/>), so that a
    /// half-applied write, with the data and its indexes out of step, can never be committed.
    /// </remarks>
    public async ValueTask<BsonId> InsertAsync(BsonDocument document, ITransaction? transaction, CancellationToken ct = default)
    {
        if (document == null) throw new ArgumentNullException(nameof(document));

        var sw = _storage.MetricsDispatcher != null ? Metrics.ValueStopwatch.StartNew() : default;
        // ── AUDIT: start stopwatch if audit is configured ─────────────────────
        var auditOpts = _storage.AuditOptions;
        var auditVsw  = (auditOpts is not null && (auditOpts.Sink is not null || auditOpts.EnableMetrics))
            ? Metrics.ValueStopwatch.StartNew()
            : default;
        // ─────────────────────────────────────────────────────────────────────
        bool success = false;
        bool autoCommit = transaction == null;

        WriteFailure.EnsureWritable(transaction);

        if (!await _collectionLock.WaitAsync(WriteLockTimeoutMs, ct))
            throw new TimeoutException("Timed out acquiring collection lock (Insert).");

        try
        {
            for (int attempt = 1; ; attempt++)
            {
                transaction ??= _storage.BeginTransaction(IsolationLevel.ReadCommitted);
                try
                {
                    var result = await InsertCore(document, transaction);
                    if (autoCommit)
                    {
                        await transaction.CommitAsync(ct);
                        // ── OnInsert retention trigger — runs AFTER commit within the lock ──
                        if (_retentionPolicy != null && (_retentionPolicy.Triggers & RetentionTrigger.OnInsert) != 0)
                            await ApplyRetentionAfterInsertAsync(ct);
                    }
                    else if (_retentionPolicy != null && (_retentionPolicy.Triggers & RetentionTrigger.OnInsert) != 0
                             && transaction is Transaction concreteTx)
                    {
                        // For caller-managed transactions, fire retention in the background after commit.
                        concreteTx.OnCommit += () => _ = RunScheduledRetentionAsync();
                    }
                    success = true;
                    return result;
                }
                catch (Exception ex) when (WriteFailure.ShouldRetry(transaction, autoCommit, ex, attempt))
                {
                    // Rolled back and nothing written: run again in a new transaction (#304).
                    transaction = null;
                }
                catch (Exception ex)
                {
                    await WriteFailure.HandleAsync(transaction, autoCommit, ex);
                    throw;
                }
            }
        }
        finally
        {
            _collectionLock.Release();
            if (sw.IsActive)
                _storage.MetricsDispatcher?.Publish(new Metrics.MetricEvent
                {
                    Timestamp      = sw.StartTimestamp,
                    Type           = Metrics.MetricEventType.CollectionInsert,
                    ElapsedMicros  = sw.GetElapsedMicros(),
                    CollectionName = _collectionName,
                    Success        = success,
                });

            // ── AUDIT: emit ───────────────────────────────────────────────────
            if (auditVsw.IsActive && success)
            {
                var elapsed  = auditVsw.GetElapsed();
                var userId   = (auditOpts!.ContextProvider ?? AmbientAuditContext.Instance).GetCurrentUserId();
                var txId     = transaction?.TransactionId ?? 0UL;
                var docBytes = document.RawData.Length;

                var evt = new InsertAuditEvent(
                    TransactionId:      txId,
                    CollectionName:     _collectionName,
                    DocumentSizeBytes:  docBytes,
                    Elapsed:            elapsed,
                    UserId:             userId);

                auditOpts.Sink?.OnInsert(evt);
                _storage.AuditMetrics?.RecordInsert(elapsed);

                // Slow-insert detection
                if (auditOpts.SlowOperationThreshold is { } threshold && elapsed > threshold)
                {
                    auditOpts.Sink?.OnSlowOperation(new SlowOperationEvent(
                        SlowOperationType.Insert,
                        CollectionName: _collectionName,
                        Elapsed:        elapsed,
                        Detail:         null));
                }
            }
            // ─────────────────────────────────────────────────────────────────
        }
    }

    public ValueTask<List<BsonId>> InsertBulkAsync(IEnumerable<BsonDocument> documents, CancellationToken ct = default)
    {
        return InsertBulkAsync(documents, null, ct);
    }

    /// <summary>
    /// Inserts multiple BsonDocuments asynchronously in a single transaction.
    /// Returns the list of generated/existing BsonIds in insertion order.
    /// </summary>
    /// <remarks>
    /// With a caller-owned <paramref name="transaction"/> the call is all or nothing: if the first
    /// document is rejected with <see cref="BLiteValidationException"/> (duplicate key, vector
    /// dimension mismatch, document or key too large), nothing was written and the transaction stays
    /// active. Any other failure, including a rejected document after earlier documents of the batch
    /// were written, rolls the transaction back (<see cref="ITransaction.State"/> becomes
    /// <see cref="TransactionState.Aborted"/>).
    /// </remarks>
    public async ValueTask<List<BsonId>> InsertBulkAsync(IEnumerable<BsonDocument> documents, ITransaction? transaction, CancellationToken ct = default)
    {
        if (documents == null) throw new ArgumentNullException(nameof(documents));
        // Read once: a write retried after a conflict (#304) runs over the same items.
        var documentList = documents.ToList();
        bool autoCommit = transaction == null;

        WriteFailure.EnsureWritable(transaction);

        if (!await _collectionLock.WaitAsync(WriteLockTimeoutMs, ct))
            throw new TimeoutException("Timed out acquiring collection lock (InsertBulk).");

        var ids = new List<BsonId>();
        try
        {
            for (int attempt = 1; ; attempt++)
            {
                transaction ??= _storage.BeginTransaction(IsolationLevel.ReadCommitted);
                try
                {
                    foreach (var doc in documentList)
                    {
                        ct.ThrowIfCancellationRequested();
                        ids.Add(await InsertCore(doc, transaction));
                    }
                    if (autoCommit)
                    {
                        await transaction.CommitAsync(ct);
                        // ── OnInsert retention trigger — runs AFTER commit within the lock ──
                        if (_retentionPolicy != null && (_retentionPolicy.Triggers & RetentionTrigger.OnInsert) != 0)
                            await ApplyRetentionAfterInsertAsync(ct);
                    }
                    else if (_retentionPolicy != null && (_retentionPolicy.Triggers & RetentionTrigger.OnInsert) != 0
                             && transaction is Transaction concreteTx)
                    {
                        // For caller-managed transactions, fire retention in the background after commit.
                        concreteTx.OnCommit += () => _ = RunScheduledRetentionAsync();
                    }
                    return ids;
                }
                catch (Exception ex) when (WriteFailure.ShouldRetry(transaction, autoCommit, ex, attempt))
                {
                    // Rolled back and nothing written: run again in a new transaction (#304).
                    transaction = null;
                    ids.Clear();
                }
                catch (Exception ex)
                {
                    await WriteFailure.HandleAsync(transaction, autoCommit, ex, callHasWritten: ids.Count > 0);
                    throw;
                }
            }
        }
        finally
        {
            _collectionLock.Release();
        }
    }

    #endregion

    #region Find

    /// <summary>
    /// Scans all documents applying a predicate at the BSON level (no deserialization to T).
    /// The predicate receives a BsonSpanReader positioned at the start of each document.
    /// </summary>
    public async IAsyncEnumerable<BsonDocument> ScanAsync(BsonReaderPredicate predicate)
    {
        var txnId = 0UL;

        foreach (var entry in _primaryIndex.Range(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, txnId))
        {
            var buffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
            try
            {
                _storage.ReadPage(entry.Location.PageId, txnId, buffer);
                var header = SlottedPageHeader.ReadFrom(buffer);
                if (entry.Location.SlotIndex >= header.SlotCount) continue;

                var slotOffset = SlottedPageHeader.Size + (entry.Location.SlotIndex * SlotEntry.Size);
                var slot = SlotEntry.ReadFrom(buffer.AsSpan(slotOffset));
                if (slot.Flags.HasFlag(SlotFlags.Deleted)) continue;

                // A document a typed collection stored across overflow pages (#301) is
                // reassembled before the predicate sees it; its slot holds only the first chunk.
                ReadOnlySpan<byte> data;
                if (slot.Flags.HasFlag(SlotFlags.HasOverflow))
                {
                    var full = OverflowChainReader.Read(_storage, buffer, slot, txnId);
                    if (full == null) continue;
                    data = full;
                }
                else
                {
                    data = buffer.AsSpan(slot.Offset, slot.Length);
                }
                var reader = new BsonSpanReader(data, _storage.GetKeyReverseMap());

                if (predicate(reader))
                {
                    var doc = ReadDocumentAt(entry.Location, txnId);
                    if (doc != null) yield return doc;
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }
        }
    }

    /// <summary>
    /// Queries a secondary index for documents matching a range.
    /// </summary>
    /// <remarks>
    /// Numeric bounds compare with values of every numeric type (Int32, Int64, Double, Decimal128) by
    /// exact numeric value: <c>QueryIndexAsync(name, 1, 2.5)</c> returns the documents whose value
    /// is a number from 1 to 2.5 inclusive, whatever its BSON type. A <see cref="bool"/> bound
    /// matches Boolean values.
    /// </remarks>
    public IAsyncEnumerable<BsonDocument> QueryIndexAsync(string indexName, object? minValue, object? maxValue, bool ascending = true)
        => QueryIndexAsync(indexName, minValue, maxValue, ascending, asBlqlCompares: false);

    /// <param name="asBlqlCompares">
    /// Widen numeric bounds to every value BLQL's comparer may match: it compares a Double with
    /// another number through <c>double</c>, so an Int64 or Decimal128 that rounds to a Double bound
    /// is equal to it. BLQL filters the result again.
    /// </param>
    internal async IAsyncEnumerable<BsonDocument> QueryIndexAsync(string indexName, object? minValue, object? maxValue, bool ascending, bool asBlqlCompares)
    {
        if (!_secondaryIndexes.TryGetValue(indexName, out var entry))
            throw new ArgumentException($"Index '{indexName}' not found on collection '{_collectionName}'");
        if (entry.Kind != DynamicIndexKind.BTree || entry.BTree == null)
            throw new InvalidOperationException($"Index '{indexName}' is not a BTree index. Use VectorSearch/Near/Within for vector/spatial indexes.");

        var txnId = 0UL;

        // (null, null) → unbounded full-index scan: include every entry (nulls and non-nulls alike).
        // (null, upper) → open lower bound: use NullSentinelNext to skip null entries.
        // (lower, null) → open upper bound: scan from lower to MaxKey.
        // DBNull → explicit null equality: use NullSentinel to target exactly the null bucket.
        IndexKey minKey;
        IndexKey maxKey;

        if (minValue == null && maxValue == null)
        {
            minKey = IndexKey.MinKey;
            maxKey = IndexKey.MaxKey;
        }
        else
        {
            if (minValue == null)
                minKey = IndexKey.NullSentinelNext;    // skip null entries in range scans
            else if (minValue is DBNull)
                minKey = IndexKey.NullSentinel;        // explicit null equality
            else if (entry.HasLegacyKeys)
                minKey = DynamicIndexKey.LegacyFromObject(minValue);
            else if (asBlqlCompares)
                minKey = DynamicIndexKey.LowerBound(minValue);
            else
                minKey = DynamicIndexKey.FromObject(minValue);

            if (maxValue == null)
                maxKey = IndexKey.MaxKey;
            else if (maxValue is DBNull)
                maxKey = IndexKey.NullSentinel;        // explicit null equality
            else if (entry.HasLegacyKeys)
                maxKey = DynamicIndexKey.LegacyFromObject(maxValue);
            else if (asBlqlCompares)
                maxKey = DynamicIndexKey.UpperBound(maxValue);
            else
                maxKey = DynamicIndexKey.FromObject(maxValue);
        }

        if (entry.HasTypedKeys)
        {
            foreach (var location in ScanInIndexOrder(entry, minKey, maxKey, ascending, txnId))
            {
                var doc = ReadDocumentAt(location, txnId);
                if (doc != null) yield return doc;
            }
            yield break;
        }

        foreach (var indexEntry in entry.BTree.Range(minKey, maxKey, ascending ? IndexDirection.Forward : IndexDirection.Backward, txnId))
        {
            var doc = ReadDocumentAt(indexEntry.Location, txnId);
            if (doc != null) yield return doc;
        }
    }

    /// <summary>
    /// Returns the name of the first BTree secondary index whose field path matches
    /// <paramref name="fieldPath"/>, or <c>null</c> if none exists.
    /// Used by the BLQL query optimizer to route filters through indexed scans.
    /// </summary>
    internal string? FindBTreeIndexForField(string fieldPath)
    {
        foreach (var (name, entry) in _secondaryIndexes)
        {
            if (entry.Kind == DynamicIndexKind.BTree
                && !entry.HasLegacyKeys
                && !entry.HasTypedKeys
                && string.Equals(entry.FieldPath, fieldPath, StringComparison.OrdinalIgnoreCase))
                return name;
        }
        return null;
    }

    /// <summary>
    /// Returns the name of the vector index that serves a BLQL <c>$nearVector</c> on
    /// <paramref name="fieldPath"/>: one with <paramref name="metric"/> when given, otherwise the
    /// first on the field.
    /// </summary>
    /// <exception cref="InvalidOperationException">No vector index on the field, or none with the requested metric.</exception>
    /// <exception cref="ArgumentException">The query vector does not have the index's dimensions.</exception>
    internal string FindVectorIndexForBlql(string fieldPath, int dimensions, VectorMetric? metric)
    {
        string? name = null;
        DynamicSecondaryIndex? found = null;
        foreach (var (n, entry) in _secondaryIndexes)
        {
            if (entry.Kind != DynamicIndexKind.Vector || entry.Vector == null
                || !string.Equals(entry.FieldPath, fieldPath, StringComparison.OrdinalIgnoreCase))
                continue;
            if (found == null || (metric.HasValue && entry.Options.Metric == metric.Value && found.Options.Metric != metric.Value))
            {
                name = n;
                found = entry;
            }
        }

        if (found == null)
            throw new InvalidOperationException(
                $"$nearVector on '{fieldPath}' needs a vector index on that field, and collection '{_collectionName}' has none: "
                + $"create one with CreateVectorIndexAsync(\"{fieldPath}\", dimensions, metric).");
        if (metric.HasValue && found.Options.Metric != metric.Value)
            throw new InvalidOperationException(
                $"$nearVector on '{fieldPath}' asks for metric {metric.Value}, but vector index '{name}' uses {found.Options.Metric}: "
                + "omit $metric to use the index's metric, or create a vector index with the metric you need.");
        if (dimensions != found.Options.Dimensions)
            throw new ArgumentException(
                $"$nearVector on '{fieldPath}' has a vector of {dimensions} dimensions, but vector index '{name}' has {found.Options.Dimensions}.");
        return name!;
    }

    /// <summary>
    /// Performs a vector similarity search using the named vector index.
    /// The field must have been indexed via <see cref="CreateVectorIndexAsync"/>.
    /// </summary>
    /// <param name="indexName">Name of the vector index.</param>
    /// <param name="query">Query vector (must match the index dimensionality).</param>
    /// <param name="k">Maximum number of nearest neighbours to return.</param>
    /// <param name="efSearch">HNSW efSearch parameter (higher = more recall, slower). Default 100.</param>
    public async IAsyncEnumerable<BsonDocument> VectorSearchAsync(string indexName, float[] query, int k, int efSearch = 100)
    {
        if (!_secondaryIndexes.TryGetValue(indexName, out var entry) || entry.Kind != DynamicIndexKind.Vector || entry.Vector == null)
            throw new ArgumentException($"Vector index '{indexName}' not found on collection '{_collectionName}'");

        foreach (var result in entry.Vector.Search(query, k, efSearch, null))
        {
            var doc = ReadDocumentAt(result.Location, 0UL);
            if (doc != null) yield return doc;
        }
    }

    /// <summary>
    /// Returns documents within a radius (km) of a geographic centre point.
    /// The field must have been indexed via <see cref="CreateSpatialIndexAsync"/>.
    /// </summary>
    public async IAsyncEnumerable<BsonDocument> NearAsync(string indexName, (double Latitude, double Longitude) center, double radiusKm)
    {
        if (!_secondaryIndexes.TryGetValue(indexName, out var entry) || entry.Kind != DynamicIndexKind.Spatial || entry.Spatial == null)
            throw new ArgumentException($"Spatial index '{indexName}' not found on collection '{_collectionName}'");

        foreach (var loc in entry.Spatial.SearchNear(center.Latitude, center.Longitude, radiusKm, null))
        {
            var doc = ReadDocumentAt(loc, 0UL);
            if (doc != null) yield return doc;
        }
    }

    /// <summary>
    /// Returns documents within a rectangular geographic area.
    /// The field must have been indexed via <see cref="CreateSpatialIndexAsync"/>.
    /// </summary>
    public async IAsyncEnumerable<BsonDocument> WithinAsync(string indexName, (double Latitude, double Longitude) min, (double Latitude, double Longitude) max)
    {
        if (!_secondaryIndexes.TryGetValue(indexName, out var entry) || entry.Kind != DynamicIndexKind.Spatial || entry.Spatial == null)
            throw new ArgumentException($"Spatial index '{indexName}' not found on collection '{_collectionName}'");

        var area = new GeoBox(min.Latitude, min.Longitude, max.Latitude, max.Longitude);
        foreach (var loc in entry.Spatial.Search(area, null))
        {
            var doc = ReadDocumentAt(loc, 0UL);
            if (doc != null) yield return doc;
        }
    }

    /// <summary>
    /// Returns the <paramref name="k"/> documents that best match <paramref name="query"/> in a
    /// full-text index, best first, each with its BM25 relevance score.
    /// The field must have been indexed via <see cref="CreateFullTextIndexAsync"/>.
    /// </summary>
    /// <param name="indexName">The name of the full-text index to search.</param>
    /// <param name="query">The terms to look for, analyzed like the indexed text.</param>
    /// <param name="k">Maximum number of documents to return.</param>
    /// <param name="matchAllTerms">
    /// <c>true</c> (the default) to return only documents containing every query term;
    /// <c>false</c> to return documents containing any of them, ranked by relevance.
    /// </param>
    public async IAsyncEnumerable<FullTextSearchResult<BsonDocument>> FullTextSearchAsync(
        string indexName,
        string query,
        int k,
        bool matchAllTerms = true,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        if (!_secondaryIndexes.TryGetValue(indexName, out var entry) || entry.Kind != DynamicIndexKind.FullText || entry.FullText == null)
            throw new ArgumentException($"Full-text index '{indexName}' not found on collection '{_collectionName}'");

        int returned = 0;
        foreach (var (location, score) in entry.FullText.SearchExpanding(query, k, matchAllTerms, null))
        {
            ct.ThrowIfCancellationRequested();
            var doc = ReadDocumentAt(location, 0UL);
            if (doc == null) continue;

            // Re-check the hit, so a stale posting can never surface another document; candidates
            // past the first k are taken until k hits survive the re-check.
            var text = entry.Path.TryGetNestedValue(doc, out var val) && val.IsString ? val.AsString : null;
            if (!(matchAllTerms ? FullTextAnalyzer.Matches(text, query) : FullTextAnalyzer.MatchesAny(text, query))) continue;

            yield return new FullTextSearchResult<BsonDocument>(doc, score);
            if (++returned == k) yield break;
        }
    }

    /// <summary>
    /// Asynchronously yields documents matching the specified predicate.
    /// </summary>
    public async IAsyncEnumerable<BsonDocument> FindAsync(Func<BsonDocument, bool> predicate, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        if (predicate == null) throw new ArgumentNullException(nameof(predicate));
        await foreach (var doc in FindAllAsync(ct))
        {
            ct.ThrowIfCancellationRequested();
            if (predicate(doc)) yield return doc;
        }
    }

    #endregion

    #region Update
    public ValueTask<bool> UpdateAsync(BsonId id, BsonDocument newDocument, CancellationToken ct = default)
    {
        return UpdateAsync(id, newDocument, null, ct);
    }
    /// <summary>
    /// Updates a document by its BsonId asynchronously. Replaces the entire document.
    /// </summary>
    /// <remarks>
    /// With a caller-owned <paramref name="transaction"/>: if the call throws
    /// <see cref="BLiteValidationException"/> (duplicate key, vector dimension mismatch, document or
    /// key too large), it wrote nothing and the transaction stays active, so the caller can catch it,
    /// carry on and commit. Any other failure while writing rolls the transaction back
    /// (<see cref="ITransaction.State"/> becomes <see cref="TransactionState.Aborted"/>), so that a
    /// half-applied write, with the data and its indexes out of step, can never be committed.
    /// </remarks>
    public async ValueTask<bool> UpdateAsync(BsonId id, BsonDocument newDocument, ITransaction? transaction, CancellationToken ct = default)
    {
        if (newDocument == null) throw new ArgumentNullException(nameof(newDocument));

        var sw = _storage.MetricsDispatcher != null ? Metrics.ValueStopwatch.StartNew() : default;
        bool success = false;
        bool autoCommit = transaction == null;

        WriteFailure.EnsureWritable(transaction);

        if (!await _collectionLock.WaitAsync(WriteLockTimeoutMs, ct))
            throw new TimeoutException("Timed out acquiring collection lock (Update).");

        try
        {
            for (int attempt = 1; ; attempt++)
            {
                transaction ??= _storage.BeginTransaction(IsolationLevel.ReadCommitted);
                try
                {
                    var key = new IndexKey(id.ToBytes());
                    if (!_primaryIndex.TryFind(key, out var oldLocation, transaction.TransactionId))
                        return false;

                    await UpdateAtLocationCore(id, key, newDocument, oldLocation, transaction);

                    if (autoCommit) await transaction.CommitAsync(ct);
                    success = true;
                    return true;
                }
                catch (Exception ex) when (WriteFailure.ShouldRetry(transaction, autoCommit, ex, attempt))
                {
                    // Rolled back and nothing written: run again in a new transaction (#304).
                    transaction = null;
                }
                catch (Exception ex)
                {
                    await WriteFailure.HandleAsync(transaction, autoCommit, ex);
                    throw;
                }
            }
        }
        finally
        {
            _collectionLock.Release();
            if (sw.IsActive)
                _storage.MetricsDispatcher?.Publish(new Metrics.MetricEvent
                {
                    Timestamp      = sw.StartTimestamp,
                    Type           = Metrics.MetricEventType.CollectionUpdate,
                    ElapsedMicros  = sw.GetElapsedMicros(),
                    CollectionName = _collectionName,
                    Success        = success,
                });
        }
    }

    /// <summary>
    /// Replaces the document at an already-resolved primary-index location.
    /// Callers that already hold <paramref name="oldLocation"/> from their own
    /// <c>_primaryIndex.TryFind</c> (e.g. <see cref="UpsertCore"/>) use this to avoid a
    /// second lookup for the same key.
    /// </summary>
    private async Task UpdateAtLocationCore(BsonId id, IndexKey key, BsonDocument newDocument, DocumentLocation oldLocation, ITransaction transaction)
    {
        var oldDoc = ReadDocumentAt(oldLocation, transaction.TransactionId);

        if (!newDocument.TryGetId(out _))
            newDocument = PrependId(newDocument, id);

        // Everything that can reject the document is checked before any page is written.
        ValidateWrite(id, key, newDocument, oldDoc, isInsert: false, transaction);

        // A document that is not larger than before stays in its slot, so the entries of keys
        // that did not change stay valid and are left alone (see IndexUpdate).
        var docData = newDocument.RawData;
        DocumentLocation newLocation;
        if (TryUpdateInPlace(oldLocation, docData, transaction))
        {
            newLocation = oldLocation;
        }
        else
        {
            DeleteSlot(oldLocation, transaction);

            var pageId = FindPageWithSpace(docData.Length + SlotEntry.Size, transaction.TransactionId);
            if (pageId == 0) pageId = AllocateNewDataPage(transaction);
            var slotIndex = InsertIntoPage(pageId, docData, transaction);
            newLocation = new DocumentLocation(pageId, slotIndex);

            // The id is unchanged: re-point its entry rather than inserting it again, which
            // also lets an id stored before MaxKeySize was lowered (#217) follow its document.
            if (!_primaryIndex.Relocate(key, oldLocation, newLocation, transaction.TransactionId))
                _primaryIndex.Insert(key, newLocation, transaction.TransactionId);
        }

        foreach (var (_, idx) in _secondaryIndexes)
            IndexUpdate(idx, oldDoc, newDocument, oldLocation, newLocation, transaction);

        await NotifyCdcAsync(OperationType.Update, id, transaction, newDocument.RawData);
    }

    /// <summary>
    /// Inserts <paramref name="document"/> if it has no <c>_id</c> or that id is not present
    /// in the collection, otherwise replaces the existing document with the same id.
    /// Resolved with a single primary-index lookup — not a separate Find followed by
    /// Insert/Update.
    /// </summary>
    public ValueTask<UpsertResult<BsonId>> UpsertAsync(BsonDocument document, CancellationToken ct = default)
        => UpsertAsync(document, null, ct);

    /// <inheritdoc cref="UpsertAsync(BsonDocument, CancellationToken)"/>
    /// <remarks>
    /// With a caller-owned <paramref name="transaction"/>: if the call throws
    /// <see cref="BLiteValidationException"/> (duplicate key, vector dimension mismatch, document or
    /// key too large), it wrote nothing and the transaction stays active, so the caller can catch it,
    /// carry on and commit. Any other failure while writing rolls the transaction back
    /// (<see cref="ITransaction.State"/> becomes <see cref="TransactionState.Aborted"/>), so that a
    /// half-applied write, with the data and its indexes out of step, can never be committed.
    /// </remarks>
    public async ValueTask<UpsertResult<BsonId>> UpsertAsync(BsonDocument document, ITransaction? transaction, CancellationToken ct = default)
    {
        if (document == null) throw new ArgumentNullException(nameof(document));

        var sw = _storage.MetricsDispatcher != null ? Metrics.ValueStopwatch.StartNew() : default;
        var auditOpts = _storage.AuditOptions;
        var auditVsw  = (auditOpts is not null && (auditOpts.Sink is not null || auditOpts.EnableMetrics))
            ? Metrics.ValueStopwatch.StartNew()
            : default;
        bool success = false;
        bool inserted = false;
        bool autoCommit = transaction == null;

        WriteFailure.EnsureWritable(transaction);

        if (!await _collectionLock.WaitAsync(WriteLockTimeoutMs, ct))
            throw new TimeoutException("Timed out acquiring collection lock (Upsert).");

        try
        {
            for (int attempt = 1; ; attempt++)
            {
                transaction ??= _storage.BeginTransaction(IsolationLevel.ReadCommitted);
                try
                {
                    var result = await UpsertCore(document, transaction);
                    inserted = result.Inserted;
                    if (autoCommit)
                    {
                        await transaction.CommitAsync(ct);
                        if (inserted && _retentionPolicy != null && (_retentionPolicy.Triggers & RetentionTrigger.OnInsert) != 0)
                            await ApplyRetentionAfterInsertAsync(ct);
                    }
                    else if (inserted && _retentionPolicy != null && (_retentionPolicy.Triggers & RetentionTrigger.OnInsert) != 0
                             && transaction is Transaction concreteTx)
                    {
                        concreteTx.OnCommit += () => _ = RunScheduledRetentionAsync();
                    }
                    success = true;
                    return result;
                }
                catch (Exception ex) when (WriteFailure.ShouldRetry(transaction, autoCommit, ex, attempt))
                {
                    // Rolled back and nothing written: run again in a new transaction (#304).
                    transaction = null;
                }
                catch (Exception ex)
                {
                    await WriteFailure.HandleAsync(transaction, autoCommit, ex);
                    throw;
                }
            }
        }
        finally
        {
            _collectionLock.Release();
            if (sw.IsActive)
                _storage.MetricsDispatcher?.Publish(new Metrics.MetricEvent
                {
                    Timestamp      = sw.StartTimestamp,
                    Type           = inserted ? Metrics.MetricEventType.CollectionInsert : Metrics.MetricEventType.CollectionUpdate,
                    ElapsedMicros  = sw.GetElapsedMicros(),
                    CollectionName = _collectionName,
                    Success        = success,
                });

            // ── AUDIT: only when this call actually inserted, matching InsertAsync ──
            if (auditVsw.IsActive && success && inserted)
            {
                var elapsed  = auditVsw.GetElapsed();
                var userId   = (auditOpts!.ContextProvider ?? AmbientAuditContext.Instance).GetCurrentUserId();
                var txId     = transaction?.TransactionId ?? 0UL;
                var docBytes = document.RawData.Length;

                var evt = new InsertAuditEvent(
                    TransactionId:      txId,
                    CollectionName:     _collectionName,
                    DocumentSizeBytes:  docBytes,
                    Elapsed:            elapsed,
                    UserId:             userId);

                auditOpts.Sink?.OnInsert(evt);
                _storage.AuditMetrics?.RecordInsert(elapsed);

                if (auditOpts.SlowOperationThreshold is { } threshold && elapsed > threshold)
                {
                    auditOpts.Sink?.OnSlowOperation(new SlowOperationEvent(
                        SlowOperationType.Insert,
                        CollectionName: _collectionName,
                        Elapsed:        elapsed,
                        Detail:         null));
                }
            }
        }
    }

    /// <summary>
    /// Upserts multiple documents in a single transaction. Each document is resolved with
    /// its own single primary-index lookup, in list order.
    /// </summary>
    public ValueTask<List<UpsertResult<BsonId>>> UpsertBulkAsync(IEnumerable<BsonDocument> documents, CancellationToken ct = default)
        => UpsertBulkAsync(documents, null, ct);

    /// <inheritdoc cref="UpsertBulkAsync(IEnumerable{BsonDocument}, CancellationToken)"/>
    /// <remarks>
    /// With a caller-owned <paramref name="transaction"/> the call is all or nothing: if the first
    /// document is rejected with <see cref="BLiteValidationException"/> (duplicate key, vector
    /// dimension mismatch, document or key too large), nothing was written and the transaction stays
    /// active. Any other failure, including a rejected document after earlier documents of the batch
    /// were written, rolls the transaction back (<see cref="ITransaction.State"/> becomes
    /// <see cref="TransactionState.Aborted"/>).
    /// </remarks>
    public async ValueTask<List<UpsertResult<BsonId>>> UpsertBulkAsync(IEnumerable<BsonDocument> documents, ITransaction? transaction, CancellationToken ct = default)
    {
        if (documents == null) throw new ArgumentNullException(nameof(documents));
        // Read once: a write retried after a conflict (#304) runs over the same items.
        var documentList = documents.ToList();
        bool autoCommit = transaction == null;

        WriteFailure.EnsureWritable(transaction);

        if (!await _collectionLock.WaitAsync(WriteLockTimeoutMs, ct))
            throw new TimeoutException("Timed out acquiring collection lock (UpsertBulk).");

        var results = new List<UpsertResult<BsonId>>();
        try
        {
            for (int attempt = 1; ; attempt++)
            {
                transaction ??= _storage.BeginTransaction(IsolationLevel.ReadCommitted);
                try
                {
                    bool anyInserted = false;
                    foreach (var doc in documentList)
                    {
                        ct.ThrowIfCancellationRequested();
                        var result = await UpsertCore(doc, transaction);
                        anyInserted |= result.Inserted;
                        results.Add(result);
                    }

                    if (autoCommit)
                    {
                        await transaction.CommitAsync(ct);
                        if (anyInserted && _retentionPolicy != null && (_retentionPolicy.Triggers & RetentionTrigger.OnInsert) != 0)
                            await ApplyRetentionAfterInsertAsync(ct);
                    }
                    else if (anyInserted && _retentionPolicy != null && (_retentionPolicy.Triggers & RetentionTrigger.OnInsert) != 0
                             && transaction is Transaction concreteTx)
                    {
                        concreteTx.OnCommit += () => _ = RunScheduledRetentionAsync();
                    }
                    return results;
                }
                catch (Exception ex) when (WriteFailure.ShouldRetry(transaction, autoCommit, ex, attempt))
                {
                    // Rolled back and nothing written: run again in a new transaction (#304).
                    transaction = null;
                    results.Clear();
                }
                catch (Exception ex)
                {
                    await WriteFailure.HandleAsync(transaction, autoCommit, ex, callHasWritten: results.Count > 0);
                    throw;
                }
            }
        }
        finally
        {
            _collectionLock.Release();
        }
    }

    /// <summary>
    /// Resolves the document's <c>_id</c>, then commits it with a single primary-index
    /// lookup: found → in-place/relocated replace via <see cref="UpdateAtLocationCore"/>;
    /// not found or absent → insert via <see cref="InsertCore"/>.
    /// </summary>
    private async Task<UpsertResult<BsonId>> UpsertCore(BsonDocument document, ITransaction transaction)
    {
        if (!document.TryGetId(out var id) || id.IsEmpty)
        {
            var newId = await InsertCore(document, transaction);
            return new UpsertResult<BsonId>(newId, Inserted: true);
        }

        var key = new IndexKey(id.ToBytes());
        if (_primaryIndex.TryFind(key, out var oldLocation, transaction.TransactionId))
        {
            await UpdateAtLocationCore(id, key, document, oldLocation, transaction);
            return new UpsertResult<BsonId>(id, Inserted: false);
        }
        else
        {
            var insertedId = await InsertCore(document, transaction);
            return new UpsertResult<BsonId>(insertedId, Inserted: true);
        }
    }

    public ValueTask<int> UpdateBulkAsync(IEnumerable<(BsonId Id, BsonDocument Document)> updates, CancellationToken ct = default)
    {
        return UpdateBulkAsync(updates, null, ct);
    }
    /// <summary>
    /// Updates multiple documents asynchronously in a single transaction.
    /// Returns the number of documents successfully updated.
    /// </summary>
    /// <remarks>
    /// With a caller-owned <paramref name="transaction"/> the call is all or nothing: if the first
    /// document is rejected with <see cref="BLiteValidationException"/> (duplicate key, vector
    /// dimension mismatch, document or key too large), nothing was written and the transaction stays
    /// active. Any other failure, including a rejected document after earlier documents of the batch
    /// were written, rolls the transaction back (<see cref="ITransaction.State"/> becomes
    /// <see cref="TransactionState.Aborted"/>).
    /// </remarks>
    public async ValueTask<int> UpdateBulkAsync(IEnumerable<(BsonId Id, BsonDocument Document)> updates, ITransaction? transaction, CancellationToken ct = default)
    {
        if (updates == null) throw new ArgumentNullException(nameof(updates));
        // Read once: a write retried after a conflict (#304) runs over the same items.
        var updateList = updates.ToList();
        bool autoCommit = transaction == null;

        WriteFailure.EnsureWritable(transaction);

        if (!await _collectionLock.WaitAsync(WriteLockTimeoutMs, ct))
            throw new TimeoutException("Timed out acquiring collection lock (UpdateBulk).");

        var count = 0;
        try
        {
            for (int attempt = 1; ; attempt++)
            {
                transaction ??= _storage.BeginTransaction(IsolationLevel.ReadCommitted);
                try
                {
                    foreach (var (id, doc) in updateList)
                    {
                        ct.ThrowIfCancellationRequested();
                        var key = new IndexKey(id.ToBytes());
                        if (!_primaryIndex.TryFind(key, out var oldLocation, transaction.TransactionId))
                            continue;

                        await UpdateAtLocationCore(id, key, doc, oldLocation, transaction);
                        count++;
                    }
                    if (autoCommit) await transaction.CommitAsync(ct);
                    return count;
                }
                catch (Exception ex) when (WriteFailure.ShouldRetry(transaction, autoCommit, ex, attempt))
                {
                    // Rolled back and nothing written: run again in a new transaction (#304).
                    transaction = null;
                    count = 0;
                }
                catch (Exception ex)
                {
                    await WriteFailure.HandleAsync(transaction, autoCommit, ex, callHasWritten: count > 0);
                    throw;
                }
            }
        }
        finally
        {
            _collectionLock.Release();
        }
    }

    #endregion

    #region Delete

    public ValueTask<bool> DeleteAsync(BsonId id, CancellationToken ct = default)
    {
        return DeleteAsync(id, null, ct);
    }

    /// <summary>
    /// Deletes a document by its BsonId asynchronously.
    /// </summary>
    /// <remarks>
    /// With a caller-owned <paramref name="transaction"/>, a failure while writing rolls the
    /// transaction back (<see cref="ITransaction.State"/> becomes <see cref="TransactionState.Aborted"/>),
    /// so that a half-applied delete can never be committed.
    /// </remarks>
    public async ValueTask<bool> DeleteAsync(BsonId id, ITransaction? transaction, CancellationToken ct = default)
    {
        var sw = _storage.MetricsDispatcher != null ? Metrics.ValueStopwatch.StartNew() : default;
        bool success = false;
        bool autoCommit = transaction == null;

        WriteFailure.EnsureWritable(transaction);

        if (!await _collectionLock.WaitAsync(WriteLockTimeoutMs, ct))
            throw new TimeoutException("Timed out acquiring collection lock (Delete).");

        try
        {
            for (int attempt = 1; ; attempt++)
            {
                transaction ??= _storage.BeginTransaction(IsolationLevel.ReadCommitted);
                try
                {
                    var key = new IndexKey(id.ToBytes());
                    if (!_primaryIndex.TryFind(key, out var location, transaction.TransactionId))
                        return false;

                    var doc = ReadDocumentAt(location, transaction.TransactionId);
                    _primaryIndex.Delete(key, location, transaction.TransactionId);

                    if (doc != null)
                    {
                        foreach (var (_, idx) in _secondaryIndexes)
                            IndexDelete(idx, doc, location, transaction);
                    }

                    DeleteSlot(location, transaction);
                    await NotifyCdcAsync(OperationType.Delete, id, transaction);
                    if (autoCommit) await transaction.CommitAsync(ct);
                    success = true;
                    return true;
                }
                catch (Exception ex) when (WriteFailure.ShouldRetry(transaction, autoCommit, ex, attempt))
                {
                    // Rolled back and nothing written: run again in a new transaction (#304).
                    transaction = null;
                }
                catch (Exception ex)
                {
                    await WriteFailure.HandleAsync(transaction, autoCommit, ex);
                    throw;
                }
            }
        }
        finally
        {
            _collectionLock.Release();
            if (sw.IsActive)
                _storage.MetricsDispatcher?.Publish(new Metrics.MetricEvent
                {
                    Timestamp      = sw.StartTimestamp,
                    Type           = Metrics.MetricEventType.CollectionDelete,
                    ElapsedMicros  = sw.GetElapsedMicros(),
                    CollectionName = _collectionName,
                    Success        = success,
                });
        }
    }

    public async ValueTask<int> DeleteBulkAsync(IEnumerable<BsonId> ids, CancellationToken ct = default)
    {
        return await DeleteBulkAsync(ids, null, ct);
    }
    /// <summary>
    /// Deletes multiple documents asynchronously in a single transaction.
    /// Returns the number of documents successfully deleted.
    /// </summary>
    /// <remarks>
    /// With a caller-owned <paramref name="transaction"/>, a failure while writing rolls the
    /// transaction back (<see cref="ITransaction.State"/> becomes <see cref="TransactionState.Aborted"/>),
    /// so that a half-applied delete can never be committed.
    /// </remarks>
    public async ValueTask<int> DeleteBulkAsync(IEnumerable<BsonId> ids, ITransaction? transaction, CancellationToken ct = default)
    {
        if (ids == null) throw new ArgumentNullException(nameof(ids));
        // Read once: a write retried after a conflict (#304) runs over the same items.
        var idList = ids.ToList();
        bool autoCommit = transaction == null;

        WriteFailure.EnsureWritable(transaction);

        if (!await _collectionLock.WaitAsync(WriteLockTimeoutMs, ct))
            throw new TimeoutException("Timed out acquiring collection lock (DeleteBulk).");

        try
        {
            for (int attempt = 1; ; attempt++)
            {
                transaction ??= _storage.BeginTransaction(IsolationLevel.ReadCommitted);
                try
                {
                    var count = 0;
                    foreach (var id in idList)
                    {
                        ct.ThrowIfCancellationRequested();
                        var key = new IndexKey(id.ToBytes());
                        if (!_primaryIndex.TryFind(key, out var location, transaction.TransactionId))
                            continue;

                        var doc = ReadDocumentAt(location, transaction.TransactionId);
                        _primaryIndex.Delete(key, location, transaction.TransactionId);

                        if (doc != null)
                        {
                            foreach (var (_, idx) in _secondaryIndexes)
                                IndexDelete(idx, doc, location, transaction);
                        }

                        DeleteSlot(location, transaction);
                        await NotifyCdcAsync(OperationType.Delete, id, transaction);
                        count++;
                    }
                    if (autoCommit) await transaction.CommitAsync(ct);
                    return count;
                }
                catch (Exception ex) when (WriteFailure.ShouldRetry(transaction, autoCommit, ex, attempt))
                {
                    // Rolled back and nothing written: run again in a new transaction (#304).
                    transaction = null;
                }
                catch (Exception ex)
                {
                    await WriteFailure.HandleAsync(transaction, autoCommit, ex);
                    throw;
                }
            }
        }
        finally
        {
            _collectionLock.Release();
        }
    }

    /// <summary>
    /// Deletes all documents in the collection.
    /// The collection structure (indexes, metadata) is preserved.
    /// </summary>
    /// <returns>Number of documents deleted.</returns>
    public async Task<int> TruncateAsync(CancellationToken ct = default)
    {
        if (!await _collectionLock.WaitAsync(WriteLockTimeoutMs, ct).ConfigureAwait(false))
            throw new TimeoutException("Timed out acquiring collection lock (TruncateAsync).");

        int deleted = 0;
        try
        {
            for (int attempt = 1; ; attempt++)
            {
                var transaction = _storage.BeginTransaction(IsolationLevel.ReadCommitted);
                try
                {
                    // Collect all keys first to avoid modifying the index while iterating.
                    var keys = new List<IndexKey>();
                    foreach (var entry in _primaryIndex.Range(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, 0UL))
                    {
                        ct.ThrowIfCancellationRequested();
                        keys.Add(entry.Key);
                    }

                    foreach (var key in keys)
                    {
                        ct.ThrowIfCancellationRequested();
                        if (!_primaryIndex.TryFind(key, out var location, transaction.TransactionId))
                            continue;

                        var doc = ReadDocumentAt(location, transaction.TransactionId);
                        _primaryIndex.Delete(key, location, transaction.TransactionId);

                        if (doc != null)
                        {
                            foreach (var (_, idx) in _secondaryIndexes)
                                IndexDelete(idx, doc, location, transaction);
                        }

                        DeleteSlot(location, transaction);
                        deleted++;
                    }

                    await transaction.CommitAsync(ct).ConfigureAwait(false);
                    break;
                }
                catch (Exception ex) when (WriteFailure.ShouldRetry(transaction, ownsTransaction: true, ex, attempt))
                {
                    // Rolled back and nothing written: run again in a new transaction (#304).
                    deleted = 0;
                }
                catch (Exception ex)
                {
                    await WriteFailure.HandleAsync(transaction, ownsTransaction: true, ex).ConfigureAwait(false);
                    throw;
                }
            }
        }
        finally
        {
            _collectionLock.Release();
        }

        return deleted;
    }

    #endregion

    #region Vacuum / Secure Erase

    /// <summary>
    /// Compacts all data pages in this collection, securely erasing freed byte ranges
    /// by zero-filling the free space area of every page after compaction.
    /// <para>
    /// Acquires the collection write lock for the duration of the operation —
    /// no concurrent writes to this collection are allowed while VACUUM runs.
    /// </para>
    /// </summary>
    public async Task VacuumAsync(VacuumOptions? options = null, CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();

        if (!await _collectionLock.WaitAsync(WriteLockTimeoutMs, ct).ConfigureAwait(false))
            throw new TimeoutException("Timed out acquiring collection write lock (VacuumAsync).");

        var sw = _storage.MetricsDispatcher != null ? Metrics.ValueStopwatch.StartNew() : default;
        long bytesFreed = 0;
        bool success = false;
        try
        {
            var buffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
            var scratch = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
            try
            {
                var transaction = _storage.BeginTransaction(IsolationLevel.ReadCommitted);
                try
                {
                    bool secureErase = options?.SecureErase ?? true;
                    foreach (var pageId in _storage.GetCollectionPageIds(_collectionName))
                    {
                        ct.ThrowIfCancellationRequested();

                        _storage.ReadPage(pageId, transaction.TransactionId, buffer);
                        var header = SlottedPageHeader.ReadFrom(buffer.AsSpan(0, SlottedPageHeader.Size));

                        if (header.PageType != PageType.Data)
                            continue;

                        // Compact the page. Pass the reusable scratch buffer to avoid
                        // a per-page ArrayPool rent inside CompactAndErase.
                        // Zero-filling (secure erase) is conditional on the option.
                        SlottedPageUtils.CompactAndErase(
                            buffer.AsSpan(0, _storage.PageSize), scratch, secureErase);

                        var compactedHdr = SlottedPageHeader.ReadFrom(
                            buffer.AsSpan(0, SlottedPageHeader.Size));
                        int freeBytes = compactedHdr.FreeSpaceEnd - compactedHdr.FreeSpaceStart;
                        if (freeBytes > 0)
                        {
                            bytesFreed += freeBytes;
                            _storage.WritePage(pageId, transaction.TransactionId,
                                buffer.AsSpan(0, _storage.PageSize));
                            SnapshotFsiForTransaction(transaction, pageId);
                            _fsi.Update(pageId, compactedHdr.AvailableFreeSpace);
                        }
                    }

                    await transaction.CommitAsync(ct).ConfigureAwait(false);
                }
                catch
                {
                    await transaction.RollbackAsync().ConfigureAwait(false);
                    throw;
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(scratch);
                ArrayPool<byte>.Shared.Return(buffer);
            }

            // Optionally rebuild all secondary indexes from scratch.
            if (options?.RebuildIndexes == true && _secondaryIndexes.Count > 0)
            {
                // Replace every secondary index with a fresh, empty instance.
                var rebuildEntries = new Dictionary<string, DynamicSecondaryIndex>(_secondaryIndexes.Count, StringComparer.OrdinalIgnoreCase);
                foreach (var (name, entry) in _secondaryIndexes)
                {
                    DynamicSecondaryIndex freshEntry = entry.Kind switch
                    {
                        // A typed index stays typed, and as it is if its keys cannot be derived (#362).
                        DynamicIndexKind.BTree when entry.HasTypedKeys => CreateTypedCopy(entry) ?? entry,
                        DynamicIndexKind.BTree    => new DynamicSecondaryIndex(new BTreeIndex(_storage, entry.Options), entry.FieldPath, entry.Options),
                        DynamicIndexKind.Vector   => new DynamicSecondaryIndex(new VectorSearchIndex(_storage, entry.Options), entry.FieldPath, entry.Options),
                        DynamicIndexKind.Spatial  => new DynamicSecondaryIndex(new RTreeIndex(_storage, entry.Options, 0), entry.FieldPath, entry.Options),
                        DynamicIndexKind.FullText => new DynamicSecondaryIndex(new FullTextIndex(_storage, entry.Options), entry.FieldPath, entry.Options),
                        _                         => entry
                    };
                    rebuildEntries[name] = freshEntry;
                }

                // Only the entries actually rebuilt get swapped and their old trees freed.
                var rebuilt = rebuildEntries.Where(kv => !ReferenceEquals(kv.Value, _secondaryIndexes[kv.Key])).ToList();

                var rebuildTxn = _storage.BeginTransaction(IsolationLevel.ReadCommitted);
                try
                {
                    foreach (var e in _primaryIndex.Range(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, rebuildTxn.TransactionId))
                    {
                        ct.ThrowIfCancellationRequested();
                        // A document that cannot be read or indexed fails the rebuild, as in the typed
                        // collection (#170): the old indexes stay in place rather than being replaced
                        // by incomplete copies.
                        var doc = ReadDocumentAt(e.Location, rebuildTxn.TransactionId);
                        if (doc != null)
                        {
                            foreach (var (_, idx) in rebuilt)
                                IndexInsert(idx, doc, e.Location, rebuildTxn);
                        }
                    }
                    await rebuildTxn.CommitAsync(ct).ConfigureAwait(false);
                }
                catch
                {
                    // Collect the copies' pages through the transaction before rolling it back: pages
                    // added by splits are allocated outside the transaction but linked only from nodes
                    // written in it, so after the rollback they could not be found any more (#211).
                    var copyPages = new List<uint>();
                    foreach (var (_, copy) in rebuilt)
                    {
                        try { copyPages.AddRange(CollectIndexPages(copy, rebuildTxn.TransactionId)); }
                        catch { /* best-effort: never mask the original failure */ }
                    }

                    try { await rebuildTxn.RollbackAsync().ConfigureAwait(false); }
                    catch { /* best-effort: never mask the original failure */ }

                    FreePagesBestEffort(copyPages);
                    throw;
                }

                // Swap in the rebuilt indexes and persist their new root page IDs. The old trees are
                // collected first and freed only after the swap is persisted: a crash in between leaks
                // them, whereas the reverse order would let the next open free them a second time (#211).
                var previous = new List<(string Name, DynamicSecondaryIndex Entry, IReadOnlyList<uint> Pages)>(rebuilt.Count);
                foreach (var (name, _) in rebuilt)
                {
                    var old = _secondaryIndexes[name];
                    previous.Add((name, old, CollectIndexPages(old)));
                }

                foreach (var (name, entry) in rebuilt)
                    _secondaryIndexes[name] = entry;
                try
                {
                    PersistIndexMetadata();
                }
                catch
                {
                    // The old indexes stay registered, as on disk; the copies are unreachable, free them.
                    foreach (var (name, old, _) in previous)
                        _secondaryIndexes[name] = old;
                    var copyPages = new List<uint>();
                    foreach (var (_, copy) in rebuilt)
                    {
                        try { copyPages.AddRange(CollectIndexPages(copy)); }
                        catch { /* best-effort: never mask the original failure */ }
                    }
                    FreePagesBestEffort(copyPages);
                    throw;
                }

                foreach (var (_, _, pages) in previous)
                    FreePagesBestEffort(pages);
            }

            success = true;
        }
        finally
        {
            _collectionLock.Release();
            if (sw.IsActive)
            {
                _storage.MetricsDispatcher?.Publish(new Metrics.MetricEvent
                {
                    Timestamp     = sw.StartTimestamp,
                    Type          = Metrics.MetricEventType.Vacuum,
                    ElapsedMicros = sw.GetElapsedMicros(),
                    BytesFreed    = bytesFreed,
                    Success       = success,
                });
            }
        }
    }

    #endregion

    #region Index Management

    /// <summary>
    /// Creates a secondary B-Tree index on a field path.
    /// Supports nested properties using dot-notation (e.g., "address.city.name").
    /// </summary>
    public async Task CreateIndexAsync(string fieldPath, string? name = null, bool unique = false)
    {
        name ??= $"idx_{fieldPath.ToLowerInvariant()}";
        fieldPath = fieldPath.ToLowerInvariant();

        if (_secondaryIndexes.ContainsKey(name))
            throw new InvalidOperationException($"Index '{name}' already exists");

        // Register all key components for nested paths (e.g., "address.city.name" → ["address", "city", "name"])
        RegisterNestedPathKeys(fieldPath);

        var opts = unique ? IndexOptions.CreateUnique(fieldPath) : IndexOptions.CreateBTree(fieldPath);
        var btree = new BTreeIndex(_storage, opts);
        var entry = new DynamicSecondaryIndex(btree, fieldPath, opts);
        _secondaryIndexes[name] = entry;

        var transaction = _storage.BeginTransaction(IsolationLevel.ReadCommitted);
        try
        {
            foreach (var e in _primaryIndex.Range(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, transaction.TransactionId))
            {
                var doc = ReadDocumentAt(e.Location, transaction.TransactionId);
                if (doc != null) IndexInsert(entry, doc, e.Location, transaction);
            }
            await transaction.CommitAsync();

            PersistIndexMetadata();
        }
        catch
        {
            // A fill that fails (a duplicate value under a unique index) leaves no index behind, so
            // queries keep scanning and the caller can fix the data and retry (#271). The tree's
            // pages are collected through the transaction before it rolls back: pages added by
            // splits are linked only from nodes written in it (#211), as in VacuumAsync.
            if (_secondaryIndexes.TryGetValue(name, out var registered) && ReferenceEquals(registered, entry))
                _secondaryIndexes.Remove(name);

            IReadOnlyList<uint> pages = Array.Empty<uint>();
            try { pages = CollectIndexPages(entry, transaction.TransactionId); }
            catch { /* best-effort: never mask the original failure */ }

            if (transaction.State == TransactionState.Active)
            {
                try { await transaction.RollbackAsync(); }
                catch { /* best-effort: never mask the original failure */ }
            }

            FreePagesBestEffort(pages);
            throw;
        }
    }

    /// <summary>
    /// Creates a vector (HNSW) index for similarity search on a float-array field.
    /// The field must be stored as a BSON Array of numeric values.
    /// Supports nested properties using dot-notation.
    /// </summary>
    public async Task CreateVectorIndexAsync(string fieldPath, int dimensions, VectorMetric metric = VectorMetric.Cosine, string? name = null)
    {
        name ??= $"idx_vector_{fieldPath.ToLowerInvariant()}";
        fieldPath = fieldPath.ToLowerInvariant();

        if (_secondaryIndexes.ContainsKey(name))
            throw new InvalidOperationException($"Index '{name}' already exists");

        // Register all key components for nested paths
        RegisterNestedPathKeys(fieldPath);

        var opts = IndexOptions.CreateVector(dimensions, metric, 16, 200, fieldPath);
        var vector = new VectorSearchIndex(_storage, opts);
        var entry = new DynamicSecondaryIndex(vector, fieldPath, opts);
        _secondaryIndexes[name] = entry;

        var transaction = _storage.BeginTransaction(IsolationLevel.ReadCommitted);
        foreach (var e in _primaryIndex.Range(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, transaction.TransactionId))
        {
            var doc = ReadDocumentAt(e.Location, transaction.TransactionId);
            if (doc != null) IndexInsert(entry, doc, e.Location, transaction);
        }
        await transaction.CommitAsync();

        PersistIndexMetadata();
    }

    /// <summary>
    /// Creates a geospatial (R-Tree) index for <c>Near</c> and <c>Within</c> queries.
    /// The field must be stored as a BSON coordinates array <c>[lat, lon]</c>.
    /// Supports nested properties using dot-notation.
    /// </summary>
    public async Task CreateSpatialIndexAsync(string fieldPath, string? name = null)
    {
        name ??= $"idx_spatial_{fieldPath.ToLowerInvariant()}";
        fieldPath = fieldPath.ToLowerInvariant();

        if (_secondaryIndexes.ContainsKey(name))
            throw new InvalidOperationException($"Index '{name}' already exists");

        // Register all key components for nested paths
        RegisterNestedPathKeys(fieldPath);

        var opts = IndexOptions.CreateSpatial(fieldPath);
        var spatial = new RTreeIndex(_storage, opts, 0);
        var entry = new DynamicSecondaryIndex(spatial, fieldPath, opts);
        _secondaryIndexes[name] = entry;

        var transaction = _storage.BeginTransaction(IsolationLevel.ReadCommitted);
        foreach (var e in _primaryIndex.Range(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, transaction.TransactionId))
        {
            var doc = ReadDocumentAt(e.Location, transaction.TransactionId);
            if (doc != null) IndexInsert(entry, doc, e.Location, transaction);
        }
        await transaction.CommitAsync();

        PersistIndexMetadata();
    }

    /// <summary>
    /// Creates a full-text index on a string field (dot-notation for nested fields), filled from
    /// the documents already in the collection. Search it with <see cref="FullTextSearchAsync"/>.
    /// The default name is <c>idx_fts_{field}</c>.
    /// <para>
    /// Compatibility: the collection records that it requires full-text indexes, so BLite 5.3 and
    /// later versions without them refuse to open it. Older releases cannot refuse: do not open a
    /// database with full-text indexes for writing with BLite &lt; 5.3.
    /// </para>
    /// </summary>
    public async Task CreateFullTextIndexAsync(string fieldPath, string? name = null)
    {
        name ??= $"idx_fts_{fieldPath.ToLowerInvariant()}";
        fieldPath = fieldPath.ToLowerInvariant();

        // Block writers while the index is filled: a document inserted meanwhile would miss the
        // index, which only starts receiving writes once it is registered.
        if (!await _collectionLock.WaitAsync(WriteLockTimeoutMs).ConfigureAwait(false))
            throw new TimeoutException("Timed out acquiring collection write lock (CreateFullTextIndexAsync).");
        try
        {
            if (_secondaryIndexes.ContainsKey(name))
                throw new InvalidOperationException($"Index '{name}' already exists");

            RegisterNestedPathKeys(fieldPath);

            var opts = IndexOptions.CreateBTree(fieldPath);
            var entry = new DynamicSecondaryIndex(new FullTextIndex(_storage, opts), fieldPath, opts);

            // Fill before registering, so a crash or a failure leaves no partial index persisted;
            // a failed fill or registration frees the index's pages.
            await FillUnregisteredIndexAsync(entry).ConfigureAwait(false);
            PublishIndex(name, entry, previous: null);
        }
        finally
        {
            _collectionLock.Release();
        }
    }

    /// <summary>
    /// Drops a secondary index by name and frees its pages. If the metadata cannot be saved, the
    /// index stays registered and the exception propagates.
    /// </summary>
    /// <exception cref="TimeoutException">The collection write lock could not be acquired.</exception>
    public bool DropIndex(string name)
    {
        // Writers hold the collection lock while they update the indexes inside their transaction.
        // Collecting and freeing the tree while an insert is mid-split would free pages its commit
        // then links into the index (#211).
        if (!_collectionLock.Wait(WriteLockTimeoutMs))
            throw new TimeoutException("Timed out acquiring collection write lock (DropIndex).");
        try
        {
            if (!_secondaryIndexes.TryGetValue(name, out var index))
                return false;

            // Free the tree only after the drop is persisted: a crash in between leaks the pages,
            // whereas the reverse order would let the next open free them a second time (#211).
            var pages = CollectIndexPages(index);
            _secondaryIndexes.Remove(name);
            try
            {
                PersistIndexMetadata();
            }
            catch
            {
                _secondaryIndexes[name] = index;
                throw;
            }

            FreePagesBestEffort(pages);
            return true;
        }
        finally
        {
            _collectionLock.Release();
        }
    }

    /// <summary>Lists all secondary index names.</summary>
    public IReadOnlyList<string> ListIndexes() => _secondaryIndexes.Keys.ToList();

    /// <summary>Gets all persisted schema versions for this collection.</summary>
    public IReadOnlyList<BsonSchema> GetSchemas()
    {
        var metadata = _storage.GetCollectionMetadata(_collectionName);
        if (metadata == null || metadata.SchemaRootPageId == 0)
            return Array.Empty<BsonSchema>();

        return _storage.GetSchemas(metadata.SchemaRootPageId);
    }

    /// <summary>Sets a new schema version for this collection and persists it.</summary>
    public void SetSchema(BsonSchema schema)
    {
        if (schema == null) throw new ArgumentNullException(nameof(schema));
        
        var metadata = _storage.GetCollectionMetadata(_collectionName) ?? new CollectionMetadata { Name = _collectionName };
        metadata.SchemaRootPageId = _storage.AppendSchema(metadata.SchemaRootPageId, schema);
        _storage.SaveCollectionMetadata(metadata);
        
        // Ensure all keys used in the schema are registered in the global key map
        _storage.RegisterKeys(schema.GetAllKeys().ToArray());
    }

    /// <summary>Gets the VectorSource configuration for this collection, or null if not configured.</summary>
    public VectorSourceConfig? GetVectorSource()
    {
        var metadata = _storage.GetCollectionMetadata(_collectionName);
        return metadata?.VectorSource;
    }

    /// <summary>Sets the VectorSource configuration for this collection and persists it.</summary>
    public void SetVectorSource(VectorSourceConfig? config)
    {
        var metadata = _storage.GetCollectionMetadata(_collectionName) ?? new CollectionMetadata { Name = _collectionName };
        metadata.VectorSource = config;
        _storage.SaveCollectionMetadata(metadata);
    }

    /// <summary>Returns typed descriptors for all secondary indexes on this collection.</summary>
    public IReadOnlyList<DynamicIndexDescriptor> GetIndexDescriptors()
    {
        return _secondaryIndexes.Select(kvp =>
        {
            var type = kvp.Value.Kind switch
            {
                DynamicIndexKind.Vector   => IndexType.Vector,
                DynamicIndexKind.Spatial  => IndexType.Spatial,
                DynamicIndexKind.FullText => IndexType.FullText,
                _                        => IndexType.BTree
            };
            return new DynamicIndexDescriptor(
                kvp.Key, type,
                kvp.Value.FieldPath,
                kvp.Value.Options.Dimensions,
                kvp.Value.Options.Metric,
                kvp.Value.Options.Unique);
        }).ToList();
    }

    internal void PersistIndexMetadata()
    {
        var metadata = _storage.GetCollectionMetadata(_collectionName) ?? new CollectionMetadata { Name = _collectionName };
        metadata.PrimaryRootPageId = _primaryIndex.RootPageId;
        metadata.Indexes.Clear();

        foreach (var (name, idx) in _secondaryIndexes)
        {
            var idxMeta = new IndexMetadata
            {
                Name = name,
                RootPageId = idx.RootPageId,
                // All the paths, as they were stored: a typed index can have several.
                PropertyPaths = idx.Options.Fields is { Length: > 0 } fields ? fields : new[] { idx.FieldPath },
                IsUnique = false
            };

            switch (idx.Kind)
            {
                case DynamicIndexKind.BTree:
                    idxMeta.Type = IndexType.BTree;
                    idxMeta.IsUnique = idx.Options.Unique;
                    idxMeta.KeyFormat = idx.KeyFormat;
                    break;
                case DynamicIndexKind.Vector:
                    idxMeta.Type = IndexType.Vector;
                    idxMeta.Dimensions = idx.Options.Dimensions;
                    idxMeta.Metric = idx.Options.Metric;
                    break;
                case DynamicIndexKind.Spatial:
                    idxMeta.Type = IndexType.Spatial;
                    break;
                case DynamicIndexKind.FullText:
                    idxMeta.Type = IndexType.FullText;
                    idxMeta.KeyFormat = idx.KeyFormat;
                    break;
            }

            metadata.Indexes.Add(idxMeta);
        }
        CollectionFeatures.SyncIndexFeatures(metadata);

        _storage.SaveCollectionMetadata(metadata);
    }

    // ── Index dispatch helpers ────────────────────────────────────────────────

    /// <summary>
    /// Throws <see cref="BLiteValidationException"/> if <paramref name="document"/> cannot be written:
    /// it is too large for a page, its id is already taken (insert) or too large, a unique index
    /// already holds its value, a vector does not match its index dimensions, or a B-Tree key is
    /// larger than a node page. Called before any page is written, so a rejected write leaves the
    /// data and every index untouched instead of failing halfway through the indexes.
    /// </summary>
    /// <param name="oldDocument">Stored version of the document on update; null on insert.</param>
    private void ValidateWrite(BsonId id, IndexKey key, BsonDocument document, BsonDocument? oldDocument, bool isInsert, ITransaction transaction)
    {
        var size = document.RawData.Length;
        if (!_isTimeSeries && size + SlotEntry.Size > _maxDocumentSizeForSinglePage)
            throw new BLiteValidationException(
                $"Document size {size} exceeds the {_maxDocumentSizeForSinglePage - SlotEntry.Size} bytes a DynamicCollection document may occupy (one page). DynamicCollection does not write overflow pages; a typed DocumentCollection does.");

        // An update keeps the id it was found by, so only a new id is checked: one stored before
        // MaxKeySize was lowered (#217) must not make its document impossible to update.
        if (isInsert && key.Data.Length > _primaryIndex.MaxKeySize)
            throw new BLiteValidationException(
                $"Id of {key.Data.Length} bytes is too large for the primary index of collection '{_collectionName}' (maximum {_primaryIndex.MaxKeySize} bytes).");

        if (isInsert && _primaryIndex.TryFind(key, out _, transaction.TransactionId))
            throw new BLiteValidationException(
                $"Duplicate key violation: a document with _id '{id}' already exists in collection '{_collectionName}'.");

        foreach (var (name, idx) in _secondaryIndexes)
        {
            if (idx.HasTypedKeys)
            {
                ValidateTypedKey(name, idx, id, key, document, oldDocument, transaction.TransactionId);
                continue;
            }

            if (!idx.Path.TryGetNestedValue(document, out var val)) continue;

            switch (idx.Kind)
            {
                case DynamicIndexKind.BTree:
                {
                    if (BsonValueToIndexKey(val) is not { } indexKey) break;

                    // On update an unchanged key keeps its entry (IndexUpdate leaves it in place
                    // or re-points it), so it is neither size-checked again (a key stored before
                    // MaxKeySize was lowered, #217, stays updatable) nor checked for uniqueness
                    // (documents that already share a value can still be updated).
                    if (oldDocument != null
                        && TryGetBTreeKey(oldDocument, idx, out var oldKey)
                        && oldKey.Data.SequenceEqual(indexKey.Data))
                        break;

                    if (indexKey.Data.Length > idx.BTree!.MaxKeySize)
                        throw new BLiteValidationException(
                            $"Key of {indexKey.Data.Length} bytes is too large for index '{name}' (maximum {idx.BTree.MaxKeySize} bytes).");

                    if (!idx.Options.Unique) break;

                    if (idx.BTree.TryFind(indexKey, out _, transaction.TransactionId))
                        throw new BLiteValidationException($"Duplicate key violation for unique index '{name}'");
                    break;
                }
                case DynamicIndexKind.Vector:
                {
                    float[]? vector;
                    try { vector = ExtractFloatVector(val); }
                    catch (InvalidOperationException ex)
                    {
                        throw new BLiteValidationException(
                            $"Field '{idx.FieldPath}' of vector index '{name}' is not a numeric array.", ex);
                    }

                    if (vector != null && vector.Length != idx.Options.Dimensions)
                        throw new BLiteValidationException(
                            $"Vector dimension mismatch for index '{name}'. Expected {idx.Options.Dimensions}, got {vector.Length}");
                    break;
                }
            }
        }
    }

    private void IndexInsert(DynamicSecondaryIndex idx, BsonDocument document, DocumentLocation location, ITransaction transaction)
    {
        if (idx.HasTypedKeys)
        {
            TypedIndexInsert(idx, document, location, transaction.TransactionId);
            return;
        }

        // Support nested paths with dot-notation (e.g., "address.city.name")
        if (!idx.Path.TryGetNestedValue(document, out var val)) return;

        switch (idx.Kind)
        {
            case DynamicIndexKind.BTree:
                var key = BsonValueToIndexKey(val);
                if (key.HasValue) idx.BTree!.Insert(key.Value, location, transaction.TransactionId);
                break;
            case DynamicIndexKind.Vector:
                var floats = ExtractFloatVector(val);
                if (floats != null) idx.Vector!.Insert(floats, location, transaction);
                break;
            case DynamicIndexKind.Spatial:
                var coords = ExtractCoordinates(val);
                if (coords.HasValue) idx.Spatial!.Insert(GeoBox.FromPoint(new GeoPoint(coords.Value.Lat, coords.Value.Lon)), location, transaction);
                break;
            case DynamicIndexKind.FullText:
                if (val.IsString) idx.FullText!.Insert(val.AsString, location, transaction);
                break;
        }
    }

    private void IndexDelete(DynamicSecondaryIndex idx, BsonDocument document, DocumentLocation location, ITransaction transaction)
    {
        if (idx.HasTypedKeys)
        {
            TypedIndexDelete(idx, document, location, transaction.TransactionId);
            return;
        }

        // Support nested paths with dot-notation
        if (!idx.Path.TryGetNestedValue(document, out var val)) return;

        switch (idx.Kind)
        {
            case DynamicIndexKind.BTree:
                var key = BsonValueToIndexKey(val);
                if (key.HasValue) idx.BTree!.Delete(key.Value, location, transaction.TransactionId);
                break;
            case DynamicIndexKind.Vector:
                var floats = ExtractFloatVector(val);
                if (floats != null) idx.Vector!.Delete(floats, location, transaction);
                break;
            case DynamicIndexKind.Spatial:
                var coords = ExtractCoordinates(val);
                if (coords.HasValue) idx.Spatial!.Delete(GeoBox.FromPoint(new GeoPoint(coords.Value.Lat, coords.Value.Lon)), location, transaction);
                break;
            case DynamicIndexKind.FullText:
                if (val.IsString) idx.FullText!.Delete(val.AsString, location, transaction);
                break;
        }
    }

    /// <summary>
    /// Moves a document's entry from <paramref name="oldDocument"/> at <paramref name="oldLocation"/>
    /// to <paramref name="newDocument"/> at <paramref name="newLocation"/>. An unchanged vector keeps
    /// its HNSW node, which is re-pointed instead of being replaced by a new one.
    /// </summary>
    private void IndexUpdate(DynamicSecondaryIndex idx, BsonDocument? oldDocument, BsonDocument newDocument, DocumentLocation oldLocation, DocumentLocation newLocation, ITransaction transaction)
    {
        if (idx.HasTypedKeys)
        {
            TypedIndexUpdate(idx, oldDocument, newDocument, oldLocation, newLocation, transaction.TransactionId);
            return;
        }

        if (oldDocument != null && idx.Kind == DynamicIndexKind.Vector
            && idx.Path.TryGetNestedValue(oldDocument, out var oldVal)
            && idx.Path.TryGetNestedValue(newDocument, out var newVal)
            && ExtractFloatVector(oldVal) is { } oldVector
            && ExtractFloatVector(newVal) is { } newVector
            && oldVector.AsSpan().SequenceEqual(newVector)
            && idx.Vector!.Relocate(oldVector, oldLocation, newLocation, transaction))
            return;

        // An unchanged B-Tree key keeps its entry: left alone when the document stayed in its
        // slot, re-pointed when it moved. Deleting and inserting it again would cost a search
        // through every copy of a duplicated key (keys here carry no document id), and would
        // fail for a key stored before MaxKeySize was lowered (#217).
        if (oldDocument != null && idx.Kind == DynamicIndexKind.BTree
            && TryGetBTreeKey(oldDocument, idx, out var oldKey)
            && TryGetBTreeKey(newDocument, idx, out var newKey)
            && oldKey.Data.SequenceEqual(newKey.Data))
        {
            bool moved = oldLocation.PageId != newLocation.PageId || oldLocation.SlotIndex != newLocation.SlotIndex;
            if (!moved || idx.BTree!.Relocate(oldKey, oldLocation, newLocation, transaction.TransactionId))
                return;
        }

        if (oldDocument != null) IndexDelete(idx, oldDocument, oldLocation, transaction);
        IndexInsert(idx, newDocument, newLocation, transaction);
    }

    /// <summary>The key <paramref name="document"/> has in the B-Tree index <paramref name="idx"/>, if any.</summary>
    private bool TryGetBTreeKey(BsonDocument document, DynamicSecondaryIndex idx, out IndexKey key)
    {
        key = default;
        if (!idx.Path.TryGetNestedValue(document, out var val) || BsonValueToIndexKey(val) is not { } k)
            return false;
        key = k;
        return true;
    }

    /// <summary>
    /// Overwrites the document at <paramref name="location"/> with <paramref name="data"/> when
    /// it fits in the slot it already has, so the document keeps its location. Returns
    /// <c>false</c>, writing nothing, when it does not fit or the slot is not a live data slot.
    /// </summary>
    private bool TryUpdateInPlace(DocumentLocation location, ReadOnlyMemory<byte> data, ITransaction transaction)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
        try
        {
            _storage.ReadPage(location.PageId, transaction.TransactionId, buffer);
            var header = SlottedPageHeader.ReadFrom(buffer);
            if (header.PageType != PageType.Data || location.SlotIndex >= header.SlotCount)
                return false;

            var slotOffset = SlottedPageHeader.Size + (location.SlotIndex * SlotEntry.Size);
            var slot = SlotEntry.ReadFrom(buffer.AsSpan(slotOffset));
            if (slot.Flags != SlotFlags.None || data.Length > slot.Length)
                return false;

            data.Span.CopyTo(buffer.AsSpan(slot.Offset, data.Length));
            // Erase the bytes the shorter document no longer uses, as DeleteSlot does.
            buffer.AsSpan(slot.Offset + data.Length, slot.Length - data.Length).Clear();
            slot.Length = (ushort)data.Length;
            slot.WriteTo(buffer.AsSpan(slotOffset));

            _storage.WritePage(location.PageId, transaction.TransactionId, buffer.AsSpan(0, _storage.PageSize));
            return true;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    #endregion

    #region Internal storage operations

    private BsonDocument? ReadDocumentAt(DocumentLocation location, ulong txnId)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
        try
        {
            _storage.ReadPage(location.PageId, txnId, buffer);
            var pageType = (PageType)buffer[4];

            // Freed or otherwise invalid page – entry is stale (e.g. after TS pruning).
            if (pageType == PageType.Free || pageType == PageType.Empty)
                return null;

            if (pageType == PageType.TimeSeries)
            {
                int offset = location.SlotIndex;
                if (offset < TimeSeriesPage.DataOffset || offset + 4 > buffer.Length)
                    return null;

                int size = BitConverter.ToInt32(buffer.AsSpan(offset, 4));
                if (size <= 0 || offset + size > buffer.Length)
                    return null;

                var data = buffer.AsSpan(offset, size).ToArray();
                return new BsonDocument(data, _storage.GetKeyReverseMap(), _storage.GetKeyMap());
            }

            var header = SlottedPageHeader.ReadFrom(buffer);

            if (location.SlotIndex >= header.SlotCount)
                return null;

            var slotOffset = SlottedPageHeader.Size + (location.SlotIndex * SlotEntry.Size);
            var slot = SlotEntry.ReadFrom(buffer.AsSpan(slotOffset));

            if (slot.Flags.HasFlag(SlotFlags.Deleted))
                return null;

            // A typed collection stores a document larger than a page across overflow pages;
            // the slot then holds [length][first overflow page][first chunk] (#301).
            if (slot.Flags.HasFlag(SlotFlags.HasOverflow))
            {
                var full = OverflowChainReader.Read(_storage, buffer, slot, txnId);
                return full == null ? null : new BsonDocument(full, _storage.GetKeyReverseMap(), _storage.GetKeyMap());
            }

            // Copy document data (buffer is pooled, data must outlive it)
            var docData = buffer.AsSpan(slot.Offset, slot.Length).ToArray();
            return new BsonDocument(docData, _storage.GetKeyReverseMap(), _storage.GetKeyMap());
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    /// <summary>Async version of <see cref="ReadDocumentAt"/>.</summary>
    private async ValueTask<BsonDocument?> ReadDocumentAtAsync(DocumentLocation location, ulong txnId, CancellationToken ct)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
        try
        {
            await _storage.ReadPageAsync(location.PageId, txnId, buffer.AsMemory(0, _storage.PageSize), ct);

            var pageType = (PageType)buffer[4];

            if (pageType == PageType.Free || pageType == PageType.Empty)
                return null;

            if (pageType == PageType.TimeSeries)
            {
                int offset = location.SlotIndex;
                if (offset < TimeSeriesPage.DataOffset || offset + 4 > buffer.Length)
                    return null;

                int size = BitConverter.ToInt32(buffer.AsSpan(offset, 4));
                if (size <= 0 || offset + size > buffer.Length)
                    return null;

                // ToArray() copies before buffer is returned to the pool
                var tsData = buffer.AsSpan(offset, size).ToArray();
                return new BsonDocument(tsData, _storage.GetKeyReverseMap(), _storage.GetKeyMap());
            }

            var header = SlottedPageHeader.ReadFrom(buffer);
            if (location.SlotIndex >= header.SlotCount) return null;

            var slotOffset = SlottedPageHeader.Size + (location.SlotIndex * SlotEntry.Size);
            var slot = SlotEntry.ReadFrom(buffer.AsSpan(slotOffset));
            if (slot.Flags.HasFlag(SlotFlags.Deleted)) return null;

            if (slot.Flags.HasFlag(SlotFlags.HasOverflow))
            {
                // Overflow document of a typed collection (#301); the reader copies what it
                // needs from the page buffer before it awaits.
                var full = await OverflowChainReader.ReadAsync(_storage, buffer, slot, txnId, ct).ConfigureAwait(false);
                return full == null ? null : new BsonDocument(full, _storage.GetKeyReverseMap(), _storage.GetKeyMap());
            }

            // Span created after the only await — safe; ToArray() copies before buffer is returned
            var docData = buffer.AsSpan(slot.Offset, slot.Length).ToArray();
            return new BsonDocument(docData, _storage.GetKeyReverseMap(), _storage.GetKeyMap());
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    /// <summary>Async exact-match lookup.</summary>
    public async ValueTask<BsonDocument?> FindByIdAsync(BsonId id, CancellationToken ct = default)
    {
        var key = new IndexKey(id.ToBytes());
        var (found, location) = await _primaryIndex.TryFindAsync(key, (ulong?)null, ct);
        if (!found) return null;
        return await ReadDocumentAtAsync(location, 0UL, ct);
    }

    /// <summary>Async full-collection scan.</summary>
    public async IAsyncEnumerable<BsonDocument> FindAllAsync([System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        var txnId = 0UL;

        await foreach (var entry in _primaryIndex
            .RangeAsync(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, txnId, ct)
            )
        {
            ct.ThrowIfCancellationRequested();
            var doc = await ReadDocumentAtAsync(entry.Location, txnId, ct);
            if (doc != null) yield return doc;
        }
    }

    /// <summary>Returns the number of documents in this collection.</summary>
    public async Task<int> CountAsync(CancellationToken ct = default)
    {
        var count = 0;
        await foreach (var _ in FindAllAsync(ct))
            count++;
        return count;
    }

    private uint FindPageWithSpace(int requiredBytes, ulong txnId)
    {
        if (_currentDataPage != 0)
        {
            if (_fsi.TryGetFreeBytes(_currentDataPage, out var freeBytes) && freeBytes >= requiredBytes && !_storage.IsPageLocked(_currentDataPage, txnId))
                return _currentDataPage;
        }

        // Use the cached _isPageLocked delegate to avoid per-call closure allocation.
        return _fsi.FindPage(requiredBytes, txnId, _isPageLocked);
    }

    private uint AllocateNewDataPage(ITransaction transaction)
    {
        var pageId = _storage.AllocateCollectionPage(_collectionName);
        var buffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
        try
        {
            buffer.AsSpan().Clear();
            var header = new SlottedPageHeader
            {
                PageId = pageId,
                PageType = PageType.Data,
                SlotCount = 0,
                FreeSpaceStart = SlottedPageHeader.Size,
                FreeSpaceEnd = (ushort)_storage.PageSize,
                NextOverflowPage = 0,
                TransactionId = 0
            };
            header.WriteTo(buffer);
            _storage.WritePage(pageId, transaction.TransactionId, buffer.AsSpan(0, _storage.PageSize));
            SnapshotFsiForTransaction(transaction, pageId);
            _fsi.Update(pageId, header.AvailableFreeSpace);
            _currentDataPage = pageId;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
        return pageId;
    }

    private ushort InsertIntoPage(uint pageId, ReadOnlyMemory<byte> data, ITransaction transaction)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
        try
        {
            _storage.ReadPage(pageId, transaction.TransactionId, buffer);
            var header = SlottedPageHeader.ReadFrom(buffer);

            if (header.PageType == PageType.Empty && header.FreeSpaceEnd == 0)
            {
                header = new SlottedPageHeader
                {
                    PageId = pageId,
                    PageType = PageType.Data,
                    SlotCount = 0,
                    FreeSpaceStart = SlottedPageHeader.Size,
                    FreeSpaceEnd = (ushort)_storage.PageSize,
                    TransactionId = (uint)transaction.TransactionId
                };
                header.WriteTo(buffer);
            }

            var requiredSpace = data.Length + SlotEntry.Size;
            if (header.AvailableFreeSpace < requiredSpace)
            {
                // Correct the FSI to match the physical page state so that the next call to
                // FindPageWithSpace does not route back to this page (breaks the poisoned-cache loop
                // that can arise when a transaction that updated the FSI was later rolled back).
                _fsi.Update(pageId, header.AvailableFreeSpace);
                throw new InvalidOperationException($"Not enough space in page {pageId}: need {requiredSpace}, have {header.AvailableFreeSpace}");
            }

            // Find free slot
            ushort slotIndex = header.SlotCount;
            for (ushort i = 0; i < header.SlotCount; i++)
            {
                var so = SlottedPageHeader.Size + (i * SlotEntry.Size);
                var s = SlotEntry.ReadFrom(buffer.AsSpan(so));
                if (s.Flags.HasFlag(SlotFlags.Deleted))
                {
                    slotIndex = i;
                    break;
                }
            }

            // Write document data
            var docOffset = header.FreeSpaceEnd - data.Length;
            data.Span.CopyTo(buffer.AsSpan(docOffset, data.Length));

            // Write slot entry
            var slotOffset = SlottedPageHeader.Size + (slotIndex * SlotEntry.Size);
            var slot = new SlotEntry
            {
                Offset = (ushort)docOffset,
                Length = (ushort)data.Length,
                Flags = SlotFlags.None
            };
            slot.WriteTo(buffer.AsSpan(slotOffset));

            // UpdateAsync header
            if (slotIndex >= header.SlotCount)
                header.SlotCount = (ushort)(slotIndex + 1);
            header.FreeSpaceStart = (ushort)(SlottedPageHeader.Size + (header.SlotCount * SlotEntry.Size));
            header.FreeSpaceEnd = (ushort)docOffset;
            header.WriteTo(buffer);

            _storage.WritePage(pageId, transaction.TransactionId, buffer.AsSpan(0, _storage.PageSize));
            SnapshotFsiForTransaction(transaction, pageId);
            _fsi.Update(pageId, header.AvailableFreeSpace);

            return slotIndex;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private void DeleteSlot(DocumentLocation location, ITransaction transaction)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
        try
        {
            _storage.ReadPage(location.PageId, transaction.TransactionId, buffer);
            var header = SlottedPageHeader.ReadFrom(buffer);

            if (location.SlotIndex < header.SlotCount)
            {
                var slotOffset = SlottedPageHeader.Size + (location.SlotIndex * SlotEntry.Size);
                var slot = SlotEntry.ReadFrom(buffer.AsSpan(slotOffset));

                // A document a typed collection stored across overflow pages (#301): recycle
                // its chain once the transaction commits, as DocumentCollection.FreeOverflowChain
                // does; until then a rollback returns to the committed document, which uses them.
                if (slot.Flags.HasFlag(SlotFlags.HasOverflow))
                {
                    foreach (var overflowPageId in OverflowChainReader.ChainPages(_storage, buffer, slot, transaction.TransactionId))
                        _storage.FreePageOnCommit(overflowPageId, transaction.TransactionId);
                }

                slot.Flags |= SlotFlags.Deleted;
                slot.WriteTo(buffer.AsSpan(slotOffset));

                // Compact the page and securely erase freed bytes (zero-fill free space).
                SlottedPageUtils.CompactAndErase(buffer.AsSpan(0, _storage.PageSize));

                SnapshotFsiForTransaction(transaction, location.PageId);
                var compactedHdr = SlottedPageHeader.ReadFrom(buffer.AsSpan(0, SlottedPageHeader.Size));
                _fsi.Update(location.PageId, compactedHdr.AvailableFreeSpace);

                _storage.WritePage(location.PageId, transaction.TransactionId, buffer.AsSpan(0, _storage.PageSize));
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private void SnapshotFsiForTransaction(ITransaction transaction, uint pageId)
    {
        if (_fsi.SnapshotForTransaction(transaction.TransactionId, pageId))
        {
            var txnId = transaction.TransactionId;
            transaction.OnRollback += () => _fsi.RollbackTransaction(txnId);

            if (transaction is Transaction concreteTxn)
                concreteTxn.OnCommit += () => _fsi.CommitTransaction(txnId);
        }
    }

    private static IndexKey? BsonValueToIndexKey(BsonValue value) => DynamicIndexKey.FromBsonValue(value);

    /// <summary>Extracts a float[] from a BsonValue stored as a numeric BSON Array.</summary>
    private static float[]? ExtractFloatVector(BsonValue value)
    {
        if (value.Type != BsonType.Array) return null;
        var list = value.AsArray;
        if (list == null || list.Count == 0) return null;
        var result = new float[list.Count];
        for (int i = 0; i < list.Count; i++)
            result[i] = (float)list[i].AsDouble;
        return result;
    }

    /// <summary>Extracts (Lat, Lon) from a BsonValue stored as a BSON coordinates array.</summary>
    private static (double Lat, double Lon)? ExtractCoordinates(BsonValue value)
    {
        if (value.Type != BsonType.Array) return null;
        try { return value.AsCoordinates; }
        catch { return null; }
    }

    /// <summary>
    /// Registers all key components of a nested path for BSON dictionary caching.
    /// Example: "address.city.name" → ["address", "city", "name"]
    /// </summary>
    private void RegisterNestedPathKeys(string path)
    {
        if (!path.Contains('.'))
        {
            _storage.RegisterKeys(new[] { path });
            return;
        }

        var parts = path.Split('.');
        _storage.RegisterKeys(parts);
    }

    #endregion

    // ── Change Data Capture ───────────────────────────────────────────────────

    /// <summary>
    /// Subscribes to a live stream of changes on this collection.
    /// Calling this method initializes CDC for the underlying storage engine.
    /// </summary>
    /// <param name="options">
    /// Controls payload capture and GDPR masking behaviour. Pass <see langword="null"/> (or
    /// omit the argument) to use the default — no payload.
    /// Personal-data masking (rule 2) is always a no-op for dynamic collections because
    /// no type metadata is available; use <see cref="WatchOptions.ExcludeFields"/> or
    /// <see cref="WatchOptions.IncludeOnlyFields"/> to restrict the payload explicitly.
    /// </param>
    public IObservable<BsonChangeEvent> Watch(WatchOptions? options = null) =>
        new DynamicChangeStreamObservable(
            _storage.EnsureCdc(), _collectionName, options ?? new WatchOptions(), _storage.GetKeyReverseMap(), _storage.GetKeyMap());

    /// <summary>
    /// Subscribes to a live stream of changes on this collection.
    /// Equivalent to <c>Watch(new WatchOptions { CapturePayload = capturePayload })</c>.
    /// </summary>
    public IObservable<BsonChangeEvent> Watch(bool capturePayload)
        => Watch(new WatchOptions { CapturePayload = capturePayload });

    private Task NotifyCdcAsync(OperationType type, BsonId id, ITransaction transaction, ReadOnlyMemory<byte> docData = default)
    {
        if (_storage.Cdc == null) return Task.CompletedTask;
        if (!_storage.Cdc.HasAnyWatchers(_collectionName)) return Task.CompletedTask;

        ReadOnlyMemory<byte>? payload = null;
        if (!docData.IsEmpty && _storage.Cdc.HasPayloadWatchers(_collectionName))
            payload = docData.ToArray();

        if (transaction is Transaction t)
        {
            t.AddChange(new InternalChangeEvent
            {
                Timestamp = DateTime.UtcNow.Ticks,
                TransactionId = transaction.TransactionId,
                CollectionName = _collectionName,
                Type = type,
                IdType = _idType,
                IdBytes = id.ToBytes(),
                PayloadBytes = payload
            });
        }

        return Task.CompletedTask;
    }

    public void Dispose()
    {
        _retentionTimer?.Dispose();
        _retentionTimer = null;
        // The write lock belongs to the engine and is shared with other instances: not disposed here.
    }
}
