using BLite.Core.CDC;
using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using BLite.Bson;
using BLite.Core.Indexing;
using BLite.Core.Metadata;
using BLite.Core.Metrics;
using BLite.Core.Retention;
using BLite.Core.Storage;
using BLite.Core.Transactions;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Linq.Expressions;
using BLite.Core.Query;

[assembly: InternalsVisibleTo("BLite.Tests")]

namespace BLite.Core.Collections;

public class DocumentCollection<T> : DocumentCollection<ObjectId, T>, IDocumentCollection<T> where T : class
{
    [RequiresDynamicCode("DocumentCollection uses CollectionIndexManager which compiles index key selectors via Expression.Compile().")]
    [RequiresUnreferencedCode("Index creation uses reflection (Expression.PropertyOrField) to access type members. Ensure all entity types and their members are preserved.")]
    public DocumentCollection(StorageEngine storage, ITransactionHolder transactionHolder, IDocumentMapper<T> mapper, string? collectionName = null)
        : base(storage, transactionHolder, mapper, collectionName)
    {
    }
}

/// <summary>
/// Production-ready document collection with slotted page architecture.
/// Supports multiple documents per page, overflow chains, and efficient space utilization.
/// <summary>
/// Represents a collection of documents of type T with an ID of type TId.
/// </summary>
/// <typeparam name="TId">Type of the primary key</typeparam>
/// <typeparam name="T">Type of the entity</typeparam>
public class DocumentCollection<TId, T> : IDocumentCollection<TId, T>, IDisposable where T : class
{
    private readonly ITransactionHolder _transactionHolder;
    private readonly StorageEngine _storage;
    private readonly IDocumentMapper<TId, T> _mapper;
    internal readonly BTreeIndex _primaryIndex;
    private readonly CollectionIndexManager<TId, T> _indexManager;
    private readonly string _collectionName;

    // Free space tracking: 16-bucket index for O(1) FindPage
    private readonly FreeSpaceIndex _fsi;
    // Cached delegate — avoids per-call closure allocation when passed to _fsi.FindPage.
    private readonly Func<uint, ulong, bool> _isPageLocked;
    private bool _isTimeSeries;
    private string? _ttlFieldName;

    // ── Generalized Retention Policy ─────────────────────────────────────────
    private RetentionPolicy? _retentionPolicy;
    private Timer? _retentionTimer;
    private int _retentionRunning; // 0=idle, 1=running (Interlocked flag)

    // Current page for inserts (optimization)
    private uint _currentDataPage;

    public SchemaVersion? CurrentSchemaVersion { get; private set; }

    // Concurrency control for write operations (B-Tree and Page modifications).
    // Obtained from the storage engine: single-file databases share one instance across all
    // collections, because page placement depends on file-wide state. Never disposed here — the
    // instance may be shared with other collections.
    private readonly SemaphoreSlim _collectionLock;
    private int WriteLockTimeoutMs => _storage.LockTimeout.WriteTimeoutMs;

    private readonly int _maxDocumentSizeForSinglePage;

    // Tracks the last successful serialized size (+25% margin) to skip retry steps that are
    // known to be too small. Volatile: benign race in Parallel.For — worst case a step is
    // not skipped once, never a correctness issue.
    private volatile int _lastSerializedSize = 65536;

    // Value converters registered via OnModelCreating (e.g. ValueObject Id converters).
    // Exposed to BTreeQueryProvider so the query engine can convert ValueObjects to BSON
    // primitives at query-plan time, enabling index lookups on ValueObject-keyed collections.
    internal ValueConverterRegistry ConverterRegistry { get; private set; } = ValueConverterRegistry.Empty;

    internal void SetConverterRegistry(ValueConverterRegistry registry) =>
        ConverterRegistry = registry ?? ValueConverterRegistry.Empty;

    /// <summary>The name of this collection (lowercase). Exposed for audit and query components.</summary>
    internal string CollectionName => _collectionName;

    /// <summary>The storage engine backing this collection. Exposed for audit hooks.</summary>
    internal StorageEngine Storage => _storage;

    /// <summary>
    /// Exposes the storage key map (field name → field ID) so that query components
    /// in the same assembly (e.g. <see cref="BTreeQueryProvider{TId,T}"/>) can pass
    /// it to projection/predicate compilers for offset-table fast paths.
    /// </summary>
    internal IReadOnlyDictionary<string, ushort> GetKeyMap() => _storage.GetKeyMap();

    /// <summary>
    /// Configures this collection as a TimeSeries with automatic TTL-based pruning.
    /// Must be called before the first insert. Persists configuration to storage metadata; a
    /// read-only database keeps the one it was written with.
    /// </summary>
    internal void SetTimeSeries(string ttlFieldName, TimeSpan retention)
    {
        if (_storage.IsReadOnly) return;
        var meta = _indexManager.GetMetadata();
        meta.IsTimeSeries = true;
        meta.TtlFieldName = ttlFieldName;
        meta.RetentionPolicyMs = (long)retention.TotalMilliseconds;
        meta.LastPruningTimestamp = DateTime.UtcNow.Ticks;
        _storage.SaveCollectionMetadata(meta);
        _isTimeSeries = true;
        _ttlFieldName = ttlFieldName;
    }

    /// <summary>
    /// Forces immediate pruning of expired TimeSeries documents, regardless of automatic thresholds.
    /// Primarily intended for testing; in production, pruning is triggered automatically on insert.
    /// </summary>
    public async Task ForcePruneAsync()
    {
        if (!_isTimeSeries)
            throw new InvalidOperationException("ForcePrune is only valid on TimeSeries collections.");

        // Read fresh metadata from storage: InsertTimeSeries updates TimeSeriesHeadPageId
        // in StorageEngine's own metadata store, which is separate from _indexManager._metadata.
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
    /// Can be called directly on the collection or via the model builder in
    /// <see cref="DocumentDbContext"/> configuration.
    /// </summary>
    /// <param name="policy">The retention policy to apply. Must not be null.</param>
    public void SetRetentionPolicy(RetentionPolicy policy)
    {
        if (policy == null) throw new ArgumentNullException(nameof(policy));
        var meta = _indexManager.GetMetadata();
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
    /// </summary>
    private void ApplyRetentionPolicyConfig(RetentionPolicy policy)
    {
        _retentionPolicy = policy;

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
        if (Interlocked.CompareExchange(ref _retentionRunning, 1, 0) != 0)
            return;
        try
        {
            if (_retentionPolicy == null) return;

            if (!await _collectionLock.WaitAsync(WriteLockTimeoutMs))
                return;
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
            // Ignore cancellation from background retention execution.
        }
        catch (Exception ex) when (!IsFatalException(ex))
        {
            // Swallow non-fatal exceptions from the background timer to avoid crashing the process.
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
    /// Core retention enforcement. Must be called with the collection lock held. A commit rejected
    /// as a conflict (#304) runs again, rescanning the collection, like an auto-commit write.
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

        // Collect all document IDs and (optionally) timestamps using a raw BSON scan.
        var entries = new List<(TId Id, long TimestampTicks)>();
        long nowTicks = DateTime.UtcNow.Ticks;

        foreach (var entry in _primaryIndex.Range(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, 0UL))
        {
            ct.ThrowIfCancellationRequested();
            var id = _mapper.FromIndexKey(entry.Key);
            long ticks = 0;

            if (policy.TimestampField != null)
            {
                var rawBytes = ReadRawBytesAt(entry.Location, 0UL);
                if (rawBytes != null)
                    ticks = ExtractTimestampTicks(rawBytes, policy.TimestampField);
            }

            entries.Add((id, ticks));
        }

        var toDelete = new HashSet<TId>();

        // MaxAge — delete documents older than the cutoff
        if (policy.MaxAgeMs > 0 && policy.TimestampField != null)
        {
            long cutoff = nowTicks - (policy.MaxAgeMs * TimeSpan.TicksPerMillisecond);
            foreach (var (id, ticks) in entries)
            {
                ct.ThrowIfCancellationRequested();
                if (ticks > 0 && ticks < cutoff)
                    toDelete.Add(id);
            }
        }

        // MaxDocumentCount — delete oldest documents over the limit
        if (policy.MaxDocumentCount > 0 && entries.Count > policy.MaxDocumentCount)
        {
            int excess = (int)(entries.Count - policy.MaxDocumentCount);
            var ordered = policy.TimestampField != null
                ? entries.OrderBy(e => e.TimestampTicks == 0 ? long.MaxValue : e.TimestampTicks)
                : entries.AsEnumerable();

            foreach (var (id, _) in ordered.Take(excess))
            {
                ct.ThrowIfCancellationRequested();
                toDelete.Add(id);
            }
        }

        // MaxSizeBytes — delete oldest documents until size is within limit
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
                    estimatedBytes -= _storage.PageSize / Math.Max(entries.Count, 1);
                }
            }
        }

        if (toDelete.Count == 0) return;

        // Delete the collected IDs in a single transaction via the existing DeleteCore path.
        var transaction = _storage.BeginTransaction(IsolationLevel.ReadCommitted);
        try
        {
            foreach (var id in toDelete)
            {
                ct.ThrowIfCancellationRequested();
                await DeleteCore(id, transaction);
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
    /// Reads the raw BSON bytes for a document at the given location without deserializing.
    /// Returns null if the slot is deleted or the page/location is invalid.
    /// Overflow documents are reassembled only when <paramref name="includeOverflow"/> is true.
    /// </summary>
    private static bool TryReadInlineRawBytes(byte[] pageBuffer, ushort slotIndex, out ReadOnlySpan<byte> rawBytes)
    {
        rawBytes = default;

        if ((PageType)pageBuffer[4] != PageType.Data)
            return false;

        var header = SlottedPageHeader.ReadFrom(pageBuffer);
        if (slotIndex >= header.SlotCount) return false;

        var slotOffset = SlottedPageHeader.Size + (slotIndex * SlotEntry.Size);
        var slot = SlotEntry.ReadFrom(pageBuffer.AsSpan(slotOffset));
        if ((slot.Flags & (SlotFlags.Deleted | SlotFlags.HasOverflow)) != 0) return false;
        if (slot.Offset + slot.Length > pageBuffer.Length) return false;

        rawBytes = pageBuffer.AsSpan(slot.Offset, slot.Length);
        return true;
    }

    private byte[]? ReadRawBytesAt(DocumentLocation location, ulong txnId, bool includeOverflow = false, byte[]? preloadedPage = null)
    {
        byte[]? ownedBuffer = null;
        var buffer = preloadedPage ?? (ownedBuffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize));
        try
        {
            if (ownedBuffer != null)
                _storage.ReadPage(location.PageId, txnId, buffer);

            var pageType = (PageType)buffer[4];
            if (pageType == PageType.Free || pageType == PageType.Empty || pageType == PageType.TimeSeries)
                return null;

            if (TryReadInlineRawBytes(buffer, location.SlotIndex, out var rawBytes))
                return rawBytes.ToArray();

            var header = SlottedPageHeader.ReadFrom(buffer);
            if (location.SlotIndex >= header.SlotCount) return null;

            var slotOffset = SlottedPageHeader.Size + (location.SlotIndex * SlotEntry.Size);
            var slot = SlotEntry.ReadFrom(buffer.AsSpan(slotOffset));
            if ((slot.Flags & SlotFlags.Deleted) != 0) return null;
            if ((slot.Flags & SlotFlags.HasOverflow) == 0) return null;
            if (!includeOverflow) return null;

            if (slot.Offset + slot.Length > buffer.Length || slot.Length < 8) return null;

            var payload = buffer.AsSpan(slot.Offset, slot.Length);
            int totalLength = System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(0, 4));
            uint nextOverflowPageId = System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(payload.Slice(4, 4));
            if (totalLength <= 0) return null;

            int primaryChunkSize = slot.Length - 8;
            if (primaryChunkSize < 0 || primaryChunkSize > totalLength) return null;

            var fullBuffer = new byte[totalLength];
            payload.Slice(8, primaryChunkSize).CopyTo(fullBuffer);

            int offset = primaryChunkSize;
            var overflowBuffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
            try
            {
                var currentOverflowPageId = nextOverflowPageId;
                while (currentOverflowPageId != 0 && offset < totalLength)
                {
                    _storage.ReadPage(currentOverflowPageId, txnId, overflowBuffer);
                    var overflowHeader = SlottedPageHeader.ReadFrom(overflowBuffer);

                    int chunkSize = Math.Min(_storage.PageSize - SlottedPageHeader.Size, totalLength - offset);
                    overflowBuffer.AsSpan(SlottedPageHeader.Size, chunkSize)
                        .CopyTo(fullBuffer.AsSpan(offset));

                    offset += chunkSize;
                    currentOverflowPageId = overflowHeader.NextOverflowPage;
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(overflowBuffer);
            }

            return offset == totalLength ? fullBuffer : null;
        }
        finally
        {
            if (ownedBuffer != null)
                ArrayPool<byte>.Shared.Return(ownedBuffer);
        }
    }

    private bool MatchesIndexEntryKey(ReadOnlySpan<byte> bsonBytes, IndexKey expectedKey)
    {
        if (TryReadIndexKeyFromBson(bsonBytes, out var actualKey))
            return actualKey.Equals(expectedKey);

        try
        {
            var entity = _mapper.Deserialize(new BsonSpanReader(bsonBytes, _storage.GetKeyReverseMap()));
            return _mapper.ToIndexKey(_mapper.GetId(entity)).Equals(expectedKey);
        }
        catch
        {
            return false;
        }
    }

    private bool TryReadIndexKeyFromBson(ReadOnlySpan<byte> bsonBytes, out IndexKey key)
    {
        key = default;
        try
        {
            var reader = new BsonSpanReader(bsonBytes, _storage.GetKeyReverseMap());
            reader.ReadDocumentSize();

            if (_storage.GetKeyMap().TryGetValue("_id", out var idFieldId) &&
                reader.TrySeekToField(idFieldId, out var seekType))
            {
                return TryReadIndexKeyFromReader(ref reader, seekType, out key);
            }

            while (reader.Remaining > 1)
            {
                var type = reader.ReadBsonType();
                if (type == BsonType.EndOfDocument) break;

                var name = reader.ReadElementHeader();
                if (name == "_id")
                    return TryReadIndexKeyFromReader(ref reader, type, out key);

                reader.SkipValue(type);
            }
        }
        catch
        {
            return false;
        }

        return false;
    }

    private static bool TryReadIndexKeyFromReader(ref BsonSpanReader reader, BsonType type, out IndexKey key)
    {
        key = default;

        if (typeof(TId) == typeof(ObjectId) && type == BsonType.ObjectId)
        {
            key = IndexKey.Create(reader.ReadObjectId());
            return true;
        }

        if (typeof(TId) == typeof(int) && type == BsonType.Int32)
        {
            key = IndexKey.Create(reader.ReadInt32());
            return true;
        }

        if (typeof(TId) == typeof(long) && type == BsonType.Int64)
        {
            key = IndexKey.Create(reader.ReadInt64());
            return true;
        }

        if (type == BsonType.String)
        {
            var value = reader.ReadString();

            if (typeof(TId) == typeof(string))
            {
                key = IndexKey.Create(value);
                return true;
            }

            if (typeof(TId) == typeof(Guid) && Guid.TryParse(value, out var guid))
            {
                key = IndexKey.Create(guid);
                return true;
            }
        }

        return false;
    }

    /// <summary>Processes the raw BSON of one document in place; returns whether to yield <paramref name="result"/>.</summary>
    private delegate bool RawDocumentVisitor<TResult>(ReadOnlySpan<byte> bson, out TResult result);

    /// <summary>
    /// Visits the raw BSON of every document in primary-key order. Single-page documents are
    /// handed to <paramref name="visit"/> straight from the page buffer, without a copy; only
    /// overflow documents are reassembled. Each page is read once and kept until the scan ends:
    /// primary-key order is not page order (ObjectIds created in the same second are not
    /// monotonic), so a bounded window of pages would read the same pages over and over.
    /// </summary>
    private async IAsyncEnumerable<TResult> VisitRawDocumentsAsync<TResult>(
        ulong txnId,
        RawDocumentVisitor<TResult> visit,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        var pageCache = new Dictionary<uint, byte[]>();

        try
        {
            await foreach (var entry in _primaryIndex
                .RangeAsync(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, txnId, ct)
                .ConfigureAwait(false))
            {
                ct.ThrowIfCancellationRequested();

                if (!pageCache.TryGetValue(entry.Location.PageId, out var pageBuffer))
                {
                    pageBuffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
                    _storage.ReadPage(entry.Location.PageId, txnId, pageBuffer);
                    pageCache[entry.Location.PageId] = pageBuffer;
                }

                if (TryVisitRawDocument(entry, txnId, pageBuffer, visit, out var result))
                    yield return result;
            }
        }
        finally
        {
            foreach (var buf in pageCache.Values) ArrayPool<byte>.Shared.Return(buf);
        }
    }

    /// <summary>
    /// Applies <paramref name="visit"/> to the document <paramref name="entry"/> points at, if that
    /// slot still holds the document with this primary key.
    /// </summary>
    private bool TryVisitRawDocument<TResult>(IndexEntry entry, ulong txnId, byte[] pageBuffer, RawDocumentVisitor<TResult> visit, out TResult result)
    {
        result = default!;

        var pageType = (PageType)pageBuffer[4];
        if (pageType == PageType.Free || pageType == PageType.Empty || pageType == PageType.TimeSeries)
            return false;

        if (TryReadInlineRawBytes(pageBuffer, entry.Location.SlotIndex, out var inline))
            return MatchesIndexEntryKey(inline, entry.Key) && visit(inline, out result);

        var reassembled = ReadRawBytesAt(entry.Location, txnId, includeOverflow: true, pageBuffer);
        return reassembled is not null && MatchesIndexEntryKey(reassembled, entry.Key) && visit(reassembled, out result);
    }

    /// <summary>
    /// Extracts a UTC-ticks timestamp from raw BSON bytes using the given field name.
    /// Resolves the field name against the Key Dictionary for correct C-BSON lookup,
    /// then uses the O(1) offset-table fast path when available.
    /// Returns 0 if the field is absent or is not a DateTime/Int64.
    /// </summary>
    private long ExtractTimestampTicks(byte[] bsonBytes, string fieldName)
    {
        // fieldName is already lower-cased by RetentionPolicyBuilder.OnField().
        // Resolve to key ID via the forward dictionary for fast C-BSON seek.
        var keyMap = _storage.GetKeyMap();
        bool hasKeyId = keyMap.TryGetValue(fieldName, out var keyId);

        try
        {
            var reader = new BsonSpanReader(bsonBytes, _storage.GetKeyReverseMap());
            reader.ReadDocumentSize();

            // Fast path: use offset table via key ID.
            if (hasKeyId && reader.TrySeekToField(keyId, out var seekType))
            {
                var value = BsonValue.ReadFrom(ref reader, seekType);
                return value.Type switch
                {
                    BsonType.DateTime or BsonType.DateTimeOffset => value.AsDateTime.Ticks,
                    BsonType.Int64    => value.AsInt64,
                    _                 => 0
                };
            }

            // Slow path: sequential scan (offset table absent or field ID out of range).
            while (reader.Remaining > 1)
            {
                var type = reader.ReadBsonType();
                if (type == BsonType.EndOfDocument) break;
                var name = reader.ReadElementHeader();
                // Both sides are lowercase: fieldName normalised by builder, name from key reverse map.
                if (name != fieldName)
                {
                    reader.SkipValue(type);
                    continue;
                }
                var val = BsonValue.ReadFrom(ref reader, type);
                return val.Type switch
                {
                    BsonType.DateTime or BsonType.DateTimeOffset => val.AsDateTime.Ticks,
                    BsonType.Int64    => val.AsInt64,
                    _                 => 0
                };
            }
        }
        catch (InvalidOperationException) { return 0; }
        catch (ArgumentOutOfRangeException) { return 0; }
        catch (IndexOutOfRangeException) { return 0; }
        return 0;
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

        var sw = _storage.MetricsDispatcher != null ? ValueStopwatch.StartNew() : default;
        long bytesFreed = 0;
        bool success = false;
        try
        {
            var buffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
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

                        // Compact the page, packing live documents to the top.
                        CompactPage(buffer.AsSpan(0, _storage.PageSize));

                        // Optionally zero-fill the free space area to erase residual deleted bytes.
                        var compactedHdr = SlottedPageHeader.ReadFrom(buffer.AsSpan(0, SlottedPageHeader.Size));
                        int freeBytes = compactedHdr.FreeSpaceEnd - compactedHdr.FreeSpaceStart;
                        if (freeBytes > 0)
                        {
                            bytesFreed += freeBytes;
                            if (secureErase)
                                buffer.AsSpan(compactedHdr.FreeSpaceStart, freeBytes).Clear();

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
                    await _storage.RollbackTransactionAsync(transaction).ConfigureAwait(false);
                    throw;
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(buffer);
            }

            // Optionally rebuild all secondary indexes from scratch.
            if (options?.RebuildIndexes == true)
            {
                foreach (var index in _indexManager.GetAllIndexes())
                {
                    await RebuildIndexFromScratchAsync(index, ct).ConfigureAwait(false);
                }
            }

            success = true;
        }
        finally
        {
            _collectionLock.Release();
            if (sw.IsActive)
            {
                _storage.MetricsDispatcher?.Publish(new MetricEvent
                {
                    Timestamp     = sw.StartTimestamp,
                    Type          = MetricEventType.Vacuum,
                    ElapsedMicros = sw.GetElapsedMicros(),
                    BytesFreed    = bytesFreed,
                    Success       = success,
                });
            }
        }
    }

    /// <summary>
    /// Deletes all documents and clears all secondary indexes.
    /// The collection structure (schema, indexes, metadata) is preserved.
    /// </summary>
    public Task<int> TruncateAsync(CancellationToken ct = default)
        => TruncateAsync(null, ct);

    /// <inheritdoc cref="TruncateAsync(CancellationToken)"/>
    /// <remarks>
    /// With a caller-owned <paramref name="transaction"/>, a failure while writing rolls the
    /// transaction back (<see cref="ITransaction.State"/> becomes <see cref="TransactionState.Aborted"/>),
    /// so that a half-applied delete can never be committed.
    /// </remarks>
    public async Task<int> TruncateAsync(ITransaction? transaction, CancellationToken ct = default)
    {
        int deleted = 0;
        bool autoCommit = transaction == null;

        WriteFailure.EnsureWritable(transaction);

        if (!await _collectionLock.WaitAsync(WriteLockTimeoutMs, ct).ConfigureAwait(false))
            throw new TimeoutException("Timed out acquiring collection lock (TruncateAsync).");

        try
        {
            for (int attempt = 1; ; attempt++)
            {
                transaction ??= _storage.BeginTransaction(IsolationLevel.ReadCommitted);
                try
                {
                    // Collect all keys first to avoid modifying the index while iterating.
                    // Use the caller's transaction ID so that uncommitted inserts/updates
                    // visible to this transaction are included in the truncation.
                    var txnId = transaction.TransactionId;
                    var keys = new List<IndexKey>();
                    foreach (var entry in _primaryIndex.Range(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, txnId))
                    {
                        ct.ThrowIfCancellationRequested();
                        keys.Add(entry.Key);
                    }

                    foreach (var key in keys)
                    {
                        ct.ThrowIfCancellationRequested();
                        var id = _mapper.FromIndexKey(key);
                        if (await DeleteCore(id, transaction, notifyCdc: false).ConfigureAwait(false))
                            deleted++;
                    }

                    if (autoCommit)
                        await transaction.CommitAsync(ct).ConfigureAwait(false);
                    break;
                }
                catch (Exception ex) when (WriteFailure.ShouldRetry(transaction, autoCommit, ex, attempt))
                {
                    // Rolled back and nothing written: run again in a new transaction (#304).
                    transaction = null;
                    deleted = 0;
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

        return deleted;
    }

    [RequiresDynamicCode("DocumentCollection uses CollectionIndexManager which compiles index key selectors via Expression.Compile().")]
    [RequiresUnreferencedCode("Index creation uses reflection (Expression.PropertyOrField) to access type members. Ensure all entity types and their members are preserved.")]
    public DocumentCollection(StorageEngine storage, ITransactionHolder transactionHolder, IDocumentMapper<TId, T> mapper, string? collectionName = null)
        : this(storage, transactionHolder, mapper, collectionName, null)
    {
    }

    [RequiresDynamicCode("DocumentCollection uses CollectionIndexManager which compiles index key selectors via Expression.Compile().")]
    [RequiresUnreferencedCode("Index creation uses reflection (Expression.PropertyOrField) to access type members. Ensure all entity types and their members are preserved.")]
    internal DocumentCollection(StorageEngine storage, ITransactionHolder transactionHolder, IDocumentMapper<TId, T> mapper, string? collectionName, FreeSpaceIndex? freeSpaceIndex)
    {
        _storage = storage ?? throw new ArgumentNullException(nameof(storage));
        _transactionHolder = transactionHolder ?? throw new ArgumentNullException(nameof(transactionHolder));
        _mapper = mapper ?? throw new ArgumentNullException(nameof(mapper));
        _collectionName = collectionName ?? _mapper.CollectionName;
        _collectionLock = _storage.GetCollectionWriteLock(_collectionName);

        // Multi-process mode: create or open the catalog entry, schema and index roots of the
        // collection under the cross-process open lock (#216). No-op in single-process mode.
        using var openLock = _storage.EnterOpenLock();

        // Initialize secondary index manager first (loads metadata including Primary Root Page ID)
        _indexManager = new CollectionIndexManager<TId, T>(_storage, _mapper, _collectionName);
        _fsi = freeSpaceIndex ?? new FreeSpaceIndex(_storage.PageSize, serializeAccess: true);
        _isPageLocked = _storage.IsPageLocked;

        // Calculate max document size dynamically based on page size
        // Reserve space for PageHeader (24) and some safety margin
        _maxDocumentSizeForSinglePage = _storage.PageSize - 128;

        // Ensure schema is persisted and versioned
        EnsureSchema();

        // Restore TimeSeries flag from persisted metadata
        var tsMeta = _indexManager.GetMetadata();
        if (tsMeta.IsTimeSeries)
        {
            _isTimeSeries = true;
            _ttlFieldName = tsMeta.TtlFieldName;
        }

        // Create primary index on _id (stores ObjectId → DocumentLocation mapping)
        // Use persisted root page ID if available
        var indexOptions = IndexOptions.CreateUnique("_id");
        _primaryIndex = new BTreeIndex(_storage, indexOptions, _indexManager.PrimaryRootPageId);

        // If a new root page was allocated, persist it
        if (_indexManager.PrimaryRootPageId != _primaryIndex.RootPageId)
        {
            _indexManager.SetPrimaryRootPageId(_primaryIndex.RootPageId);
        }

        // Register keys used by the mapper to ensure they are available for compression
        _storage.RegisterKeys(_mapper.UsedKeys);

        // Rebuild the free-space index from existing page headers so that a cold-start
        // DocumentCollection can reuse partially-filled pages instead of always allocating new ones.
        RebuildFreeSpaceIndex();

        MigrateLegacyDecimalIndexes();
        CheckIndexEntries();

        // Restore generalized retention policy and set up the scheduled timer if needed. Done last so
        // no scheduled pruning can run while an index is being rebuilt above.
        if (tsMeta.GeneralRetentionPolicy != null)
            ApplyRetentionPolicyConfig(tsMeta.GeneralRetentionPolicy);
    }

    /// <summary>
    /// Decimal properties used to be indexed as <c>(double)value</c>. An index whose persisted
    /// <see cref="IndexMetadata.KeyFormat"/> predates the exact decimal encoding, a double-keyed
    /// index holding a key of -0.0 from before -0.0 and +0.0 shared a key (#249) or of a NaN with the
    /// sign bit clear from before every NaN shared one key (#257), or a full-text
    /// index written in another format or holding keys it did not write, or an index the
    /// schema-less API created or whose property changed type (#362), is rebuilt from the
    /// documents into a copy that queries don't see, the first time the collection is opened. Only
    /// after the copy committed is it swapped in, with its target format, in one metadata save, and
    /// the old tree freed. If the rebuild fails or is interrupted, the copy's pages are freed and the
    /// old index stays registered as it was, so it still needs the migration (whatever triggered it)
    /// and the next open repeats it. No-op for every other index. In a read-only database, which
    /// cannot be migrated, queries scan the documents instead of reading such an index.
    /// </summary>
    private void MigrateLegacyDecimalIndexes()
    {
        foreach (var index in _indexManager.GetAllIndexes())
        {
            if (!index.NeedsKeyFormatMigration) continue;

            if (_storage.IsReadOnly)
            {
                _indexManager.MarkAwaitingMigration(index);
                continue;
            }

            // One the schema-less API may have written documents for can meet some the mapper cannot
            // read. They must not keep the collection from opening: no typed query returns them.
            RebuildInCurrentFormat(index, skipUnreadableDocuments: index.BTreeIndex != null && (index.KeyFormat >= IndexMetadata.DynamicKeyFormat || index.IsCompound));
        }
    }

    private void RebuildInCurrentFormat(CollectionSecondaryIndex<TId, T> index, bool skipUnreadableDocuments)
    {
        var name = index.Name;
        try
        {
            var fresh = _indexManager.CreateUnregistered(index.Definition);
            fresh.KeyFormat = fresh.TargetKeyFormat;
            // Run on the thread pool so a captured SynchronizationContext cannot deadlock the wait.
            // Unless told otherwise, a document that cannot be loaded fails the migration rather than
            // silently leaving the rebuilt index incomplete.
            Task.Run(() => FillUnregisteredIndexAsync(fresh, CancellationToken.None, skipUnreadableDocuments)).GetAwaiter().GetResult();
            PublishFilledIndex(fresh, copy => _indexManager.ReplaceIndex(name, copy));
        }
        catch (Exception ex)
        {
            throw new InvalidOperationException(
                $"Failed to rebuild index '{name}' of collection '{_collectionName}' in its current key format; the migration is retried on the next open.", ex);
        }
    }

    /// <summary>
    /// Up to 5.4 a <see cref="DynamicCollection"/> wrote its own keys into the B-tree indexes of a
    /// typed collection, and left the typed entries of the documents it changed or deleted (#362).
    /// The first time a collection of those releases is opened, the entries of its indexes are
    /// compared with the primary index. One that does not match shows that the schema-less API has
    /// written to the collection, so all of its B-tree indexes are rebuilt. An index that passes
    /// is marked with its key format and not checked again. A read-only database can be neither
    /// repaired nor marked: it is checked on every open, and if an entry does not match, queries
    /// scan the documents instead of reading these indexes.
    /// </summary>
    private void CheckIndexEntries()
    {
        var indexes = _indexManager.GetAllIndexes().Where(index => index.NeedsEntryCheck && !index.AwaitsMigration).ToList();
        if (indexes.Count == 0) return;

        // The primary index of a time series keeps the entries of pruned documents, whose place new
        // ones may have taken: nothing to compare with.
        if (!_isTimeSeries)
        {
            var documents = new Dictionary<ulong, (int Length, ulong Hash)>();
            foreach (var entry in _primaryIndex.Range(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, null))
                documents[CollectionSecondaryIndex<TId, T>.PackLocation(entry.Location)] =
                    CollectionSecondaryIndex<TId, T>.IdFingerprint(entry.Key.Data);

            // Run on the thread pool so a captured SynchronizationContext cannot deadlock the wait.
            var allMatch = Task.Run(() => indexes.All(index => index.EntriesMatch(documents, LoadOrDefault))).GetAwaiter().GetResult();
            if (!allMatch && _storage.IsReadOnly)
            {
                foreach (var index in indexes) _indexManager.MarkAwaitingMigration(index);
                return;
            }
            if (!allMatch)
            {
                System.Diagnostics.Trace.TraceWarning(
                    $"BLite: the indexes of collection '{_collectionName}' are rebuilt because an earlier release wrote to it " +
                    "through the schema-less API and left entries that do not match its documents.");
                foreach (var index in indexes) RebuildInCurrentFormat(index, skipUnreadableDocuments: true);
                return;
            }
        }

        if (_storage.IsReadOnly) return;
        foreach (var index in indexes)
            _indexManager.SetKeyFormat(index.Name, index.TargetKeyFormat);

        T? LoadOrDefault(DocumentLocation location)
        {
            // A document the mapper cannot read says nothing about the index.
            try { return FindByLocationAsync(location, 0UL).AsTask().GetAwaiter().GetResult(); }
            catch { return default; }
        }
    }


    /// <summary>
    /// Scans the header of every data page belonging to this collection and
    /// populates the free-space index.  This eliminates the cold-start allocation
    /// defect where a newly-constructed DocumentCollection always allocated a fresh
    /// page on the first insert even when existing pages had ample free space.
    /// </summary>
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

        // Seed _currentDataPage with the last data page found so that the first
        // FindPageWithSpace fast-path hits an already-known page instead of allocating.
        if (lastDataPage != 0)
            _currentDataPage = lastDataPage;
    }

    [RequiresUnreferencedCode("Schema management uses reflection to discover entity properties. Ensure all entity types and their members are preserved.")]
    private void EnsureSchema()
    {
        var currentSchema = _mapper.GetSchema();
        var metadata = _indexManager.GetMetadata();

        var persistedSchemas = _storage.GetSchemas(metadata.SchemaRootPageId);
        var latestPersisted = persistedSchemas.Count > 0 ? persistedSchemas[persistedSchemas.Count - 1] : null;

        if (latestPersisted == null || !currentSchema.Equals(latestPersisted))
        {
            // Assign next version number
            int nextVersion = persistedSchemas.Count + 1;
            currentSchema.Version = nextVersion;

            if (!_storage.IsReadOnly) // nothing is written with the new version there
            {
                var newRootId = _storage.AppendSchema(metadata.SchemaRootPageId, currentSchema);
                if (newRootId != metadata.SchemaRootPageId)
                {
                    metadata.SchemaRootPageId = newRootId;
                    _storage.SaveCollectionMetadata(metadata);
                }
            }

            CurrentSchemaVersion = new SchemaVersion(nextVersion, currentSchema.GetHash());
        }
        else
        {
            // Latest persisted is same as current structure
            int resolvedVersion = latestPersisted.Version ?? persistedSchemas.Count;
            CurrentSchemaVersion = new SchemaVersion(resolvedVersion, latestPersisted.GetHash());
        }
    }

    #region Index Management API

    /// <summary>
    /// Asynchronously creates a secondary index on the specified property.
    /// </summary>
    [RequiresDynamicCode("Index creation compiles key selector expressions using Expression.Compile() which requires dynamic code generation.")]
    public async Task<ICollectionIndex<TId, T>> CreateIndexAsync<TKey>(
        System.Linq.Expressions.Expression<Func<T, TKey>> keySelector,
        string? name = null,
        bool unique = false,
        CancellationToken ct = default)
    {
        if (keySelector == null)
            throw new ArgumentNullException(nameof(keySelector));

        // Multi-process mode: two processes creating the same index name at once would each
        // persist their own root; the open lock serialises them like the model path (#192).
        using var openLock = _storage.EnterOpenLock();
        using (var txn = _storage.BeginTransaction(IsolationLevel.ReadCommitted))
        {
            var index = _indexManager.CreateIndex(keySelector, name, unique);

            // Rebuild index for existing documents
            await RebuildIndexAsync(index, ct);

            await txn.CommitAsync();

            return await BindReaderAndReturn(index);
        }
    }

    /// <summary>
    /// Creates a full-text index on a string property, filled from the documents already in the
    /// collection, or returns the existing index of that name. Query it with
    /// <see cref="FullTextExtensions.FullTextMatch"/> in LINQ or rank with
    /// <see cref="FullTextSearchAsync"/>. The default name is <c>idx_fts_{property}</c>.
    /// <para>
    /// Each document touches one index page per distinct term, so single-document writes cost
    /// noticeably more than without the index; insert and update in batches
    /// (<c>InsertBulkAsync</c> or one explicit transaction) where possible.
    /// </para>
    /// <para>
    /// Compatibility: the collection records that it requires full-text indexes, so BLite 5.3 and
    /// later versions without them refuse to open it. Older releases cannot refuse: do not open a
    /// database with full-text indexes for writing with BLite &lt; 5.3.
    /// </para>
    /// </summary>
    /// <exception cref="InvalidOperationException">An index of that name exists and is not a full-text index.</exception>
    [RequiresDynamicCode("Index creation compiles key selector expressions using Expression.Compile() which requires dynamic code generation.")]
    public async Task<ICollectionIndex<TId, T>> CreateFullTextIndexAsync(
        System.Linq.Expressions.Expression<Func<T, string?>> keySelector,
        string? name = null,
        CancellationToken ct = default)
    {
        if (keySelector == null) throw new ArgumentNullException(nameof(keySelector));

        // Block writers while the index is filled: a document inserted meanwhile would miss the
        // index, which only starts receiving writes once it is registered.
        if (!await _collectionLock.WaitAsync(WriteLockTimeoutMs, ct).ConfigureAwait(false))
            throw new TimeoutException("Timed out acquiring collection write lock (CreateFullTextIndexAsync).");
        try
        {
            var existing = _indexManager.GetIndex(CollectionIndexManager<TId, T>.ResolveIndexName(keySelector, name, IndexType.FullText));
            if (existing != null && existing.Definition.Type != IndexType.FullText)
                throw new InvalidOperationException($"Index '{existing.Name}' already exists and is not a full-text index.");

            var builder = new Metadata.IndexBuilder<T>(keySelector, name, false, IndexType.FullText);
            await Task.Run(() => ApplyIndexBuilder(builder, ct), ct).ConfigureAwait(false);
        }
        finally
        {
            _collectionLock.Release();
        }

        var indexName = CollectionIndexManager<TId, T>.ResolveIndexName(keySelector, name, IndexType.FullText);
        return await BindReaderAndReturn(_indexManager.GetIndex(indexName)!);
    }

    /// <summary>
    /// Asynchronously creates a vector (HNSW) index for similarity search.
    /// </summary>
    [RequiresDynamicCode("Index creation compiles key selector expressions using Expression.Compile() which requires dynamic code generation.")]
    public async Task<ICollectionIndex<TId, T>> CreateVectorIndexAsync<TKey>(
        System.Linq.Expressions.Expression<Func<T, TKey>> keySelector,
        int dimensions,
        VectorMetric metric = VectorMetric.Cosine,
        string? name = null,
        CancellationToken ct = default)
    {
        if (keySelector == null) throw new ArgumentNullException(nameof(keySelector));

        // Serialised across processes like CreateIndexAsync (#192).
        using var openLock = _storage.EnterOpenLock();
        using (var txn = _storage.BeginTransaction(IsolationLevel.ReadCommitted))
        {
            var index = _indexManager.CreateVectorIndex(keySelector, dimensions, metric, name);
            await RebuildIndexAsync(index, ct);
            await txn.CommitAsync();
            return await BindReaderAndReturn(index);
        }
    }

    /// <summary>
    /// Asynchronously ensures that an index exists on the specified property.
    /// If the index already exists, it is returned without modification (idempotent).
    /// If it doesn't exist, it is created and populated.
    /// </summary>
    [RequiresDynamicCode("Index creation compiles key selector expressions using Expression.Compile() which requires dynamic code generation.")]
    public async Task<ICollectionIndex<TId, T>> EnsureIndexAsync<TKey>(
        System.Linq.Expressions.Expression<Func<T, TKey>> keySelector,
        string? name = null,
        bool unique = false,
        CancellationToken ct = default)
    {
        if (keySelector == null) throw new ArgumentNullException(nameof(keySelector));

        // 1. Check if index already exists (fast path)
        var propertyPaths = ExpressionAnalyzer.ExtractPropertyPaths(keySelector);
        var indexName = name ?? $"idx_{string.Join("_", propertyPaths)}";

        var existingIndex = await GetIndexAsync(indexName);
        if (existingIndex != null)
        {
            return existingIndex;
        }

        // 2. Create if missing (slow path: rebuilds index)
        return await CreateIndexAsync(keySelector, name, unique, ct);
    }

    /// <summary>
    /// Asynchronously drops (removes) an existing secondary index by name.
    /// The primary index (_id) cannot be dropped.
    /// </summary>
    /// <param name="name">Name of the index to drop</param>
    /// <param name="ct">Cancellation token</param>
    /// <returns>True if the index was found and dropped, false otherwise</returns>
    public Task<bool> DropIndexAsync(string name, CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(name))
            throw new ArgumentException("Index name cannot be empty", nameof(name));

        // Prevent dropping primary index
        if (name.Equals("_id", StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException("Cannot drop primary index");

        // DropIndex is synchronous (no heavy I/O), wrap in Task
        return Task.FromResult(_indexManager.DropIndex(name));
    }

    /// <summary>
    /// Gets metadata about all secondary indexes in this collection.
    /// Does not include the primary index (_id), nor, in a database opened read-only, an index that an
    /// earlier release wrote and that must be rebuilt before it can be read.
    /// </summary>
    /// <returns>Collection of index metadata</returns>
    public IEnumerable<CollectionIndexInfo> GetIndexes()
    {
        return _indexManager.GetIndexInfo();
    }

    /// <summary>
    /// Applies the indexes the model declares for this collection when the context opens.
    /// <list type="bullet">
    /// <item>An index that does not exist yet is built from the documents and then persisted
    /// (<see cref="ApplyIndexBuilder"/>, #171).</item>
    /// <item>An index that exists under the declared name with a different definition (property
    /// paths, unique flag, type, vector dimensions or metric) is dropped and rebuilt from the
    /// documents under the new definition, and a warning is traced (#191). If the rebuild fails,
    /// nothing is saved, the old index stays in place and the open throws, as for a new index.</item>
    /// <item>An index of the collection that the model does not declare is never dropped: the
    /// model cannot tell an index removed from the model from one created with
    /// <see cref="CreateIndexAsync{TKey}"/>, and other code may rely on it. It is kept, maintained
    /// on every write and reported with a trace warning on each open; drop it with
    /// <see cref="DropIndexAsync"/> when it is no longer needed. A key selector that changes under a
    /// generated name ends up here: the new index is added and the old one reported.</item>
    /// <item>In a read-only database nothing is built: a missing or changed index is reported with a
    /// trace warning, and queries scan the documents.</item>
    /// </list>
    /// </summary>
    [RequiresDynamicCode("Index creation compiles key selector expressions using Expression.Compile() which requires dynamic code generation.")]
    internal void ApplyModelIndexes(IReadOnlyList<Metadata.IndexBuilder<T>> builders)
    {
        var declared = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var builder in builders)
        {
            declared.Add(CollectionIndexManager<TId, T>.ResolveIndexName(builder.KeySelector, builder.Name, builder.Type));
            ApplyIndexBuilder(builder);
        }

        foreach (var index in _indexManager.GetAllIndexes())
        {
            if (declared.Contains(index.Name)) continue;
            System.Diagnostics.Trace.TraceWarning(
                $"BLite: collection '{_collectionName}' has index '{index.Name}' ({CollectionIndexManager<TId, T>.Describe(index.Definition)}) " +
                $"that the model of {typeof(T).Name} does not declare. It is kept and maintained on every write; " +
                "drop it with DropIndexAsync if it is no longer needed.");
        }
    }

    /// <summary>
    /// Creates the index <paramref name="builder"/> declares, filled from the documents already in
    /// the collection, or rebuilds it the same way when it exists with a different definition
    /// (see <see cref="ApplyModelIndexes"/>). In multi-process mode this runs under the open lock,
    /// so two processes declaring the same new index build it once: the second re-reads the stored
    /// metadata under the lock and adopts the first one's index (#192).
    /// </summary>
    [RequiresDynamicCode("Index creation compiles key selector expressions using Expression.Compile() which requires dynamic code generation.")]
    internal void ApplyIndexBuilder(Metadata.IndexBuilder<T> builder, CancellationToken ct = default)
    {
        // Nested inside the open lock the context holds while it creates the collection; taken
        // here as well for the index-creation APIs that call this at runtime (#192).
        using var openLock = _storage.EnterOpenLock();
        if (_storage.SharedMemory != null)
            _indexManager.AdoptStoredIndexes();

        var name = CollectionIndexManager<TId, T>.ResolveIndexName(builder.KeySelector, builder.Name, builder.Type);
        var propertyPaths = ExpressionAnalyzer.ExtractPropertyPaths(builder.KeySelector);
        var existing = _indexManager.GetIndex(name);
        if (existing != null && CollectionIndexManager<TId, T>.DefinitionMatches(
                existing.Definition, propertyPaths, builder.IsUnique, builder.Type, builder.Dimensions, builder.Metric))
            return;

        // Nothing can be built in a read-only database: queries scan the documents instead.
        if (_storage.IsReadOnly)
        {
            if (existing != null) _indexManager.MarkAwaitingMigration(existing);
            System.Diagnostics.Trace.TraceWarning(
                $"BLite: index '{name}' of collection '{_collectionName}' is not used because the read-only database " +
                (existing == null ? "does not have it." : "has it with another definition.") +
                " Opening the database once with write access builds it.");
            return;
        }

        // The collection may already hold documents, e.g. when a new app version adds the index.
        // Fill the index before registering it, so neither a crash nor a document that cannot be
        // indexed leaves an empty index persisted that later opens would trust. A changed
        // definition (#191) takes the same path and replaces the old index only once filled.
        var definition = CollectionIndexManager<TId, T>.BuildDefinition(
            builder.KeySelector, name, builder.IsUnique, builder.Type, builder.Dimensions, builder.Metric);
        var index = _indexManager.CreateUnregistered(definition);
        try
        {
            // Run on the thread pool so a captured SynchronizationContext cannot deadlock the wait.
            Task.Run(() => FillUnregisteredIndexAsync(index, ct)).GetAwaiter().GetResult();
        }
        catch (Exception ex)
        {
            var what = existing == null
                ? $"Cannot build index '{name}' of collection '{_collectionName}'"
                : $"Cannot rebuild index '{name}' of collection '{_collectionName}' under its changed definition " +
                  $"({CollectionIndexManager<TId, T>.Describe(existing.Definition)} -> {CollectionIndexManager<TId, T>.Describe(definition)})";
            var saved = existing == null ? "Nothing was saved" : "Nothing was saved and the index keeps its previous definition";
            throw new InvalidOperationException(
                $"{what} from the documents already in it: {ex.Message.TrimEnd('.')}. " +
                $"{saved}, but every open fails the same way until those documents can be indexed or the index " +
                "is removed from the model (OnModelCreating).", ex);
        }

        if (existing == null)
        {
            PublishFilledIndex(index, _indexManager.Register);
            return;
        }

        System.Diagnostics.Trace.TraceWarning(
            $"BLite: index '{name}' of collection '{_collectionName}' was rebuilt because the model changed its definition: " +
            $"{CollectionIndexManager<TId, T>.Describe(existing.Definition)} -> {CollectionIndexManager<TId, T>.Describe(definition)}.");
        PublishFilledIndex(index, copy => _indexManager.ReplaceIndex(name, copy));
    }

    /// <summary>
    /// Asynchronously scans the entire collection using a raw BSON predicate.
    /// This avoids deserializing documents that don't match the criteria.
    /// </summary>
    /// <param name="predicate">Function to evaluate raw BSON data</param>
    /// <param name="ct">Cancellation token</param>
    /// <returns>Async enumerable of matching documents</returns>
    public IAsyncEnumerable<T> ScanAsync(
        BsonReaderPredicate predicate,
        CancellationToken ct = default)
        => ScanAsync(predicate, null, ct);

    public async IAsyncEnumerable<T> ScanAsync(
        BsonReaderPredicate predicate,
        ITransaction? transaction,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        if (predicate == null) throw new ArgumentNullException(nameof(predicate));

        var sw = _storage.MetricsDispatcher != null ? ValueStopwatch.StartNew() : default;
        var txnId = transaction?.TransactionId ?? 0UL;
        var keyMap = _storage.GetKeyReverseMap();

        try
        {
            await foreach (var document in VisitRawDocumentsAsync<T>(txnId, (ReadOnlySpan<byte> bson, out T doc) =>
                {
                    doc = default!;
                    if (!predicate(new BsonSpanReader(bson, keyMap))) return false;
                    doc = _mapper.Deserialize(new BsonSpanReader(bson, keyMap));
                    return true;
                }, ct).ConfigureAwait(false))
            {
                yield return document;
            }
        }
        finally
        {
            if (sw.IsActive)
                _storage.MetricsDispatcher?.Publish(new MetricEvent
                {
                    Timestamp      = sw.StartTimestamp,
                    Type           = MetricEventType.CollectionQuery,
                    ElapsedMicros  = sw.GetElapsedMicros(),
                    CollectionName = _collectionName,
                    Success        = true,
                });
        }
    }

    /// <summary>
    /// Executes a query described by an <see cref="IndexQueryPlan"/>.
    /// <list type="bullet">
    ///   <item><description>
    ///     <b>Index range</b> – the collection's B-Tree index named
    ///     <see cref="IndexQueryPlan.IndexName"/> is seeked between
    ///     <see cref="IndexQueryPlan.MinKey"/> and <see cref="IndexQueryPlan.MaxKey"/> (both inclusive).
    ///   </description></item>
    ///   <item><description>
    ///     <b>Index IN</b> – each key in <c>InKeys</c> is looked up as an exact match.
    ///   </description></item>
    ///   <item><description>
    ///     <b>Full scan</b> – every document is evaluated against
    ///     <see cref="IndexQueryPlan.ScanPredicate"/>.
    ///   </description></item>
    /// </list>
    /// An optional <see cref="IndexQueryPlan.ResiduePredicate"/> is applied as a BSON-level
    /// post-filter on every candidate before it is deserialised and yielded.
    /// </summary>
    public async IAsyncEnumerable<T> ScanAsync(
        IndexQueryPlan plan,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        if (plan == null) throw new ArgumentNullException(nameof(plan));

        switch (plan.Kind)
        {
            case IndexQueryPlan.PlanKind.IndexRange:
            {
                await foreach (var doc in QueryIndexAsync(plan.IndexName!, plan.MinKey, plan.MaxKey, ct: ct))
                {
                    ct.ThrowIfCancellationRequested();
                    if (MatchesResidue(doc, plan.ResiduePredicate))
                        yield return doc;
                }
                break;
            }

            case IndexQueryPlan.PlanKind.IndexIn:
            {
                if (plan.InKeys != null)
                {
                    foreach (var key in plan.InKeys)
                    {
                        await foreach (var doc in QueryIndexAsync(plan.IndexName!, (object?)key, (object?)key, ct: ct))
                        {
                            ct.ThrowIfCancellationRequested();
                            if (MatchesResidue(doc, plan.ResiduePredicate))
                                yield return doc;
                        }
                    }
                }
                break;
            }

            case IndexQueryPlan.PlanKind.Scan:
            default:
            {
                var predicate = plan.ScanPredicate ?? (_ => true);
                await foreach (var doc in ScanAsync(predicate, ct))
                {
                    yield return doc;
                }
                break;
            }
        }
    }

    /// <summary>
    /// Evaluates <paramref name="residue"/> against a serialised form of <paramref name="doc"/>.
    /// Returns <c>true</c> when <paramref name="residue"/> is <c>null</c> (no post-filter).
    ///
    /// Serialisation is done into a pooled buffer to avoid heap pressure; the buffer is
    /// returned to the pool in the finally block before the caller receives the result.
    /// </summary>
    private bool MatchesResidue(T doc, BsonReaderPredicate? residue)
    {
        if (residue == null) return true;

        var buf = ArrayPool<byte>.Shared.Rent(_maxDocumentSizeForSinglePage + 128);
        try
        {
            int written = _mapper.Serialize(doc, new BsonSpanWriter(buf, _storage.GetFrozenKeyMap()));
            var reader = new BsonSpanReader(buf.AsSpan(0, written), _storage.GetKeyReverseMap());
            return residue(reader);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buf);
        }
    }


    /// </summary>
    /// <remarks>
    /// When both selectors access a single flat, scalar property
    /// (supported by <see cref="BsonProjectionCompiler"/>) a single-pass BSON
    /// projector is compiled and the two fields are read in one sweep.
    /// Falls back to full deserialization + LINQ projection otherwise.
    /// </remarks>
    public async IAsyncEnumerable<(TKey Key, TValue Value)> ScanPairsAsync<TKey, TValue>(
        Expression<Func<T, TKey>> keySelector,
        Expression<Func<T, TValue>> valueSelector)
    {
        if (keySelector is null) throw new ArgumentNullException(nameof(keySelector));
        if (valueSelector is null) throw new ArgumentNullException(nameof(valueSelector));

        var projector = BsonProjectionCompiler.TryCompilePair<T, TKey, TValue>(
            keySelector, valueSelector, _storage.GetKeyMap());

        if (projector is not null)
        {
            await foreach (var t in ScanAsync(projector)) { yield return t; }
            yield break;
        }

        // Fallback: full deserialization.
        var keyFunc = keySelector.Compile();
        var valFunc = valueSelector.Compile();
        await foreach (var item in FindAllAsync())
        {
            yield return (keyFunc(item), valFunc(item));
        }
    }

    /// <summary>
    /// Asynchronously scans the entire collection applying a <paramref name="projector"/> directly
    /// to raw BSON bytes. Only the fields accessed by the projector are read.
    /// </summary>
    /// <typeparam name="TResult">The projected result type.</typeparam>
    /// <param name="projector">
    ///   A delegate that receives a <see cref="BsonSpanReader"/> positioned at the start of each
    ///   document and returns the projected value, or <c>null</c> to skip the document.
    /// </param>
    /// <param name="ct">Cancellation token</param>
    /// <returns>Async enumerable of projected results</returns>
    public async IAsyncEnumerable<TResult> ScanAsync<TResult>(
        BsonReaderProjector<TResult> projector,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        if (projector == null) throw new ArgumentNullException(nameof(projector));

        var txnId = 0UL;
        var keyMap = _storage.GetKeyReverseMap();

        await foreach (var result in VisitRawDocumentsAsync<TResult>(txnId, (ReadOnlySpan<byte> bson, out TResult projected) =>
            {
                projected = projector(new BsonSpanReader(bson, keyMap))!;
                return projected is not null;
            }, ct).ConfigureAwait(false))
        {
            yield return result;
        }
    }

    /// <summary>
    /// Counts documents matching <paramref name="predicate"/> by evaluating the predicate
    /// directly on raw BSON bytes — no CLR <typeparamref name="T"/> instances are ever created.
    /// </summary>
    /// <remarks>
    /// The predicate is executed once per document referenced by the collection's primary index.
    /// Raw BSON is read directly from the owning slot, reassembling overflow documents when needed,
    /// and no CLR <typeparamref name="T"/> instances are created.
    /// </remarks>
    internal async Task<int> CountScanAsync(
        BsonReaderPredicate predicate,
        CancellationToken ct = default)
    {
        if (predicate == null) throw new ArgumentNullException(nameof(predicate));

        var txnId = 0UL;
        int count = 0;
        var keyMap = _storage.GetKeyReverseMap();

        await foreach (var _ in VisitRawDocumentsAsync<bool>(txnId, (ReadOnlySpan<byte> bson, out bool matched) =>
            {
                try
                {
                    matched = predicate(new BsonSpanReader(bson, keyMap));
                }
                catch
                {
                    matched = false; // Malformed BSON — skip silently.
                }
                return matched;
            }, ct).ConfigureAwait(false))
        {
            count++;
        }

        return count;
    }

    private void ScanPageProjected<TResult>(
        uint pageId,
        ulong txnId,
        byte[] buffer,
        BsonReaderProjector<TResult> projector,
        List<TResult> results)
    {
        _storage.ReadPage(pageId, txnId, buffer);
        var header = SlottedPageHeader.ReadFrom(buffer);

        if (header.PageType != PageType.Data)
            return;

        var slots = MemoryMarshal.Cast<byte, SlotEntry>(
            buffer.AsSpan(SlottedPageHeader.Size, header.SlotCount * SlotEntry.Size));

        var keyMap = _storage.GetKeyReverseMap();

        for (int i = 0; i < header.SlotCount; i++)
        {
            var slot = slots[i];
            if (slot.Flags.HasFlag(SlotFlags.Deleted)) continue;

            var data = buffer.AsSpan(slot.Offset, slot.Length);
            var reader = new BsonSpanReader(data, keyMap);
            var result = projector(reader);
            if (result is not null) results.Add(result);
        }
    }

    /// <summary>
    /// Asynchronously scans the collection in parallel using multiple tasks.
    /// Useful for large collections on multi-core machines.
    /// </summary>
    /// <param name="predicate">Function to evaluate raw BSON data</param>
    /// <param name="degreeOfParallelism">Number of concurrent tasks (default: -1 = ProcessorCount)</param>
    /// <param name="ct">Cancellation token</param>
    /// <returns>Async enumerable of matching documents</returns>
    public async IAsyncEnumerable<T> ParallelScanAsync(
        BsonReaderPredicate predicate,
        int degreeOfParallelism = -1,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        if (predicate == null) throw new ArgumentNullException(nameof(predicate));

        var txnId = 0UL;
        if (degreeOfParallelism <= 0)
            degreeOfParallelism = Environment.ProcessorCount;

        var semaphore = new SemaphoreSlim(degreeOfParallelism);
        var tasks = new List<Task<List<T>>>();
        var keyMap = _storage.GetKeyReverseMap();
        const int batchSize = 128;
        var batch = new List<IndexEntry>(batchSize);

        async Task QueueBatchAsync(List<IndexEntry> entries)
        {
            await semaphore.WaitAsync(ct).ConfigureAwait(false);
            var localBatch = entries.ToArray();

            var task = Task.Run(async () =>
            {
                try
                {
                    var results = new List<T>();
                    var pageCache = new Dictionary<uint, byte[]>();

                    try
                    {
                        foreach (var entry in localBatch)
                        {
                            ct.ThrowIfCancellationRequested();
                            var location = entry.Location;

                            if (!pageCache.TryGetValue(location.PageId, out var buffer))
                            {
                                buffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
                                await _storage.ReadPageAsync(location.PageId, txnId, buffer.AsMemory(0, _storage.PageSize), ct).ConfigureAwait(false);
                                pageCache[location.PageId] = buffer;
                            }

                            var rawBytes = ReadRawBytesAt(location, txnId, includeOverflow: true, buffer);
                            if (rawBytes is null) continue;
                            if (!MatchesIndexEntryKey(rawBytes, entry.Key)) continue;
                            if (!predicate(new BsonSpanReader(rawBytes, keyMap)))
                                continue;

                            results.Add(_mapper.Deserialize(new BsonSpanReader(rawBytes, keyMap)));
                        }
                    }
                    finally
                    {
                        foreach (var buffer in pageCache.Values)
                            ArrayPool<byte>.Shared.Return(buffer);
                    }

                    return results;
                }
                finally
                {
                    semaphore.Release();
                }
            }, ct);

            tasks.Add(task);
        }

        await foreach (var entry in _primaryIndex
            .RangeAsync(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, txnId, ct)
            .ConfigureAwait(false))
        {
            ct.ThrowIfCancellationRequested();
            batch.Add(entry);
            if (batch.Count < batchSize) continue;

            await QueueBatchAsync(batch).ConfigureAwait(false);
            if (tasks.Count >= degreeOfParallelism)
            {
                var completedTask = await Task.WhenAny(tasks).ConfigureAwait(false);
                tasks.Remove(completedTask);

                var results = await completedTask.ConfigureAwait(false);
                foreach (var doc in results)
                {
                    yield return doc;
                }
            }

            batch = new List<IndexEntry>(batchSize);
        }

        if (batch.Count > 0)
            await QueueBatchAsync(batch).ConfigureAwait(false);

        // Yield results as tasks complete
        while (tasks.Count > 0)
        {
            var completedTask = await Task.WhenAny(tasks).ConfigureAwait(false);
            tasks.Remove(completedTask);

            var results = await completedTask.ConfigureAwait(false);
            foreach (var doc in results)
            {
                yield return doc;
            }
        }
    }

    /// <summary>
    /// Gets a queryable interface for this collection.
    /// Supports LINQ queries that are translated to optimized BTree scans or index lookups.
    /// </summary>
    [RequiresDynamicCode("LINQ queries over BLite collections use Expression.Compile() and MakeGenericMethod which require dynamic code generation.")]
    [RequiresUnreferencedCode("LINQ queries over BLite collections use reflection to resolve methods at runtime. Ensure all entity types and their members are preserved.")]
    public IBLiteQueryable<T> AsQueryable()
    {
        return new BTreeQueryable<T>(new BTreeQueryProvider<TId, T>(this, ConverterRegistry));
    }

    /// <summary>Secondary index manager of this collection (test and migration hooks).</summary>
    internal CollectionIndexManager<TId, T> IndexManager => _indexManager;

    /// <summary>
    /// Gets a specific secondary index by name for advanced querying.
    /// Returns null if the index doesn't exist.
    /// </summary>
    public async Task<ICollectionIndex<TId, T>?> GetIndexAsync(string name)
    {
        var idx = _indexManager.GetReadableIndex(name);
        return idx is null ? null : await BindReaderAndReturn(idx);
    }

    private async Task<ICollectionIndex<TId, T>> BindReaderAndReturn(CollectionSecondaryIndex<TId, T> index)
    {
        index.SetDocumentReader(
            async: (loc, ct) => new ValueTask<T?>(FindByLocation(loc)));
        return index;
    }

    /// <summary>
    /// Asynchronously queries a specific index for a range of values.
    /// Returns matching documents using the index for efficient retrieval.
    /// </summary>
    /// <param name="indexName">Name of the index to query</param>
    /// <param name="minKey">Minimum key value (inclusive)</param>
    /// <param name="maxKey">Maximum key value (inclusive)</param>
    /// <param name="ascending">True for ascending order, false for descending</param>
    /// <param name="skip">Number of index entries to skip before yielding documents.
    /// Skipping is performed at the index-entry level so documents are never read for
    /// skipped positions, enabling efficient pagination without full materialization.</param>
    /// <param name="take">Maximum number of documents to yield. Defaults to all.</param>
    /// <param name="ct">Cancellation token</param>
    /// <returns>Async enumerable of matching documents</returns>
    public IAsyncEnumerable<T> QueryIndexAsync(
        string indexName,
        object? minKey,
        object? maxKey,
        bool ascending = true,
        int skip = 0,
        int take = int.MaxValue,
        CancellationToken ct = default)
        => QueryIndexAsync(indexName, minKey, maxKey, ascending, skip, take, null, ct);

    public async IAsyncEnumerable<T> QueryIndexAsync(
        string indexName,
        object? minKey,
        object? maxKey,
        bool ascending,
        int skip,
        int take,
        ITransaction? transaction,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        var index = _indexManager.GetReadableIndex(indexName);
        if (index == null) throw new ArgumentException($"Index {indexName} not found");

        var sw = _storage.MetricsDispatcher != null ? ValueStopwatch.StartNew() : default;
        var txnId = transaction?.TransactionId ?? 0UL;
        var direction = ascending ? IndexDirection.Forward : IndexDirection.Backward;

        // Per-query page cache: when multiple index entries point to the same data page
        // (common for small documents), each page is loaded only once.
        // For a collection of 200-byte docs on 16 KB pages (~80 docs/page), a query
        // returning 250 docs touches ~3 unique pages — without this cache we'd do 250
        // ReadPage calls instead of 3.
        var pageCache = new Dictionary<uint, byte[]>();
        try
        {
            int skipped = 0;
            int taken = 0;
            foreach (var location in index.Range(minKey, maxKey, direction, transaction))
            {
                // Skip index entries without reading documents — O(skip) index key reads,
                // zero document deserializations for skipped positions.
                if (skip > 0 && skipped < skip) { skipped++; continue; }

                ct.ThrowIfCancellationRequested();

                if (!pageCache.TryGetValue(location.PageId, out var cachedBuffer))
                {
                    cachedBuffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
                    _storage.ReadPage(location.PageId, txnId, cachedBuffer);
                    pageCache[location.PageId] = cachedBuffer;
                }

                var doc = await FindByLocationAsync(location, txnId, cachedBuffer, ct);
                if (doc != null)
                {
                    yield return doc;
                    if (++taken >= take) break;
                }
            }
        }
        finally
        {
            foreach (var buf in pageCache.Values)
                ArrayPool<byte>.Shared.Return(buf);
            if (sw.IsActive)
                _storage.MetricsDispatcher?.Publish(new MetricEvent
                {
                    Timestamp      = sw.StartTimestamp,
                    Type           = MetricEventType.CollectionQuery,
                    ElapsedMicros  = sw.GetElapsedMicros(),
                    CollectionName = _collectionName,
                    Success        = true,
                });
        }
    }

    /// <summary>
    /// Populates an empty copy of <paramref name="current"/> from the documents and swaps it in
    /// only after the rebuild committed; the old tree is then freed. If any document cannot be
    /// loaded or indexed, the rebuild fails and the existing index stays in place untouched,
    /// instead of being replaced by an incomplete one.
    /// </summary>
    private async Task RebuildIndexFromScratchAsync(CollectionSecondaryIndex<TId, T> current, CancellationToken ct)
    {
        var fresh = _indexManager.CreateUnregistered(current.Definition);
        await FillUnregisteredIndexAsync(fresh, ct).ConfigureAwait(false);
        PublishFilledIndex(fresh, copy => _indexManager.ReplaceIndex(current.Name, copy));
    }

    /// <summary>
    /// Fills an index that is not registered yet (see <see cref="CollectionIndexManager{TId,T}.CreateUnregistered"/>)
    /// from every document, in its own transaction, and commits it. If a document cannot be loaded
    /// or indexed, or the commit fails, every page of the index is freed, including the pages its
    /// splits added, the index is disposed and the exception propagates.
    /// </summary>
    private async Task FillUnregisteredIndexAsync(CollectionSecondaryIndex<TId, T> index, CancellationToken ct, bool skipUnreadableDocuments = false)
    {
        var transaction = _storage.BeginTransaction(IsolationLevel.ReadCommitted);
        try
        {
            await FillIndexAsync(index, transaction, skipUnreadableDocuments, ct).ConfigureAwait(false);
            await transaction.CommitAsync(ct);
        }
        catch
        {
            // Collect the index's pages through the transaction before rolling it back: pages added
            // by splits are allocated outside the transaction but linked only from nodes written
            // in it, so after the rollback they could not be found any more.
            IReadOnlyList<uint> pages = Array.Empty<uint>();
            try { pages = index.CollectAllPages(transaction.TransactionId); }
            catch { /* best-effort: never mask the original failure */ }

            try { await transaction.RollbackAsync(); }
            catch { /* best-effort: never mask the original failure */ }

            FreeUnregisteredIndex(index, pages);
            throw;
        }
    }

    /// <summary>
    /// Hands an index filled by <see cref="FillUnregisteredIndexAsync"/> to <paramref name="register"/>
    /// (<see cref="CollectionIndexManager{TId,T}.Register"/> or <see cref="CollectionIndexManager{TId,T}.ReplaceIndex"/>).
    /// If that fails and the index did not get registered, nothing refers to it any more, so its
    /// pages are freed and it is disposed.
    /// </summary>
    private void PublishFilledIndex(CollectionSecondaryIndex<TId, T> index, Action<CollectionSecondaryIndex<TId, T>> register)
    {
        try
        {
            register(index);
        }
        catch
        {
            FreeIndexUnlessRegistered(index);
            throw;
        }
    }

    /// <summary>
    /// The cleanup of <see cref="PublishFilledIndex"/> after a failed registration.
    /// </summary>
    /// <remarks>
    /// Kept out of the catch block it runs in: with the branch and the nested try/catch before the
    /// rethrow, Mono's LLVM backend emits invalid code when an app is trimmed, and the AOT build of
    /// an iOS app fails.
    /// </remarks>
    private void FreeIndexUnlessRegistered(CollectionSecondaryIndex<TId, T> index)
    {
        if (ReferenceEquals(_indexManager.GetIndex(index.Name), index))
            return;

        IReadOnlyList<uint> pages = Array.Empty<uint>();
        try { pages = index.CollectAllPages(0); }
        catch { /* best-effort: never mask the original failure */ }
        FreeUnregisteredIndex(index, pages);
    }

    private void FreeUnregisteredIndex(CollectionSecondaryIndex<TId, T> index, IReadOnlyList<uint> pages)
    {
        try
        {
            foreach (var pageId in pages)
                _storage.FreePage(pageId);
        }
        catch { /* best-effort: never mask the original failure */ }
        index.Dispose();
    }

    private async Task RebuildIndexAsync(CollectionSecondaryIndex<TId, T> index, CancellationToken ct = default, bool skipUnreadableDocuments = true)
    {
        var transaction = _storage.BeginTransaction(IsolationLevel.ReadCommitted);
        try
        {
            await FillIndexAsync(index, transaction, skipUnreadableDocuments, ct).ConfigureAwait(false);
            await transaction.CommitAsync(ct);
        }
        catch
        {
            await transaction.RollbackAsync();
            throw;
        }
    }

    private async Task FillIndexAsync(CollectionSecondaryIndex<TId, T> index, ITransaction transaction, bool skipUnreadableDocuments, CancellationToken ct)
    {
        // Iterate all documents in the collection via primary index
        foreach (var entry in _primaryIndex.Range(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, transaction.TransactionId))
        {
            ct.ThrowIfCancellationRequested();
            try
            {
                var document = await FindByLocationAsync(entry.Location, transaction.TransactionId, ct);
                if (document != null)
                {
                    index.Insert(document, entry.Location, transaction);
                }
            }
            catch when (skipUnreadableDocuments)
            {
                // Skip documents that fail to load or index
                // Production: should log errors
            }
        }
    }

    #endregion

    #region Data Page Management

    private Task<uint> FindPageWithSpace(int requiredBytes, ITransaction transaction)
    {
        var txnId = transaction.TransactionId;

        // Fast path: try current page first (avoids a full FSI scan on the common case).
        if (_currentDataPage != 0)
        {
            if (_fsi.TryGetFreeBytes(_currentDataPage, out var freeBytes))
            {
                if (freeBytes >= requiredBytes && !_storage.IsPageLocked(_currentDataPage, txnId))
                    return Task.FromResult(_currentDataPage);
            }
            else
            {
                // Page not yet in FSI (e.g., after a rollback recovery): read header from disk.
                Span<byte> page = stackalloc byte[SlottedPageHeader.Size];
                _storage.ReadPageHeader(_currentDataPage, null, page);
                var header = SlottedPageHeader.ReadFrom(page);

                if (header.AvailableFreeSpace >= requiredBytes)
                {
                    _fsi.Update(_currentDataPage, header.AvailableFreeSpace);
                    if (!_storage.IsPageLocked(_currentDataPage, txnId))
                        return Task.FromResult(_currentDataPage);
                }
            }
        }

        // Search FSI: O(BucketCount) = O(1) regardless of the number of tracked pages.
        // Use the cached _isPageLocked delegate to avoid per-call closure allocation.
        return Task.FromResult(_fsi.FindPage(requiredBytes, txnId, _isPageLocked));
    }

    private Task<uint> AllocateNewDataPage(ITransaction transaction)
    {
        var pageId = _storage.AllocateCollectionPage(_collectionName);

        // Initialize slotted page header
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

            // Transaction write or direct write
            if (transaction is Transaction t)
            {
                // OPTIMIZATION: Pass ReadOnlyMemory to avoid ToArray() allocation
                var writeOp = new WriteOperation(ObjectId.Empty, buffer.AsMemory(0, _storage.PageSize), pageId, OperationType.AllocatePage);
                t.AddWrite(writeOp);
            }
            else
            {
                _storage.WritePage(pageId, transaction.TransactionId, buffer);
            }

            SnapshotFsiForTransaction(transaction, pageId);
            _fsi.Update(pageId, header.AvailableFreeSpace);
            _currentDataPage = pageId;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }

        return Task.FromResult(pageId);
    }

    private async Task<ushort> InsertIntoPage(uint pageId, byte[] data, ITransaction transaction)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);

        try
        {
            _storage.ReadPage(pageId, transaction.TransactionId, buffer);

            var header = SlottedPageHeader.ReadFrom(buffer);

            // ROLLBACK RECOVERY: If the page is completely zeroed (e.g., from a rolled-back allocation)
            // we re-initialize the header for the current transaction.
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

            // Check free space
            var freeSpace = header.AvailableFreeSpace;
            var requiredSpace = data.Length + SlotEntry.Size;

            if (freeSpace < requiredSpace)
            {
                // Capture the stale FSI value for the diagnostic message before correcting it.
                // Correcting the FSI here breaks the "poisoned-cache loop" that arises when a
                // transaction that updated the FSI (e.g. a delete) was subsequently rolled back:
                // the physical page reverts via WAL but the in-memory FSI is not reverted,
                // leaving it with an overly optimistic free-space value. Without this correction
                // every subsequent insert would be routed to the same full page and fail.
                _fsi.TryGetFreeBytes(pageId, out var staleFsi);
                _fsi.Update(pageId, freeSpace);
                throw new InvalidOperationException($"Not enough space: need {requiredSpace}, have {freeSpace} | PageId={pageId} | SlotCount={header.SlotCount} | Start={header.FreeSpaceStart} | End={header.FreeSpaceEnd} | FSI={staleFsi}");
            }

            // Find free slot (reuse deleted or create new)
            ushort slotIndex = FindFreeSlot(buffer, ref header);

            // Write document at end of used space (grows up)
            var docOffset = header.FreeSpaceEnd - data.Length;
            data.CopyTo(buffer.AsSpan(docOffset, data.Length));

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

            // NEW: Buffer write in transaction or write immediately
            if (transaction is Transaction t)
            {
                // OPTIMIZATION: Pass ReadOnlyMemory to avoid ToArray() allocation
                var writeOp = new WriteOperation(
                    documentId: ObjectId.Empty,
                    newValue: buffer.AsMemory(0, _storage.PageSize),
                    pageId: pageId,
                    type: OperationType.Insert
                );
                t.AddWrite(writeOp);
            }
            else
            {
                _storage.WritePage(pageId, transaction.TransactionId, buffer);
            }

            SnapshotFsiForTransaction(transaction, pageId);
            _fsi.Update(pageId, header.AvailableFreeSpace);

            return slotIndex;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private ushort FindFreeSlot(Span<byte> page, ref SlottedPageHeader header)
    {
        // Scan existing slots for deleted ones
        for (ushort i = 0; i < header.SlotCount; i++)
        {
            var slotOffset = SlottedPageHeader.Size + (i * SlotEntry.Size);
            var slot = SlotEntry.ReadFrom(page.Slice(slotOffset, SlotEntry.Size));

            if ((slot.Flags & SlotFlags.Deleted) != 0)
                return i; // Reuse deleted slot
        }

        // No free slot, use next index
        return header.SlotCount;
    }

    private uint AllocateOverflowPage(ReadOnlySpan<byte> data, uint nextOverflowPageId, ITransaction transaction)
    {
        var pageId = _storage.AllocateCollectionPage(_collectionName);
        var buffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);

        try
        {
            buffer.AsSpan().Clear();

            var header = new SlottedPageHeader
            {
                PageId = pageId,
                PageType = PageType.Overflow,
                SlotCount = 0,
                FreeSpaceStart = SlottedPageHeader.Size,
                FreeSpaceEnd = (ushort)_storage.PageSize,
                NextOverflowPage = nextOverflowPageId,
                TransactionId = 0
            };

            header.WriteTo(buffer);

            // Write data immediately after header
            data.CopyTo(buffer.AsSpan(SlottedPageHeader.Size));

            // NEW: Buffer write in transaction or write immediately
            var writeOp = new WriteOperation(
                documentId: ObjectId.Empty,
                newValue: buffer.AsMemory(0, _storage.PageSize),
                pageId: pageId,
                type: OperationType.Insert
            );
            ((Transaction)transaction).AddWrite(writeOp);

            return pageId;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private async Task<(uint pageId, ushort slotIndex)> InsertWithOverflow(byte[] data, ITransaction transaction)
    {
        // 1. Calculate Primary Chunk Size
        // We need 8 bytes for metadata (TotalLength: 4, NextOverflowPage: 4)
        const int MetadataSize = 8;
        int maxPrimaryPayload = _maxDocumentSizeForSinglePage - MetadataSize;

        // 2. Build Overflow Chain (Reverse Order)
        // We must ensure that pages closer to Primary are FULL (PageSize-Header),
        // and only the last page (tail) is partial. This matches FindByLocation greedy reading.

        uint nextOverflowPageId = 0;
        int overflowChunkSize = _storage.PageSize - SlottedPageHeader.Size;
        int totalOverflowBytes = data.Length - maxPrimaryPayload;

        if (totalOverflowBytes > 0)
        {
            int tailSize = totalOverflowBytes % overflowChunkSize;
            int fullPages = totalOverflowBytes / overflowChunkSize;

            // 2a. Handle Tail (if any) - This is the highest offset
            if (tailSize > 0)
            {
                int tailOffset = maxPrimaryPayload + (fullPages * overflowChunkSize);
                var overflowPageId = AllocateOverflowPage(
                    data.AsSpan(tailOffset, tailSize),
                    nextOverflowPageId, // Points to 0 (or previous tail if we had one? No, 0)
                    transaction
                );
                nextOverflowPageId = overflowPageId;
            }
            else if (fullPages > 0)
            {
                // If no tail, nextId starts at 0.
            }

            // 2b. Handle Full Pages (Reverse order)
            // Iterate from last full page down to first full page
            for (int i = fullPages - 1; i >= 0; i--)
            {
                int chunkOffset = maxPrimaryPayload + (i * overflowChunkSize);
                var overflowPageId = AllocateOverflowPage(
                    data.AsSpan(chunkOffset, overflowChunkSize),
                    nextOverflowPageId,
                    transaction
                );
                nextOverflowPageId = overflowPageId;
            }
        }

        // 3. PrepareAsync Primary Page Payload
        // Layout: [TotalLength (4)] [NextOverflowPage (4)] [DataChunk (...)]
        // Since we are in InsertWithOverflow, we know data.Length > maxPrimaryPayload
        int primaryPayloadSize = maxPrimaryPayload;
        int totalSlotSize = MetadataSize + primaryPayloadSize;

        // Allocate primary page
        var primaryPageId = await FindPageWithSpace(totalSlotSize + SlotEntry.Size, transaction);
        if (primaryPageId == 0)
            primaryPageId = await AllocateNewDataPage(transaction);

        // 4. Write to Primary Page
        var buffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
        try
        {
            _storage.ReadPage(primaryPageId, transaction.TransactionId, buffer);

            var header = SlottedPageHeader.ReadFrom(buffer);

            // Find free slot
            ushort slotIndex = FindFreeSlot(buffer, ref header);

            // Write payload at end of used space
            var docOffset = header.FreeSpaceEnd - totalSlotSize;
            var payloadSpan = buffer.AsSpan(docOffset, totalSlotSize);

            // Write Metadata
            System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(payloadSpan.Slice(0, 4), data.Length); // Total Length
            System.Buffers.Binary.BinaryPrimitives.WriteUInt32LittleEndian(payloadSpan.Slice(4, 4), nextOverflowPageId); // First Overflow Page

            // Write Data Chunk
            data.AsSpan(0, primaryPayloadSize).CopyTo(payloadSpan.Slice(8));

            // Write Slot Entry
            // FLAGS: HasOverflow
            // LENGTH: Length of data *in this slot* (Metadata + Chunk)
            // This avoids the 65KB limit issue for the SlotEntry.Length field itself, 
            // as specific slots are bounded by Page Size (16KB).
            var slotOffset = SlottedPageHeader.Size + (slotIndex * SlotEntry.Size);
            var slot = new SlotEntry
            {
                Offset = (ushort)docOffset,
                Length = (ushort)totalSlotSize,
                Flags = SlotFlags.HasOverflow
            };
            slot.WriteTo(buffer.AsSpan(slotOffset));

            // UpdateAsync header
            if (slotIndex >= header.SlotCount)
                header.SlotCount = (ushort)(slotIndex + 1);

            header.FreeSpaceStart = (ushort)(SlottedPageHeader.Size + (header.SlotCount * SlotEntry.Size));
            header.FreeSpaceEnd = (ushort)docOffset;
            header.WriteTo(buffer);

            // NEW: Buffer write in transaction or write immediately
            var writeOp = new WriteOperation(
                documentId: ObjectId.Empty,
                newValue: buffer.AsMemory(0, _storage.PageSize),
                pageId: primaryPageId,
                type: OperationType.Insert
            );
            ((Transaction)transaction).AddWrite(writeOp);

            SnapshotFsiForTransaction(transaction, primaryPageId);
            _fsi.Update(primaryPageId, header.AvailableFreeSpace);

            return (primaryPageId, slotIndex);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    /// <summary>
    /// Asynchronously inserts a new document into the collection
    /// </summary>
    /// <remarks>
    /// With a caller-owned <paramref name="transaction"/>: if the call throws
    /// <see cref="BLiteValidationException"/> (duplicate key, vector dimension mismatch, document or
    /// key too large), it wrote nothing and the transaction stays active, so the caller can catch it,
    /// carry on and commit. Any other failure while writing rolls the transaction back
    /// (<see cref="ITransaction.State"/> becomes <see cref="TransactionState.Aborted"/>), so that a
    /// half-applied write, with the data and its indexes out of step, can never be committed.
    /// </remarks>
    public async ValueTask<TId> InsertAsync(T entity, ITransaction? transaction, CancellationToken ct = default)
    {
        if (entity == null) throw new ArgumentNullException(nameof(entity));

        var sw = _storage.MetricsDispatcher != null ? ValueStopwatch.StartNew() : default;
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
                    var id = await InsertCore(entity, transaction);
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
                    return id;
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
                _storage.MetricsDispatcher?.Publish(new MetricEvent
                {
                    Timestamp      = sw.StartTimestamp,
                    Type           = MetricEventType.CollectionInsert,
                    ElapsedMicros  = sw.GetElapsedMicros(),
                    CollectionName = _collectionName,
                    Success        = success,
                });
        }
    }

    /// <summary>
    /// Asynchronously inserts multiple documents in a single transaction.
    /// </summary>
    /// <remarks>
    /// With a caller-owned <paramref name="transaction"/> the call is all or nothing: if the first
    /// document is rejected with <see cref="BLiteValidationException"/> (duplicate key, vector
    /// dimension mismatch, document or key too large), nothing was written and the transaction stays
    /// active. Any other failure, including a rejected document after earlier documents of the batch
    /// were written, rolls the transaction back (<see cref="ITransaction.State"/> becomes
    /// <see cref="TransactionState.Aborted"/>).
    /// </remarks>
    public async ValueTask<List<TId>> InsertBulkAsync(IEnumerable<T> entities, ITransaction? transaction, CancellationToken ct = default)
    {
        if (entities == null) throw new ArgumentNullException(nameof(entities));

        var entityList = entities.ToList();
        var ids = new List<TId>(entityList.Count);

        WriteFailure.EnsureWritable(transaction);

        if (!await _collectionLock.WaitAsync(WriteLockTimeoutMs, ct))
            throw new TimeoutException("Timed out acquiring collection lock (InsertBulk).");

        bool autoCommit = transaction == null;
        try
        {
            for (int attempt = 1; ; attempt++)
            {
                transaction ??= _storage.BeginTransaction(IsolationLevel.ReadCommitted);
                try
                {
                    await InsertBulkInternal(entityList, ids, transaction);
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

    private async Task InsertBulkInternal(List<T> entityList, List<TId> ids, ITransaction transaction)
    {
        // Scale batch size with available cores: more parallelism on multi-core machines.
        // Clamped to [32, 200] to avoid pathological cases on very high-core-count machines.
        int BATCH_SIZE = Math.Max(32, Math.Min(Environment.ProcessorCount * 4, 200));

        for (int batchStart = 0; batchStart < entityList.Count; batchStart += BATCH_SIZE)
        {
            int batchEnd = Math.Min(batchStart + BATCH_SIZE, entityList.Count);
            int batchCount = batchEnd - batchStart;

            // PHASE 1: Parallel serialize this batch
            var serializedBatch = new (TId id, byte[] data, int length)[batchCount];

            System.Threading.Tasks.Parallel.For(0, batchCount, i =>
            {
                var entity = entityList[batchStart + i];
                var id = EnsureId(entity);
                var length = SerializeWithRetry(entity, out var buffer);
                serializedBatch[i] = (id, buffer, length);
            });

            // PHASE 2: Sequential insert this batch
            for (int i = 0; i < batchCount; i++)
            {
                var (id, buffer, length) = serializedBatch[i];
                var entity = entityList[batchStart + i];

                try
                {
                    await InsertDataCore(id, entity, buffer, transaction, length);
                    ids.Add(id);
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(buffer);
                }
            }
        }
    }

    private TId EnsureId(T entity)
    {
        var id = _mapper.GetId(entity);
        if (EqualityComparer<TId>.Default.Equals(id, default!))
        {
            if (typeof(TId) == typeof(ObjectId))
            {
                id = (TId)(object)ObjectId.NewObjectId();
                _mapper.SetId(entity, id);
            }
            else if (typeof(TId) == typeof(Guid))
            {
                id = (TId)(object)Guid.NewGuid();
                _mapper.SetId(entity, id);
            }
            else if (typeof(TId) == typeof(int))
            {
                id = (TId)(object)(int)_storage.GetNextSequence(_collectionName);
                _mapper.SetId(entity, id);
            }
            else if (typeof(TId) == typeof(long))
            {
                id = (TId)(object)_storage.GetNextSequence(_collectionName);
                _mapper.SetId(entity, id);
            }
            else if (typeof(TId) == typeof(string))
            {
                id = (TId)(object)Ulid.NewUlid().ToString();
                _mapper.SetId(entity, id);
            }
        }
        return id;
    }

    private async Task<TId> InsertCore(T entity, ITransaction transaction)
    {
        var id = EnsureId(entity);
        var length = SerializeWithRetry(entity, out var buffer);
        try
        {
            await InsertDataCore(id, entity, buffer, transaction, length);
            return id;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private async Task InsertDataCore(TId id, T entity, byte[] docData, ITransaction transaction, int docLength = -1)
    {
        if (docLength >= 0 && docLength < docData.Length)
            docData = docData[..docLength]; // trim to actual serialized size

        // ── AUDIT: start ─────────────────────────────────────────────────────
        var auditVsw = (_storage.AuditSink is not null || _storage.AuditMetrics is not null)
            ? ValueStopwatch.StartNew()
            : default;
        // ────────────────────────────────────────────────────────────────────

        // Everything that can reject the document is checked before any page is written, so a
        // rejected insert leaves nothing behind (BLiteValidationException keeps the transaction usable).
        var key = _mapper.ToIndexKey(id);
        ValidatePrimaryKeyForInsert(id, key, transaction);
        _indexManager.EnsureUniqueInAll(entity, null, transaction);
        _indexManager.ValidateKeysInAll(entity);

        DocumentLocation location;
        if (_isTimeSeries)
        {
            // Wrap the already-serialized BSON bytes in a BsonDocument so InsertTimeSeries
            // can read the timestamp field and manage TimeSeriesPage allocation/pruning.
            var bsonDoc = new BsonDocument(docData.ToArray(), _storage.GetKeyReverseMap(), _storage.GetKeyMap());
            var loc = _storage.InsertTimeSeries(_collectionName, bsonDoc, transaction);
            location = new DocumentLocation(loc.PageId, (ushort)loc.SlotIndex);
        }
        else if (docData.Length + SlotEntry.Size <= _maxDocumentSizeForSinglePage)
        {
            var pageId = await FindPageWithSpace(docData.Length + SlotEntry.Size, transaction);
            if (pageId == 0) pageId = await AllocateNewDataPage(transaction);
            var slotIndex = await InsertIntoPage(pageId, docData, transaction);
            location = new DocumentLocation(pageId, slotIndex);
        }
        else
        {
            var (pageId, slotIndex) = await InsertWithOverflow(docData, transaction);
            location = new DocumentLocation(pageId, slotIndex);
        }

        _primaryIndex.Insert(key, location, transaction.TransactionId);
        _indexManager.InsertIntoAll(entity, location, transaction);

        // ── AUDIT: emit ──────────────────────────────────────────────────────
        if (auditVsw.IsActive)
        {
            var elapsed = auditVsw.GetElapsed();
            var opts    = _storage.AuditOptions!;
            var userId  = (opts.ContextProvider ?? Audit.AmbientAuditContext.Instance).GetCurrentUserId();
            var evt     = new Audit.InsertAuditEvent(
                TransactionId:    transaction.TransactionId,
                CollectionName:   _collectionName,
                DocumentSizeBytes: docData.Length,
                Elapsed:          elapsed,
                UserId:           userId);

            _storage.AuditSink?.OnInsert(evt);
            _storage.AuditMetrics?.RecordInsert(elapsed);

            // Slow-insert detection
            if (opts.SlowOperationThreshold is { } threshold && elapsed > threshold)
            {
                _storage.AuditSink?.OnSlowOperation(new Audit.SlowOperationEvent(
                    Audit.SlowOperationType.Insert,
                    CollectionName: _collectionName,
                    Elapsed:        elapsed,
                    Detail:         null));
            }
        }
        // ────────────────────────────────────────────────────────────────────

        // Notify CDC
        await NotifyCdc(OperationType.Insert, id, transaction, docData);
    }

    /// <summary>
    /// Throws <see cref="BLiteValidationException"/> if <paramref name="key"/> cannot be inserted
    /// into the primary index: it is already taken, or it is larger than a node page.
    /// </summary>
    private void ValidatePrimaryKeyForInsert(TId id, IndexKey key, ITransaction transaction)
    {
        if (key.Data.Length > _primaryIndex.MaxKeySize)
            throw new BLiteValidationException(
                $"Id of {key.Data.Length} bytes is too large for the primary index of collection '{_collectionName}' (maximum {_primaryIndex.MaxKeySize} bytes).");

        if (_primaryIndex.TryFind(key, out _, transaction.TransactionId))
            throw new BLiteValidationException(
                $"Duplicate key violation: a document with id '{id}' already exists in collection '{_collectionName}'.");
    }

    /// <summary>
    /// Compacts the data area of a slotted page by reclaiming bytes occupied by deleted slots.
    /// Live documents are packed contiguously toward the top of the page and each slot's Offset
    /// field is updated accordingly. Slot indices are never renumbered, so the primary index
    /// remains valid. <see cref="SlottedPageHeader.FreeSpaceEnd"/> is advanced to reflect the
    /// reclaimed space.
    /// </summary>
    /// <param name="buffer">Full page buffer (exactly <c>PageSize</c> bytes) to compact in-place.</param>
    /// <returns><c>true</c> if at least one deleted slot was found and space was reclaimed; <c>false</c> if the page was already compact.</returns>
    private bool CompactPage(Span<byte> buffer)
    {
        var header = SlottedPageHeader.ReadFrom(buffer);
        if (header.SlotCount == 0) return false;

        // Gather live (non-deleted) slots
        var liveSlots = new List<(ushort index, SlotEntry slot)>(header.SlotCount);
        for (ushort i = 0; i < header.SlotCount; i++)
        {
            var entryOffset = SlottedPageHeader.Size + (i * SlotEntry.Size);
            var slot = SlotEntry.ReadFrom(buffer.Slice(entryOffset, SlotEntry.Size));
            if ((slot.Flags & SlotFlags.Deleted) == 0)
                liveSlots.Add((i, slot));
        }

        if (liveSlots.Count == header.SlotCount)
            return false; // No deleted slots — nothing to compact

        // Pack live document data from top of page downward using a temp copy
        // of the data area to avoid read-after-write corruption.
        var temp = ArrayPool<byte>.Shared.Rent(buffer.Length);
        try
        {
            buffer.CopyTo(temp);
            ushort newEnd = (ushort)buffer.Length;
            foreach (var (idx, slot) in liveSlots)
            {
                newEnd -= slot.Length;
                // Copy original bytes from temp into the new (higher) position in buffer
                temp.AsSpan(slot.Offset, slot.Length).CopyTo(buffer.Slice(newEnd, slot.Length));
                // UpdateAsync slot entry to point at the new offset
                var updatedSlot = slot;
                updatedSlot.Offset = newEnd;
                var entryOffset = SlottedPageHeader.Size + (idx * SlotEntry.Size);
                updatedSlot.WriteTo(buffer.Slice(entryOffset, SlotEntry.Size));
            }

            header.FreeSpaceEnd = newEnd;
            header.WriteTo(buffer);
            return true;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(temp);
        }
    }

    #endregion

    #region Find

    /// <summary>
    /// Async exact-match lookup. Uses <see cref="BTreeIndex.TryFindAsync"/> for the index
    /// traversal and <see cref="FindByLocationAsync"/> for the page read.
    /// </summary>
    public ValueTask<T?> FindByIdAsync(TId id, CancellationToken ct = default)
        => FindByIdAsync(id, null, ct);

    /// <inheritdoc />
    public async ValueTask<T?> FindByIdAsync(TId id, ITransaction? transaction, CancellationToken ct = default)
    {
        var sw = _storage.MetricsDispatcher != null ? ValueStopwatch.StartNew() : default;
        bool success = false;
        var txnId = transaction?.TransactionId ?? 0UL;
        var key = _mapper.ToIndexKey(id);
        try
        {
            var (found, location) = await _primaryIndex.TryFindAsync(key, txnId, ct).ConfigureAwait(false);
            if (!found) return default;
            var result = await FindByLocationAsync(location, txnId, ct).ConfigureAwait(false);
            success = result != null;
            return result;
        }
        finally
        {
            if (sw.IsActive)
                _storage.MetricsDispatcher?.Publish(new MetricEvent
                {
                    Timestamp      = sw.StartTimestamp,
                    Type           = MetricEventType.CollectionFind,
                    ElapsedMicros  = sw.GetElapsedMicros(),
                    CollectionName = _collectionName,
                    Success        = success,
                });
        }
    }

    /// <summary>
    /// Async full-collection scan. Uses <see cref="BTreeIndex.RangeAsync"/> for leaf chaining
    /// and <see cref="FindByLocationAsync"/> for each page read.
    /// </summary>
    public IAsyncEnumerable<T> FindAllAsync(CancellationToken ct = default)
        => FindAllAsync(null, ct);

    /// <inheritdoc />
    public async IAsyncEnumerable<T> FindAllAsync(ITransaction? transaction, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        var sw = _storage.MetricsDispatcher != null ? ValueStopwatch.StartNew() : default;
        var txnId = transaction?.TransactionId ?? 0UL;

        var pageCache = new Dictionary<uint, byte[]>();
        try
        {
            await foreach (var entry in _primaryIndex
                .RangeAsync(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, txnId, ct)
                .ConfigureAwait(false))
            {
                ct.ThrowIfCancellationRequested();

                if (!pageCache.TryGetValue(entry.Location.PageId, out var cachedBuffer))
                {
                    cachedBuffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
                    _storage.ReadPage(entry.Location.PageId, txnId, cachedBuffer);
                    pageCache[entry.Location.PageId] = cachedBuffer;
                }

                var entity = await FindByLocationAsync(entry.Location, txnId, cachedBuffer, ct).ConfigureAwait(false);
                if (entity != null)
                    yield return entity;
            }
        }
        finally
        {
            foreach (var buf in pageCache.Values)
                ArrayPool<byte>.Shared.Return(buf);
            if (sw.IsActive)
                _storage.MetricsDispatcher?.Publish(new MetricEvent
                {
                    Timestamp      = sw.StartTimestamp,
                    Type           = MetricEventType.CollectionQuery,
                    ElapsedMicros  = sw.GetElapsedMicros(),
                    CollectionName = _collectionName,
                    Success        = true,
                });
        }
    }

    internal async Task<T?> FindByLocation(DocumentLocation location, ITransaction? transaction = null)
    {
        var txnId = transaction?.TransactionId ?? 0UL;
        var buffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
        try
        {
            // Read from StorageEngine with transaction isolation
            _storage.ReadPage(location.PageId, txnId, buffer);

            var pageType = (PageType)buffer[4];
            if (pageType == PageType.Free || pageType == PageType.Empty)
                return null;

            if (pageType == PageType.TimeSeries)
            {
                int tsOffset = location.SlotIndex;
                if (tsOffset < TimeSeriesPage.DataOffset || tsOffset + 4 > buffer.Length)
                    return null;
                int tsSize = BitConverter.ToInt32(buffer.AsSpan(tsOffset, 4));
                if (tsSize <= 0 || tsOffset + tsSize > buffer.Length)
                    return null;
                return _mapper.Deserialize(new BsonSpanReader(buffer.AsSpan(tsOffset, tsSize), _storage.GetKeyReverseMap()));
            }

            var header = SlottedPageHeader.ReadFrom(buffer);

            if (location.SlotIndex >= header.SlotCount)
                return null;

            var slotOffset = SlottedPageHeader.Size + (location.SlotIndex * SlotEntry.Size);
            var slot = SlotEntry.ReadFrom(buffer.AsSpan(slotOffset));

            if ((slot.Flags & SlotFlags.Deleted) != 0)
                return null;

            if ((slot.Flags & SlotFlags.HasOverflow) != 0)
            {
                // Layout: [TotalLength (4)] [NextOverflowPage (4)] [DataChunk (...)]
                var payload = buffer.AsSpan(slot.Offset, slot.Length);

                // Read Metadata
                int totalLength = System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(payload.Slice(0, 4));
                uint nextOverflowPageId = System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(payload.Slice(4, 4));

                var fullBuffer = ArrayPool<byte>.Shared.Rent(totalLength);
                try
                {
                    // Copy primary chunk (skipping 8 bytes of metadata)
                    int primaryChunkSize = slot.Length - 8;
                    payload.Slice(8, primaryChunkSize).CopyTo(fullBuffer.AsSpan(0, primaryChunkSize));

                    int offset = primaryChunkSize;
                    var currentOverflowPageId = nextOverflowPageId;

                    // Follow overflow chain
                    while (currentOverflowPageId != 0 && offset < totalLength)
                    {
                        // Read from StorageEngine with transaction isolation
                        _storage.ReadPage(currentOverflowPageId, txnId, buffer);
                        var overflowHeader = SlottedPageHeader.ReadFrom(buffer);

                        // Calculate data in this overflow page
                        // Overflow pages are full data pages (PageSize - HeaderSize)
                        int maxChunkSize = _storage.PageSize - SlottedPageHeader.Size;
                        int remaining = totalLength - offset;
                        int chunkSize = Math.Min(maxChunkSize, remaining);

                        buffer.AsSpan(SlottedPageHeader.Size, chunkSize)
                              .CopyTo(fullBuffer.AsSpan(offset));

                        offset += chunkSize;
                        currentOverflowPageId = overflowHeader.NextOverflowPage;
                    }

                    return _mapper.Deserialize(new BsonSpanReader(fullBuffer.AsSpan(0, totalLength), _storage.GetKeyReverseMap()));
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(fullBuffer);
                }
            }

            // Validation check
            if (slot.Offset + slot.Length > buffer.Length)
            {
                throw new InvalidOperationException($"Corrupted slot: Offset={slot.Offset}, Length={slot.Length}, Buffer={buffer.Length}, SlotIndex={location.SlotIndex}, PageId={location.PageId}, Flags={slot.Flags}");
            }

            var docData = buffer.AsSpan(slot.Offset, slot.Length);
            return _mapper.Deserialize(new BsonSpanReader(docData, _storage.GetKeyReverseMap()));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    /// <summary>
    /// Async version of <see cref="FindByLocation"/>.
    /// All <see cref="Span{T}"/> operations are performed synchronously on the in-memory buffer.
    /// No Span variable survives across an <c>await</c> boundary.
    /// </summary>
    internal ValueTask<T?> FindByLocationAsync(DocumentLocation location, ulong txnId, CancellationToken ct = default)
        => FindByLocationCoreAsync(location, txnId, null, ct);

    // Called when the primary page for this location is already in memory (page-cache fast path).
    // The preloadedPage buffer skips the initial ReadPageAsync; overflow chain pages are still read
    // from storage as needed.
    internal ValueTask<T?> FindByLocationAsync(DocumentLocation location, ulong txnId, byte[] preloadedPage, CancellationToken ct = default)
        => FindByLocationCoreAsync(location, txnId, preloadedPage, ct);

    private async ValueTask<T?> FindByLocationCoreAsync(DocumentLocation location, ulong txnId, byte[]? preloadedPage, CancellationToken ct)
    {
        byte[]? ownedBuffer = null;
        byte[] buffer;

        if (preloadedPage is not null)
        {
            buffer = preloadedPage;
        }
        else
        {
            ownedBuffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
            await _storage.ReadPageAsync(location.PageId, txnId, ownedBuffer.AsMemory(0, _storage.PageSize), ct).ConfigureAwait(false);
            buffer = ownedBuffer;
        }

        try
        {
            // --- all Span work is sync after the first read ---
            var pageType = (PageType)buffer[4];
            if (pageType == PageType.Free || pageType == PageType.Empty)
                return default;

            if (pageType == PageType.TimeSeries)
            {
                int tsOffset = location.SlotIndex;
                if (tsOffset < TimeSeriesPage.DataOffset || tsOffset + 4 > buffer.Length)
                    return default;
                int tsSize = BitConverter.ToInt32(buffer.AsSpan(tsOffset, 4));
                if (tsSize <= 0 || tsOffset + tsSize > buffer.Length)
                    return default;
                return _mapper.Deserialize(new BsonSpanReader(buffer.AsSpan(tsOffset, tsSize), _storage.GetKeyReverseMap()));
            }

            var header = SlottedPageHeader.ReadFrom(buffer);
            if (location.SlotIndex >= header.SlotCount) return default;

            var slotOffset = SlottedPageHeader.Size + (location.SlotIndex * SlotEntry.Size);
            var slot = SlotEntry.ReadFrom(buffer.AsSpan(slotOffset));
            if ((slot.Flags & SlotFlags.Deleted) != 0) return default;

            if ((slot.Flags & SlotFlags.HasOverflow) != 0)
            {
                // Extract scalar values from the buffer before the first await in the loop
                int totalLength        = System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(buffer.AsSpan(slot.Offset, 4));
                uint nextOverflowPage  = System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(buffer.AsSpan(slot.Offset + 4, 4));
                int primaryChunkSize   = slot.Length - 8;

                var fullBuffer = ArrayPool<byte>.Shared.Rent(totalLength);
                // Use a dedicated overflow-chain buffer so the primary page buffer (which may be a
                // shared cached entry from FindAllAsync) is never overwritten during the chain walk.
                var overflowBuffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
                try
                {
                    // Copy primary chunk synchronously (no await here)
                    buffer.AsSpan(slot.Offset + 8, primaryChunkSize).CopyTo(fullBuffer.AsSpan(0, primaryChunkSize));

                    int bytesCopied = primaryChunkSize;
                    uint currentPage = nextOverflowPage;

                    while (currentPage != 0 && bytesCopied < totalLength)
                    {
                        ct.ThrowIfCancellationRequested();
                        await _storage.ReadPageAsync(currentPage, txnId, overflowBuffer.AsMemory(0, _storage.PageSize), ct).ConfigureAwait(false);

                        // Recreate SlottedPageHeader span after each await — safe because overflowBuffer is byte[]
                        uint nextPage   = SlottedPageHeader.ReadFrom(overflowBuffer).NextOverflowPage;
                        int chunkSize   = Math.Min(_storage.PageSize - SlottedPageHeader.Size, totalLength - bytesCopied);
                        overflowBuffer.AsSpan(SlottedPageHeader.Size, chunkSize).CopyTo(fullBuffer.AsSpan(bytesCopied));
                        bytesCopied    += chunkSize;
                        currentPage     = nextPage;
                    }

                    return _mapper.Deserialize(new BsonSpanReader(fullBuffer.AsSpan(0, totalLength), _storage.GetKeyReverseMap()));
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(overflowBuffer);
                    ArrayPool<byte>.Shared.Return(fullBuffer);
                }
            }

            if (slot.Offset + slot.Length > buffer.Length)
                throw new InvalidOperationException($"Corrupted slot: Offset={slot.Offset}, Length={slot.Length}, PageId={location.PageId}");

            // Inline deserialization — Span created after the only await, safe
            return _mapper.Deserialize(new BsonSpanReader(buffer.AsSpan(slot.Offset, slot.Length), _storage.GetKeyReverseMap()));
        }
        finally
        {
            // Only return the buffer to the pool when we own it; caller-provided pages
            // are managed by the caller (e.g. the per-query page cache in QueryIndexAsync).
            if (ownedBuffer is not null)
                ArrayPool<byte>.Shared.Return(ownedBuffer);
        }
    }

    #endregion

    #region Update & Delete

    /// <summary>
    /// Asynchronously updates an existing document in the collection
    /// </summary>
    /// <remarks>
    /// With a caller-owned <paramref name="transaction"/>: if the call throws
    /// <see cref="BLiteValidationException"/> (duplicate key, vector dimension mismatch, document or
    /// key too large), it wrote nothing and the transaction stays active, so the caller can catch it,
    /// carry on and commit. Any other failure while writing rolls the transaction back
    /// (<see cref="ITransaction.State"/> becomes <see cref="TransactionState.Aborted"/>), so that a
    /// half-applied write, with the data and its indexes out of step, can never be committed.
    /// </remarks>
    public async ValueTask<bool> UpdateAsync(T entity, ITransaction? transaction, CancellationToken ct = default)
    {
        if (entity == null) throw new ArgumentNullException(nameof(entity));

        var sw = _storage.MetricsDispatcher != null ? ValueStopwatch.StartNew() : default;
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
                    var result = await UpdateCore(entity, transaction);
                    if (autoCommit && result) await transaction.CommitAsync(ct);
                    success = result;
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
                _storage.MetricsDispatcher?.Publish(new MetricEvent
                {
                    Timestamp      = sw.StartTimestamp,
                    Type           = MetricEventType.CollectionUpdate,
                    ElapsedMicros  = sw.GetElapsedMicros(),
                    CollectionName = _collectionName,
                    Success        = success,
                });
        }
    }

    /// <summary>
    /// Asynchronously updates multiple documents in a single transaction.
    /// </summary>
    /// <remarks>
    /// With a caller-owned <paramref name="transaction"/> the call is all or nothing: if the first
    /// document is rejected with <see cref="BLiteValidationException"/> (duplicate key, vector
    /// dimension mismatch, document or key too large), nothing was written and the transaction stays
    /// active. Any other failure, including a rejected document after earlier documents of the batch
    /// were written, rolls the transaction back (<see cref="ITransaction.State"/> becomes
    /// <see cref="TransactionState.Aborted"/>).
    /// </remarks>
    public async ValueTask<int> UpdateBulkAsync(IEnumerable<T> entities, ITransaction? transaction, CancellationToken ct = default)
    {
        if (entities == null) throw new ArgumentNullException(nameof(entities));

        var entityList = entities.ToList();
        int updateCount = 0;
        bool autoCommit = transaction == null;
        // Documents of this call written so far: a failure after the first one must roll back.
        var progress = new StrongBox<int>();

        WriteFailure.EnsureWritable(transaction);

        if (!await _collectionLock.WaitAsync(WriteLockTimeoutMs, ct))
            throw new TimeoutException("Timed out acquiring collection lock (UpdateBulk).");

        try
        {
            for (int attempt = 1; ; attempt++)
            {
                transaction ??= _storage.BeginTransaction(IsolationLevel.ReadCommitted);
                try
                {
                    updateCount = await UpdateBulkInternal(entityList, transaction, progress);
                    if (autoCommit) await transaction.CommitAsync(ct);
                    return updateCount;
                }
                catch (Exception ex) when (WriteFailure.ShouldRetry(transaction, autoCommit, ex, attempt))
                {
                    // Rolled back and nothing written: run again in a new transaction (#304).
                    transaction = null;
                }
                catch (Exception ex)
                {
                    await WriteFailure.HandleAsync(transaction, autoCommit, ex, callHasWritten: progress.Value > 0);
                    throw;
                }
            }
        }
        finally
        {
            _collectionLock.Release();
        }
    }

    private async Task<int> UpdateBulkInternal(List<T> entityList, ITransaction transaction, StrongBox<int> progress)
    {
        int updateCount = 0;
        const int BATCH_SIZE = 50;

        for (int batchStart = 0; batchStart < entityList.Count; batchStart += BATCH_SIZE)
        {
            int batchEnd = Math.Min(batchStart + BATCH_SIZE, entityList.Count);
            int batchCount = batchEnd - batchStart;

            // PHASE 1: Parallel Serialization
            var serializedBatch = new (TId id, byte[] data, int length, bool found)[batchCount];

            for (int i = 0; i < batchCount; i++)
            {
                var entity = entityList[batchStart + i];
                var id = _mapper.GetId(entity);
                var key = _mapper.ToIndexKey(id);

                // Check if entity exists
                // We do this sequentially to avoid ThreadPool exhaustion or IO-related deadlocks
                if (_primaryIndex.TryFind(key, out var _, transaction.TransactionId))
                {
                    var length = SerializeWithRetry(entity, out var buffer);
                    serializedBatch[i] = (id, buffer, length, true);
                }
                else
                {
                    serializedBatch[i] = (default!, null!, 0, false);
                }
            }

            // PHASE 2: Sequential UpdateAsync
            for (int i = 0; i < batchCount; i++)
            {
                var (id, docData, length, found) = serializedBatch[i];
                if (!found) continue;

                var entity = entityList[batchStart + i];
                try
                {
                    if (await UpdateDataCore(id, entity, docData, transaction, length))
                        progress.Value = ++updateCount;
                }
                finally
                {
                    ArrayPool<byte>.Shared.Return(docData);
                }
            }
        }
        return updateCount;
    }

    private async Task<bool> UpdateCore(T entity, ITransaction transaction)
    {
        var id = _mapper.GetId(entity);
        var length = SerializeWithRetry(entity, out var buffer);
        try
        {
            return await UpdateDataCore(id, entity, buffer, transaction, length);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private async Task<bool> UpdateDataCore(TId id, T entity, byte[] docData, ITransaction transaction, int docLength = -1)
    {
        var key = _mapper.ToIndexKey(id);
        if (!_primaryIndex.TryFind(key, out var oldLocation, transaction.TransactionId))
            return false;

        return await UpdateAtLocationCore(id, entity, docData, key, oldLocation, transaction, docLength);
    }

    /// <summary>
    /// Replaces the document at an already-resolved primary-index location.
    /// Callers that already hold <paramref name="oldLocation"/> from their own
    /// <c>_primaryIndex.TryFind</c> (e.g. <see cref="UpsertCore"/>) use this to avoid a
    /// second lookup for the same key.
    /// </summary>
    private async Task<bool> UpdateAtLocationCore(TId id, T entity, byte[] docData, IndexKey key, DocumentLocation oldLocation, ITransaction transaction, int docLength = -1)
    {
        if (docLength >= 0 && docLength < docData.Length)
            docData = docData[..docLength]; // trim to actual serialized size
        var bytesWritten = docData.Length;

        // Retrieve old version for index updates
        var oldEntity = await FindByLocation(oldLocation, transaction);
        if (oldEntity == null) return false;

        // Everything that can reject the document is checked before any page is written.
        // Unique indexes only where the key changed, so documents that already share a value
        // can still be updated.
        _indexManager.EnsureUniqueInAll(entity, oldEntity, transaction);
        _indexManager.ValidateKeysInAll(entity, oldEntity);

        // Read old page
        var pageBuffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
        try
        {
            _storage.ReadPage(oldLocation.PageId, transaction.TransactionId, pageBuffer);

            var slotOffset = SlottedPageHeader.Size + (oldLocation.SlotIndex * SlotEntry.Size);
            var oldSlot = SlotEntry.ReadFrom(pageBuffer.AsSpan(slotOffset));

            if (bytesWritten <= oldSlot.Length && (oldSlot.Flags & SlotFlags.HasOverflow) == 0)
            {
                // In-place update
                docData.CopyTo(pageBuffer.AsSpan(oldSlot.Offset, bytesWritten));
                var newSlot = oldSlot;
                newSlot.Length = (ushort)bytesWritten;
                newSlot.WriteTo(pageBuffer.AsSpan(slotOffset));
                _storage.WritePage(oldLocation.PageId, transaction.TransactionId, pageBuffer);

                // Notify secondary indexes (primary index unchanged)
                _indexManager.UpdateInAll(oldEntity, entity, oldLocation, oldLocation, transaction);

                // Notify CDC
                await NotifyCdc(OperationType.Update, id, transaction, docData);
                return true;
            }
            else
            {
                // Delete old + insert new. Secondary indexes are moved below, so an entry whose
                // key did not change is re-pointed rather than deleted and inserted again.
                // The primary entry is kept and re-pointed below: the id is unchanged, and one
                // stored before MaxKeySize was lowered (#217) could not be inserted again.
                await DeleteCore(id, transaction, notifyCdc: false, deleteFromIndexes: false, deleteFromPrimary: false);

                DocumentLocation newLocation;
                if (bytesWritten + SlotEntry.Size <= _maxDocumentSizeForSinglePage)
                {
                    var newPageId = await FindPageWithSpace(bytesWritten + SlotEntry.Size, transaction);
                    if (newPageId == 0) newPageId = await AllocateNewDataPage(transaction);
                    var newSlotIndex = await InsertIntoPage(newPageId, docData, transaction);
                    newLocation = new DocumentLocation(newPageId, newSlotIndex);
                }
                else
                {
                    var (newPageId, newSlotIndex) = await InsertWithOverflow(docData, transaction);
                    newLocation = new DocumentLocation(newPageId, newSlotIndex);
                }

                if (!_primaryIndex.Relocate(key, oldLocation, newLocation, transaction.TransactionId))
                    _primaryIndex.Insert(key, newLocation, transaction.TransactionId);
                _indexManager.UpdateInAll(oldEntity, entity, oldLocation, newLocation, transaction);

                // Notify CDC
                await NotifyCdc(OperationType.Update, id, transaction, docData);
                return true;
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(pageBuffer);
        }
    }

    /// <summary>
    /// Inserts <paramref name="entity"/> if its id is unset or not present in the collection,
    /// otherwise replaces the existing document with the same id. Resolved with a single
    /// primary-index lookup per document — not a separate Find followed by Insert/Update.
    /// </summary>
    public ValueTask<UpsertResult<TId>> UpsertAsync(T entity, CancellationToken ct = default)
        => UpsertAsync(entity, null, ct);

    /// <inheritdoc cref="UpsertAsync(T, CancellationToken)"/>
    /// <remarks>
    /// With a caller-owned <paramref name="transaction"/>: if the call throws
    /// <see cref="BLiteValidationException"/> (duplicate key, vector dimension mismatch, document or
    /// key too large), it wrote nothing and the transaction stays active, so the caller can catch it,
    /// carry on and commit. Any other failure while writing rolls the transaction back
    /// (<see cref="ITransaction.State"/> becomes <see cref="TransactionState.Aborted"/>), so that a
    /// half-applied write, with the data and its indexes out of step, can never be committed.
    /// </remarks>
    public async ValueTask<UpsertResult<TId>> UpsertAsync(T entity, ITransaction? transaction, CancellationToken ct = default)
    {
        if (entity == null) throw new ArgumentNullException(nameof(entity));

        var sw = _storage.MetricsDispatcher != null ? ValueStopwatch.StartNew() : default;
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
                    var result = await UpsertCore(entity, transaction);
                    inserted = result.Inserted;
                    if (autoCommit)
                    {
                        await transaction.CommitAsync(ct);
                        // ── OnInsert retention trigger — only fires when this call actually inserted ──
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
                _storage.MetricsDispatcher?.Publish(new MetricEvent
                {
                    Timestamp      = sw.StartTimestamp,
                    Type           = inserted ? MetricEventType.CollectionInsert : MetricEventType.CollectionUpdate,
                    ElapsedMicros  = sw.GetElapsedMicros(),
                    CollectionName = _collectionName,
                    Success        = success,
                });
        }
    }

    /// <summary>
    /// Upserts multiple documents in a single transaction. Each entity is resolved with its
    /// own single primary-index lookup, in list order.
    /// </summary>
    public ValueTask<List<UpsertResult<TId>>> UpsertBulkAsync(IEnumerable<T> entities, CancellationToken ct = default)
        => UpsertBulkAsync(entities, null, ct);

    /// <inheritdoc cref="UpsertBulkAsync(IEnumerable{T}, CancellationToken)"/>
    /// <remarks>
    /// With a caller-owned <paramref name="transaction"/> the call is all or nothing: if the first
    /// document is rejected with <see cref="BLiteValidationException"/> (duplicate key, vector
    /// dimension mismatch, document or key too large), nothing was written and the transaction stays
    /// active. Any other failure, including a rejected document after earlier documents of the batch
    /// were written, rolls the transaction back (<see cref="ITransaction.State"/> becomes
    /// <see cref="TransactionState.Aborted"/>).
    /// </remarks>
    public async ValueTask<List<UpsertResult<TId>>> UpsertBulkAsync(IEnumerable<T> entities, ITransaction? transaction, CancellationToken ct = default)
    {
        if (entities == null) throw new ArgumentNullException(nameof(entities));

        var entityList = entities.ToList();
        var results = new List<UpsertResult<TId>>(entityList.Count);
        bool autoCommit = transaction == null;

        WriteFailure.EnsureWritable(transaction);

        if (!await _collectionLock.WaitAsync(WriteLockTimeoutMs, ct))
            throw new TimeoutException("Timed out acquiring collection lock (UpsertBulk).");

        try
        {
            for (int attempt = 1; ; attempt++)
            {
                transaction ??= _storage.BeginTransaction(IsolationLevel.ReadCommitted);
                try
                {
                    bool anyInserted = false;
                    foreach (var entity in entityList)
                    {
                        var result = await UpsertCore(entity, transaction);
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
    /// Resolves the entity's id, then commits it with a single primary-index lookup:
    /// found → in-place/relocated replace via <see cref="UpdateAtLocationCore"/>;
    /// not found → insert via <see cref="InsertDataCore"/>. When the id is unset
    /// (default), the lookup is skipped entirely since no existing document could match it.
    /// </summary>
    private async Task<UpsertResult<TId>> UpsertCore(T entity, ITransaction transaction)
    {
        var id = _mapper.GetId(entity);
        if (EqualityComparer<TId>.Default.Equals(id, default!))
        {
            var newId = await InsertCore(entity, transaction);
            return new UpsertResult<TId>(newId, Inserted: true);
        }

        var key = _mapper.ToIndexKey(id);
        var length = SerializeWithRetry(entity, out var buffer);
        try
        {
            if (_primaryIndex.TryFind(key, out var oldLocation, transaction.TransactionId))
            {
                if (!await UpdateAtLocationCore(id, entity, buffer, key, oldLocation, transaction, length))
                    throw new InvalidOperationException(
                        $"Upsert failed for id '{id}': the primary index resolved a location whose document could not be read (stale or corrupted index entry).");
                return new UpsertResult<TId>(id, Inserted: false);
            }
            else
            {
                await InsertDataCore(id, entity, buffer, transaction, length);
                return new UpsertResult<TId>(id, Inserted: true);
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    /// <summary>
    /// Asynchronously deletes a document by its primary key.
    /// </summary>
    /// <remarks>
    /// With a caller-owned <paramref name="transaction"/>, a failure while writing rolls the
    /// transaction back (<see cref="ITransaction.State"/> becomes <see cref="TransactionState.Aborted"/>),
    /// so that a half-applied delete can never be committed.
    /// </remarks>
    public async ValueTask<bool> DeleteAsync(TId id, ITransaction? transaction, CancellationToken ct = default)
    {
        var sw = _storage.MetricsDispatcher != null ? ValueStopwatch.StartNew() : default;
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
                    var result = await DeleteCore(id, transaction);
                    if (autoCommit && result) await transaction.CommitAsync(ct);
                    success = result;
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
                _storage.MetricsDispatcher?.Publish(new MetricEvent
                {
                    Timestamp      = sw.StartTimestamp,
                    Type           = MetricEventType.CollectionDelete,
                    ElapsedMicros  = sw.GetElapsedMicros(),
                    CollectionName = _collectionName,
                    Success        = success,
                });
        }
    }

    /// <summary>
    /// Asynchronously deletes multiple documents in a single transaction.
    /// </summary>
    /// <remarks>
    /// With a caller-owned <paramref name="transaction"/>, a failure while writing rolls the
    /// transaction back (<see cref="ITransaction.State"/> becomes <see cref="TransactionState.Aborted"/>),
    /// so that a half-applied delete can never be committed.
    /// </remarks>
    public async ValueTask<int> DeleteBulkAsync(IEnumerable<TId> ids, ITransaction? transaction, CancellationToken ct = default)
    {
        if (ids == null) throw new ArgumentNullException(nameof(ids));
        // Read once: a write retried after a conflict (#304) runs over the same items.
        var idList = ids.ToList();

        int deleteCount = 0;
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
                    deleteCount = await DeleteBulkInternal(idList, transaction);
                    if (autoCommit) await transaction.CommitAsync(ct);
                    return deleteCount;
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

    private async Task<int> DeleteBulkInternal(IEnumerable<TId> ids, ITransaction transaction)
    {
        int deleteCount = 0;
        foreach (var id in ids)
        {
            if (await DeleteCore(id, transaction))
                deleteCount++;
        }
        return deleteCount;
    }

    private async Task<bool> DeleteCore(TId id, ITransaction transaction, bool notifyCdc = true, bool deleteFromIndexes = true, bool deleteFromPrimary = true)
    {
        var key = _mapper.ToIndexKey(id);
        if (!_primaryIndex.TryFind(key, out var location, transaction.TransactionId))
            return false;

        // Notify secondary indexes BEFORE deleting document from storage
        if (deleteFromIndexes)
        {
            var entity = await FindByLocation(location, transaction);
            if (entity != null)
            {
                _indexManager.DeleteFromAll(entity, location, transaction);
            }
        }

        // Read page
        var buffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
        try
        {
            _storage.ReadPage(location.PageId, transaction.TransactionId, buffer);

            var slotOffset = SlottedPageHeader.Size + (location.SlotIndex * SlotEntry.Size);
            var slot = SlotEntry.ReadFrom(buffer.AsSpan(slotOffset));

            // Check if slot has overflow and free it
            if ((slot.Flags & SlotFlags.HasOverflow) != 0)
            {
                var nextOverflowPage = System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(
                    buffer.AsSpan(slot.Offset + 4, 4));
                await FreeOverflowChain(nextOverflowPage, transaction);
            }

            // Mark slot as deleted
            var newSlot = slot;
            newSlot.Flags |= SlotFlags.Deleted;
            newSlot.WriteTo(buffer.AsSpan(slotOffset));

            // Compact the page: reclaim the bytes that belonged to the deleted document
            // and advance FreeSpaceEnd so FindPageWithSpace can see the freed space.
            CompactPage(buffer.AsSpan(0, _storage.PageSize));

            // Secure erase: zero-fill the free space area so the deleted document bytes
            // are unrecoverable at the page level, supporting GDPR Art. 17 compliance.
            var postCompactHeader = SlottedPageHeader.ReadFrom(buffer.AsSpan(0, SlottedPageHeader.Size));
            buffer.AsSpan(postCompactHeader.FreeSpaceStart,
                postCompactHeader.FreeSpaceEnd - postCompactHeader.FreeSpaceStart).Clear();

            _storage.WritePage(location.PageId, transaction.TransactionId, buffer);

            // Update the free space index with post-compaction free bytes.
            // Snapshot the pre-modification value first so that a rollback can restore it.
            var compactedHeader = SlottedPageHeader.ReadFrom(buffer.AsSpan(0, SlottedPageHeader.Size));
            SnapshotFsiForTransaction(transaction, location.PageId);
            _fsi.Update(location.PageId, compactedHeader.AvailableFreeSpace);

            // Remove from primary index
            if (deleteFromPrimary)
                _primaryIndex.Delete(key, location, transaction.TransactionId);

            // Notify CDC
            if (notifyCdc) 
                await NotifyCdc(OperationType.Delete, id, transaction);

            return true;
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private async Task FreeOverflowChain(uint overflowPageId, ITransaction transaction)
    {
        var tempBuffer = ArrayPool<byte>.Shared.Rent(_storage.PageSize);
        try
        {
            while (overflowPageId != 0)
            {
                _storage.ReadPage(overflowPageId, transaction.TransactionId, tempBuffer);
                var header = SlottedPageHeader.ReadFrom(tempBuffer);
                var nextPage = header.NextOverflowPage;

                // Recycle this page once the transaction commits: until then the committed
                // document, which a rollback returns to, still uses it (#233).
                _storage.FreePageOnCommit(overflowPageId, transaction.TransactionId);

                overflowPageId = nextPage;
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(tempBuffer);
        }
    }

    #endregion

    #region Query Helpers

    /// <summary>
    /// Asynchronously counts all documents in the collection.
    /// If called within a transaction, will count uncommitted changes.
    /// </summary>
    /// <param name="ct">Cancellation token</param>
    /// <returns>Number of documents</returns>
    public Task<int> CountAsync(CancellationToken ct = default)
    {
        var sw = _storage.MetricsDispatcher != null ? ValueStopwatch.StartNew() : default;
        try
        {
            // Count all entries in primary index
            // Use generic min/max keys for the index
            var minKey = IndexKey.MinKey;
            var maxKey = IndexKey.MaxKey;
            return Task.FromResult(_primaryIndex.Range(minKey, maxKey, IndexDirection.Forward, (ulong?)null).Count());
        }
        finally
        {
            if (sw.IsActive)
                _storage.MetricsDispatcher?.Publish(new MetricEvent
                {
                    Timestamp      = sw.StartTimestamp,
                    Type           = MetricEventType.CollectionQuery,
                    ElapsedMicros  = sw.GetElapsedMicros(),
                    CollectionName = _collectionName,
                    Success        = true,
                });
        }
    }

    /// <summary>
    /// Returns the minimum field value from this collection using an <see cref="IndexMinMax"/> plan.
    /// When the plan targets a B-Tree index, the O(log n) index boundary read is used.
    /// Falls back to a BSON-level full collection scan when no index is available.
    /// </summary>
    public async ValueTask<TResult> MinBoundaryAsync<TResult>(IndexMinMax plan, CancellationToken ct = default)
    {
        if (plan.Kind == IndexMinMax.PlanKind.IndexBoundary)
        {
            var index = _indexManager.GetReadableIndex(plan.IndexName!);
            if (index != null)
            {
                T? doc = null;
                await foreach (var d in QueryIndexAsync(plan.IndexName!, null, null, ascending: true, skip: 0, take: 1, ct: ct).ConfigureAwait(false))
                {
                    doc = d;
                    break;
                }
                if (doc != null)
                {
                    var keyValue = index.Definition.KeySelector(doc);
                    if (keyValue is TResult r) return r;
                }
                return default!;
            }
            // Index was not found; cannot fall back (no BsonAggregator stored for IndexBoundary plans).
            return default!;
        }

        // BsonAggregate fallback: scan the collection using BSON field reads.
        var agg = plan.Fallback!;
        return await BsonAggregateFieldAsync<TResult>(agg, isMin: true, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Returns the maximum field value from this collection using an <see cref="IndexMinMax"/> plan.
    /// When the plan targets a B-Tree index, the O(log n) index boundary read is used.
    /// Falls back to a BSON-level full collection scan when no index is available.
    /// </summary>
    public async ValueTask<TResult> MaxBoundaryAsync<TResult>(IndexMinMax plan, CancellationToken ct = default)
    {
        if (plan.Kind == IndexMinMax.PlanKind.IndexBoundary)
        {
            var index = _indexManager.GetReadableIndex(plan.IndexName!);
            if (index != null)
            {
                T? doc = null;
                await foreach (var d in QueryIndexAsync(plan.IndexName!, null, null, ascending: false, skip: 0, take: 1, ct: ct).ConfigureAwait(false))
                {
                    doc = d;
                    break;
                }
                if (doc != null)
                {
                    var keyValue = index.Definition.KeySelector(doc);
                    if (keyValue is TResult r) return r;
                }
                return default!;
            }
            return default!;
        }

        var agg = plan.Fallback!;
        return await BsonAggregateFieldAsync<TResult>(agg, isMin: false, ct).ConfigureAwait(false);
    }

    private async Task<TResult> BsonAggregateFieldAsync<TResult>(BsonAggregator agg, bool isMin, CancellationToken ct)
    {
        var readField = BsonExpressionEvaluator.CreateFieldProjector<TResult>(agg.FieldName, _storage.GetKeyMap());
        var hasValue = BsonExpressionEvaluator.CreateNullCheckPredicate(agg.FieldName, expectNull: false, _storage.GetKeyMap());
        // Boxed so that a document without a value is skipped instead of counting as default(TResult).
        BsonReaderProjector<System.Runtime.CompilerServices.StrongBox<TResult>> projector =
            reader => hasValue(reader) ? new System.Runtime.CompilerServices.StrongBox<TResult>(readField(reader)!) : null;
        TResult result = default!;
        bool found = false;
        var comparer = Comparer<TResult>.Default;

        await foreach (var box in ScanAsync(projector, ct).ConfigureAwait(false))
        {
            ct.ThrowIfCancellationRequested();
            var value = box.Value!;
            if (!found)
            {
                result = value;
                found = true;
            }
            else if (isMin)
            {
                if (comparer.Compare(value, result) < 0) result = value;
            }
            else
            {
                if (comparer.Compare(value, result) > 0) result = value;
            }
        }

        return result;
    }

    /// <summary>
    /// Counts documents matching <paramref name="whereClause"/> without fully materializing
    /// the result set in memory.
    /// <list type="number">
    ///   <item>If the predicate targets an indexed field with an exact-covering filter,
    ///         the count is derived from an index key-only leaf scan — zero data-page reads.</item>
    ///   <item>Otherwise the documents are streamed through <see cref="FetchAsync"/> (index /
    ///         BSON / full-scan strategies) and counted in a tight loop without accumulating
    ///         a <c>List&lt;T&gt;</c>.</item>
    /// </list>
    /// </summary>
    [RequiresDynamicCode("Count-by-predicate uses index optimization and Expression.Compile() which require dynamic code generation.")]
    [RequiresUnreferencedCode("Count-by-predicate uses reflection to resolve members at runtime. Ensure all entity types are preserved.")]
    internal async Task<int> CountByPredicateAsync(
        System.Linq.Expressions.LambdaExpression whereClause,
        CancellationToken ct = default)
    {
        // Strategy 1: Index key-only scan — no data-page reads at all.
        // Applicable whenever the predicate targets an indexed field AND the index fully
        // covers the predicate (HasResiduePredicate=false).  Strict operators (> / <) set
        // IsExactFilter=false but HasResiduePredicate=false, so we still handle them here
        // by passing the correct start/end inclusivity to CountRange.
        // When HasResiduePredicate=true (compound AND with a non-indexed clause), we must
        // fall through to FetchAsync so the residue predicate is applied per document.
        var indexOpt = Query.IndexOptimizer.TryOptimize<T>(whereClause, GetIndexes(), ConverterRegistry);
        if (indexOpt != null
            && !indexOpt.IsVectorSearch
            && !indexOpt.IsSpatialSearch
            && !indexOpt.IsFullTextSearch
            && !indexOpt.HasResiduePredicate)
        {
            var index = _indexManager.GetIndex(indexOpt.IndexName);
            if (index != null)
            {
                if (indexOpt.InValues != null)
                {
                    int inCount = 0;
                    var seen = new HashSet<object?>(s_inProbeKeyComparer);
                    foreach (var key in indexOpt.InValues)
                    {
                        if (!seen.Add(key)) continue;
                        inCount += index.CountRange(key, key, true, true, null);
                    }
                    return inCount;
                }

                // Use the per-bound inclusivity flags from OptimizationResult.
                // These are set correctly for every operator (==, >=, >, <=, <) and
                // propagated through AND-merges, so compound predicates like
                // x.Price > 50 && x.Price < 90 get both boundaries exclusive.
                return index.CountRange(indexOpt.MinValue, indexOpt.MaxValue,
                    indexOpt.StartInclusive, indexOpt.EndInclusive, null);
            }
        }

        // Strategy 2: BSON-level count — evaluates the predicate on raw BSON bytes without
        // deserialising T.  Combined with the Phase 1 widening of BsonExpressionEvaluator
        // this covers the vast majority of real-world WHERE predicates.
        if (BsonExpressionEvaluator.TryCompile<T>(whereClause, ConverterRegistry, _storage.GetKeyMap()) is { } bsonPred)
            return await CountScanAsync(bsonPred, ct).ConfigureAwait(false);

        // Strategy 3: Stream matching documents via FetchAsync and count without
        // keeping them in a List<T>, relying on FetchAsync's own BSON-scan / full-scan
        // strategies to minimise allocations.
        int count = 0;
        await foreach (var _ in FetchAsync(whereClause, int.MaxValue, ct).ConfigureAwait(false))
        {
            ct.ThrowIfCancellationRequested();
            count++;
        }
        return count;
    }

    /// <summary>
    /// Computes <c>Sum</c>, <c>Average</c>, <c>Min</c> or <c>Max</c> of <paramref name="selector"/> over
    /// the documents matching <paramref name="whereClause"/> without materialising them, with the
    /// result LINQ would compute over the entities. Returns <c>Handled = false</c> when the query
    /// must run the usual way.
    /// <para>
    /// Only for a property the mapper restores verbatim from a BSON field
    /// (<see cref="DocumentMapperBase{TId, T}.GetVerbatimFieldName"/>): the stored value, in the
    /// document or in an index key, is then the value of the materialised property. Ignored,
    /// computed and converted properties, and ones whose accessors have logic, are materialised.
    /// </para>
    /// <list type="number">
    ///   <item>An <c>int</c>/<c>long</c> property with a B-Tree index on exactly that property, and
    ///         no filter or one the same index covers exactly, is aggregated from the index keys
    ///         alone (<c>Min</c>/<c>Max</c> read one entry). Keys are in value order, so a
    ///         <c>Sum</c>/<c>Average</c> for which LINQ could overflow in one order but not in
    ///         another is not taken from them.</item>
    ///   <item>Otherwise, when no index serves the filter, the property is read from the raw BSON
    ///         of each document in primary-key order, the order a scan yields the entities in. A
    ///         document without the field, or holding a type the entity would not be read from
    ///         unchanged, ends the attempt so the query runs the usual way.</item>
    /// </list>
    /// </summary>
    /// <param name="selector">A plain property access, <c>x =&gt; x.Property</c>.</param>
    /// <param name="resultType">The result type of the LINQ operator.</param>
    [RequiresDynamicCode("Aggregate push-down uses index optimization and Expression.Compile() which require dynamic code generation.")]
    [RequiresUnreferencedCode("Aggregate push-down uses reflection to resolve members at runtime. Ensure all entity types are preserved.")]
    internal Task<(bool Handled, object? Value)> TryAggregateAsync(
        AggregateOperator op,
        LambdaExpression selector,
        LambdaExpression? whereClause,
        Type resultType,
        CancellationToken ct = default)
    {
        if (selector.Body is not MemberExpression { Member: System.Reflection.PropertyInfo property } member
            || member.Expression != selector.Parameters[0]
            || selector.ReturnType != property.PropertyType
            || ConverterRegistry.HasConverter(property.Name))
            return Task.FromResult<(bool, object?)>(default);

        var valueType = Nullable.GetUnderlyingType(property.PropertyType) ?? property.PropertyType;
        bool nullable = valueType != property.PropertyType;

        if (valueType == typeof(int)) return TryAggregateAsync<int>(op, property, nullable, whereClause, resultType, ct);
        if (valueType == typeof(long)) return TryAggregateAsync<long>(op, property, nullable, whereClause, resultType, ct);
        if (valueType == typeof(double)) return TryAggregateAsync<double>(op, property, nullable, whereClause, resultType, ct);
        if (valueType == typeof(float)) return TryAggregateAsync<float>(op, property, nullable, whereClause, resultType, ct);
        if (valueType == typeof(decimal)) return TryAggregateAsync<decimal>(op, property, nullable, whereClause, resultType, ct);
        return Task.FromResult<(bool, object?)>(default);
    }

    [RequiresDynamicCode("Aggregate push-down uses index optimization and Expression.Compile() which require dynamic code generation.")]
    [RequiresUnreferencedCode("Aggregate push-down uses reflection to resolve members at runtime. Ensure all entity types are preserved.")]
    private async Task<(bool Handled, object? Value)> TryAggregateAsync<TValue>(
        AggregateOperator op,
        System.Reflection.PropertyInfo property,
        bool nullable,
        LambdaExpression? whereClause,
        Type resultType,
        CancellationToken ct)
        where TValue : struct, IComparable<TValue>
    {
        if (LinqAggregate<TValue>.ResultType(op, nullable) != resultType)
            return default;

        // The field the mapper restores the property from unchanged. Without it, neither the raw
        // field nor an index key (computed from the property when the document was written) is
        // known to be the value the materialised entity returns.
        var fieldName = (_mapper as DocumentMapperBase<TId, T>)?.GetVerbatimFieldName(property.Name);
        if (fieldName == null)
            return default;

        var plan = whereClause == null ? null : Query.IndexOptimizer.TryOptimize<T>(whereClause, GetIndexes(), ConverterRegistry);

        // Index keys hold the exact int/long value. Not for the other types: floating-point sums
        // depend on the order of the values, decimal keys drop trailing zeros (1.50 → 1.5), and the
        // first of equal Min/Max values wins (-0.0 vs 0.0, 1.0 vs 1.00).
        if (typeof(TValue) == typeof(int) || typeof(TValue) == typeof(long))
        {
            var index = _indexManager.GetAllIndexes().FirstOrDefault(i =>
                i.Definition.Type == IndexType.BTree
                && !i.Definition.IsPrimary
                && !i.AwaitsMigration
                && i.Definition.PropertyPaths.Length == 1
                && i.Definition.PropertyPaths[0] == property.Name
                && KeysAreValuesOf(i.Definition, property, typeof(TValue)));

            if (index != null)
            {
                (bool Handled, object? Value) fromKeys = default;
                if (whereClause == null)
                {
                    fromKeys = AggregateIndexKeys<TValue>(op, nullable, index, null, null, true, true);
                }
                else if (plan != null
                    && plan.IndexName == index.Name
                    && !plan.HasResiduePredicate
                    && !plan.IsVectorSearch
                    && !plan.IsSpatialSearch
                    && plan.InValues == null
                    && plan.MinValue is null or TValue
                    && plan.MaxValue is null or TValue)
                {
                    // Keys carry no type tag, so a bound of another type would be compared bytewise
                    // against the int/long keys. The optimizer expresses bounds in the property's
                    // type (r.Count < 9.5 gives Count <= 9, #222); any other bound takes the path
                    // below, which post-filters the documents the index returns.
                    fromKeys = AggregateIndexKeys<TValue>(op, nullable, index, plan.MinValue, plan.MaxValue, plan.StartInclusive, plan.EndInclusive);
                }
                if (fromKeys.Handled)
                    return fromKeys;
                // Otherwise aggregate the values in the order LINQ sees them, below.
            }
        }

        // An index serves the filter: fetching the matching documents through it is cheaper than
        // scanning them all, and keeps the order the values are aggregated in unchanged.
        if (plan != null)
            return default;

        BsonReaderPredicate? predicate = null;
        if (whereClause != null)
        {
            predicate = BsonExpressionEvaluator.TryCompile<T>(whereClause, ConverterRegistry, _storage.GetKeyMap());
            if (predicate == null) return default;
        }

        return await AggregateRawFieldAsync<TValue>(op, nullable, fieldName, predicate, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Whether the keys of the index <paramref name="definition"/> are the values of
    /// <paramref name="property"/> itself (<c>x =&gt; x.Property</c>), encoded as
    /// <paramref name="valueType"/>: the user key is encoded from the boxed value the selector
    /// returns, so this fixes the key layout the index path decodes.
    /// </summary>
    private static bool KeysAreValuesOf(CollectionIndexDefinition<T> definition, System.Reflection.PropertyInfo property, Type valueType)
    {
        var body = definition.KeySelectorExpression.Body;
        while (body is UnaryExpression { NodeType: ExpressionType.Convert } convert && convert.Type == typeof(object))
            body = convert.Operand;

        return body is MemberExpression { Member: System.Reflection.PropertyInfo keyProperty } access
            && access.Expression == definition.KeySelectorExpression.Parameters[0]
            && keyProperty.Name == property.Name
            && (Nullable.GetUnderlyingType(access.Type) ?? access.Type) == valueType;
    }

    /// <summary>Aggregates the values of the index entries in the given range from their keys.</summary>
    private static (bool Handled, object? Value) AggregateIndexKeys<TValue>(
        AggregateOperator op,
        bool nullable,
        CollectionSecondaryIndex<TId, T> index,
        object? min,
        object? max,
        bool startInclusive,
        bool endInclusive)
        where TValue : struct, IComparable<TValue>
    {
        var aggregate = new LinqAggregate<TValue>(op, nullable, anyOrder: true);

        if (op == AggregateOperator.Max)
        {
            // Keys are [value][document id]: the last entry holds the largest value.
            var last = index.LastKey(min, max, startInclusive, endInclusive);
            if (last is { } key)
            {
                if (!IndexKeyValueVisitor<TValue>.TryDecode(key.Data, out var value)) return default;
                aggregate.Add(value);
            }
            return (true, aggregate.Result());
        }

        var visitor = new IndexKeyValueVisitor<TValue>(aggregate, stopAfterFirst: op == AggregateOperator.Min);
        index.ScanKeys(min, max, startInclusive, endInclusive, ref visitor);
        return visitor.Malformed || aggregate.DependsOnOrder ? default : (true, aggregate.Result());
    }

    /// <summary>
    /// Feeds the value prefix of each <c>[value][document id]</c> key of an <c>int</c> or
    /// <c>long</c> index to a <see cref="LinqAggregate{TValue}"/>.
    /// </summary>
    private struct IndexKeyValueVisitor<TValue> : BTreeIndex.IKeyVisitor
        where TValue : struct, IComparable<TValue>
    {
        private readonly LinqAggregate<TValue> _aggregate;
        private readonly bool _stopAfterFirst;

        public IndexKeyValueVisitor(LinqAggregate<TValue> aggregate, bool stopAfterFirst)
        {
            _aggregate = aggregate;
            _stopAfterFirst = stopAfterFirst;
            Malformed = false;
        }

        /// <summary>A key did not start with an encoded value of the expected type.</summary>
        public bool Malformed { get; private set; }

        public bool Visit(ReadOnlySpan<byte> key)
        {
            if (!TryDecode(key, out var value))
            {
                Malformed = true;
                return false;
            }
            _aggregate.Add(value);
            // Past an order-dependent sum the remaining keys cannot change the outcome.
            return !_stopAfterFirst && !_aggregate.DependsOnOrder;
        }

        /// <summary>
        /// Decodes the <see cref="IndexKey(int)"/> / <see cref="IndexKey(long)"/> prefix of a
        /// <c>[value][document id]</c> key. The index was checked to be keyed by a
        /// <typeparamref name="TValue"/> (<see cref="KeysAreValuesOf"/>); a key not laid out that way
        /// (no prefix byte, or no document id after the value) is reported as malformed rather than
        /// decoded.
        /// </summary>
        public static bool TryDecode(ReadOnlySpan<byte> key, out TValue value)
        {
            value = default;
            if (key.Length == 0 || key[0] != IndexKey.KeyPrefix) return false;

            if (typeof(TValue) == typeof(int))
            {
                if (key.Length <= 5) return false;
                value = (TValue)(object)(int)(BinaryPrimitives.ReadUInt32BigEndian(key.Slice(1)) ^ 0x8000_0000u);
                return true;
            }
            if (typeof(TValue) == typeof(long))
            {
                if (key.Length <= 9) return false;
                value = (TValue)(object)(long)(BinaryPrimitives.ReadUInt64BigEndian(key.Slice(1)) ^ 0x8000_0000_0000_0000UL);
                return true;
            }
            return false;
        }
    }

    /// <summary>
    /// Aggregates field <paramref name="fieldName"/> of every document matching
    /// <paramref name="predicate"/> from raw BSON, in primary-key order. Gives up (<c>Handled =
    /// false</c>) on a document without the field, with a BSON type other than the one the mapper
    /// writes for <typeparamref name="TValue"/> (or <c>null</c> for a nullable property), or that
    /// fails to evaluate, since materialising the entity could then yield a different value.
    /// </summary>
    private async Task<(bool Handled, object? Value)> AggregateRawFieldAsync<TValue>(
        AggregateOperator op,
        bool nullable,
        string fieldName,
        BsonReaderPredicate? predicate,
        CancellationToken ct)
        where TValue : struct, IComparable<TValue>
    {
        if (!_storage.GetKeyMap().TryGetValue(fieldName, out var fieldId))
            return default; // never written: every document lacks it

        var expectedType =
            typeof(TValue) == typeof(int) ? BsonType.Int32 :
            typeof(TValue) == typeof(long) ? BsonType.Int64 :
            typeof(TValue) == typeof(decimal) ? BsonType.Decimal128 :
            BsonType.Double; // double and float
        var keyMap = _storage.GetKeyReverseMap();
        var aggregate = new LinqAggregate<TValue>(op, nullable);

        // Adds the document's value if it matches; false to give up.
        bool Fold(ReadOnlySpan<byte> bson)
        {
            try
            {
                if (predicate != null && !predicate(new BsonSpanReader(bson, keyMap)))
                    return true;

                var reader = new BsonSpanReader(bson, keyMap);
                reader.ReadDocumentSize();
                var firstElement = reader.Position;
                if (!reader.TrySeekToField(fieldId, out var type))
                {
                    // No usable offset table entry: look for the field from the first element on.
                    reader.Seek(firstElement);
                    if (!SeekField(ref reader, fieldName, out type))
                        return false;
                }

                if (type == BsonType.Null)
                    return nullable;
                if (type != expectedType)
                    return false;

                aggregate.Add(ReadValue<TValue>(ref reader));
                return true;
            }
            catch
            {
                return false;
            }
        }

        // The scan yields only for a document that ends the attempt.
        await foreach (var _ in VisitRawDocumentsAsync<bool>(0UL, (ReadOnlySpan<byte> bson, out bool giveUp) => giveUp = !Fold(bson), ct).ConfigureAwait(false))
            return default;

        return (true, aggregate.Result());

        static bool SeekField(ref BsonSpanReader reader, string name, out BsonType type)
        {
            while (reader.Remaining > 1)
            {
                type = reader.ReadBsonType();
                if (type == BsonType.EndOfDocument) break;
                if (reader.ReadElementHeader() == name) return true;
                reader.SkipValue(type);
            }
            type = BsonType.EndOfDocument;
            return false;
        }

        static TV ReadValue<TV>(ref BsonSpanReader reader)
        {
            if (typeof(TV) == typeof(int)) return (TV)(object)reader.ReadInt32();
            if (typeof(TV) == typeof(long)) return (TV)(object)reader.ReadInt64();
            if (typeof(TV) == typeof(double)) return (TV)(object)reader.ReadDouble();
            if (typeof(TV) == typeof(float)) return (TV)(object)(float)reader.ReadDouble();
            return (TV)(object)reader.ReadDecimal128();
        }
    }

    /// <summary>
    /// Queries the collection using an expression tree predicate, enabling index optimisation.
    /// When the predicate references an indexed field the query engine performs a BTree lookup
    /// instead of a full collection scan.
    /// The returned <see cref="IBLiteQueryable{T}"/> preserves the expression tree so that
    /// terminal operators (<c>FirstOrDefaultAsync</c>, <c>ToListAsync</c>, etc.) can inject
    /// limits before materialisation.
    /// </summary>
    [RequiresDynamicCode("LINQ-style find operations use Expression.Compile() and index optimization which require dynamic code generation.")]
    [RequiresUnreferencedCode("LINQ-style find operations use reflection to resolve members at runtime. Ensure all entity types are preserved.")]
    public IAsyncEnumerable<T> FindAsync(
        System.Linq.Expressions.Expression<Func<T, bool>> predicate,
        CancellationToken ct = default)
        => FetchAsync(predicate, int.MaxValue, ct);

    /// <inheritdoc />
    [RequiresDynamicCode("LINQ-style find operations use Expression.Compile() and index optimization which require dynamic code generation.")]
    [RequiresUnreferencedCode("LINQ-style find operations use reflection to resolve members at runtime. Ensure all entity types are preserved.")]
    public IAsyncEnumerable<T> FindAsync(
        System.Linq.Expressions.Expression<Func<T, bool>> predicate,
        ITransaction? transaction,
        CancellationToken ct = default)
        => FetchAsync(predicate, int.MaxValue, transaction, ct);

    /// <summary>
    /// Returns the first document matching <paramref name="predicate"/>, or <c>null</c> if none.
    /// Stops reading from the storage engine as soon as one document is found (fetchLimit = 1).
    /// </summary>
    [RequiresDynamicCode("LINQ-style find operations use Expression.Compile() and index optimization which require dynamic code generation.")]
    [RequiresUnreferencedCode("LINQ-style find operations use reflection to resolve members at runtime. Ensure all entity types are preserved.")]
    public Task<T?> FindOneAsync(
        System.Linq.Expressions.Expression<Func<T, bool>> predicate,
        CancellationToken ct = default)
        => FindOneAsync(predicate, null, ct);

    /// <inheritdoc />
    [RequiresDynamicCode("LINQ-style find operations use Expression.Compile() and index optimization which require dynamic code generation.")]
    [RequiresUnreferencedCode("LINQ-style find operations use reflection to resolve members at runtime. Ensure all entity types are preserved.")]
    public async Task<T?> FindOneAsync(
        System.Linq.Expressions.Expression<Func<T, bool>> predicate,
        ITransaction? transaction,
        CancellationToken ct = default)
    {
        var sw = _storage.MetricsDispatcher != null ? ValueStopwatch.StartNew() : default;
        bool success = false;
        try
        {
            // Fast path: equality query on an indexed field.
            // Bypasses FetchAsync / QueryIndexAsync / page-cache Dictionary entirely.
            // Path: IndexOptimizer → CollectionSecondaryIndex.Seek (TryFindFirst) → FindByLocationAsync.
            var indexOpt = Query.IndexOptimizer.TryOptimize<T>(predicate, GetIndexes(), ConverterRegistry);
            if (indexOpt != null && !indexOpt.IsRange && !indexOpt.IsVectorSearch && !indexOpt.IsSpatialSearch
                && !indexOpt.IsFullTextSearch && indexOpt.MinValue != null)
            {
                var index = _indexManager.GetIndex(indexOpt.IndexName);
                if (index != null)
                {
                    var location = index.Seek(indexOpt.MinValue, transaction);
                    if (location == null) return default;
                    var result = await FindByLocationAsync(location.Value, transaction?.TransactionId ?? 0UL, ct).ConfigureAwait(false);
                    success = result != null;
                    return result;
                }
            }

            // General path: range / vector / spatial / no index.
            await foreach (var item in FetchAsync(predicate, 1, transaction, ct).ConfigureAwait(false))
            {
                success = true;
                return item;
            }
            return default;
        }
        finally
        {
            if (sw.IsActive)
                _storage.MetricsDispatcher?.Publish(new MetricEvent
                {
                    Timestamp      = sw.StartTimestamp,
                    Type           = MetricEventType.CollectionQuery,
                    ElapsedMicros  = sw.GetElapsedMicros(),
                    CollectionName = _collectionName,
                    Success        = success,
                });
        }
    }

    /// <summary>
    /// Core data-fetching primitive used by both <see cref="FindAsync"/> and
    /// <see cref="BLite.Core.Query.BTreeQueryProvider{TId,T}"/>.
    /// Selects the cheapest access strategy in order:
    /// <list type="number">
    ///   <item>BTree index scan (narrows candidates to the index range) + in-memory WHERE filter</item>
    ///   <item>BSON-level predicate scan (compiled once, no full deserialization per-document)</item>
    ///   <item>Full collection scan + in-memory predicate filter</item>
    /// </list>
    /// All three strategies guarantee the returned stream is fully filtered: callers
    /// never need to re-apply <paramref name="whereClause"/> after consuming this enumerable.
    /// </summary>
    /// <param name="whereClause">
    /// Optional filter.  Must be an <c>Expression&lt;Func&lt;T, bool&gt;&gt;</c> at runtime.
    /// Pass <c>null</c> to enumerate all documents.
    /// </param>
    /// <param name="fetchLimit">
    /// Maximum number of documents to yield.  Pass <see cref="int.MaxValue"/> for no limit.
    /// </param>
    [RequiresDynamicCode("LINQ-style fetch operations use Expression.Compile() and index optimization which require dynamic code generation.")]
    [RequiresUnreferencedCode("LINQ-style fetch operations use reflection to resolve members at runtime. Ensure all entity types are preserved.")]
    internal IAsyncEnumerable<T> FetchAsync(
        System.Linq.Expressions.LambdaExpression? whereClause,
        int fetchLimit,
        CancellationToken ct = default)
        => FetchAsync(whereClause, fetchLimit, null, ct);

    [RequiresDynamicCode("LINQ-style fetch operations use Expression.Compile() and index optimization which require dynamic code generation.")]
    [RequiresUnreferencedCode("LINQ-style fetch operations use reflection to resolve members at runtime. Ensure all entity types are preserved.")]
    internal async IAsyncEnumerable<T> FetchAsync(
        System.Linq.Expressions.LambdaExpression? whereClause,
        int fetchLimit,
        ITransaction? transaction,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        int yielded = 0;

        if (whereClause != null)
        {
            // Lazy compile: Expression.Compile() is expensive (~1 ms) — pay it at most once
            // per FetchAsync call, only if we actually need the compiled delegate.
            Func<T, bool>? compiledWhere = null;
            Func<T, bool> GetCompiled() =>
                compiledWhere ??= ((System.Linq.Expressions.Expression<Func<T, bool>>)whereClause).Compile();

            // ── Strategy 1: BTree index ───────────────────────────────────────
            // FilterCompleteness.Exact      → index range == full WHERE result; no post-filter.
            // FilterCompleteness.StrictBoundary / .PartialAnd
            //   → index only narrows candidates; reuse the lazily-compiled Func<T,bool> as post-filter.
            var indexOpt = Query.IndexOptimizer.TryOptimize<T>(whereClause, GetIndexes(), ConverterRegistry);
            if (indexOpt != null)
            {
                if (indexOpt.IsVectorSearch)
                {
                    // The index satisfied the VectorSearch term; the post-filter checks the rest.
                    // Compiled lazily, like GetCompiled(), only when a candidate needs it.
                    bool exact = indexOpt.FilterCompleteness == Query.IndexOptimizer.FilterCompleteness.Exact;
                    Func<T, bool>? residual = null;
                    await foreach (var item in VectorSearchAsync(indexOpt.IndexName, indexOpt.VectorQuery!, indexOpt.K, ct: ct))
                    {
                        if (!exact && !(residual ??= ((System.Linq.Expressions.Expression<Func<T, bool>>)Query.IndexOptimizer.WithoutCall(whereClause, indexOpt.VectorSearchCall!)).Compile())(item))
                            continue;
                        yield return item;
                        if (++yielded >= fetchLimit) yield break;
                    }
                }
                else if (indexOpt.IsFullTextSearch)
                {
                    // Every hit is re-checked with the full predicate: a posting left behind by an
                    // analyzer change must not surface the document that now holds its location.
                    var ftsIndex = _indexManager.GetIndex(indexOpt.IndexName)!;
                    foreach (var location in ftsIndex.FullTextMatch(indexOpt.FullTextQuery!, transaction))
                    {
                        var item = await FindByLocationAsync(location, transaction?.TransactionId ?? 0UL, ct);
                        if (item != null && GetCompiled()(item)) { yield return item; if (++yielded >= fetchLimit) yield break; }
                    }
                }
                else if (indexOpt.IsSpatialSearch)
                {
                    var spatialSeq = indexOpt.SpatialType == Query.IndexOptimizer.SpatialQueryType.Near
                        ? NearAsync(indexOpt.IndexName, indexOpt.SpatialPoint, indexOpt.RadiusKm, ct)
                        : WithinAsync(indexOpt.IndexName, indexOpt.SpatialMin, indexOpt.SpatialMax, ct);
                    await foreach (var item in spatialSeq)
                        if (indexOpt.FilterCompleteness == Query.IndexOptimizer.FilterCompleteness.Exact || GetCompiled()(item)) { yield return item; if (++yielded >= fetchLimit) yield break; }
                }
                else
                {
                    if (indexOpt.InValues != null)
                    {
                        var seen = new HashSet<object?>(s_inProbeKeyComparer);
                        foreach (var key in indexOpt.InValues)
                        {
                            if (!seen.Add(key)) continue;
                            await foreach (var item in QueryIndexAsync(indexOpt.IndexName, key, key, true, 0, int.MaxValue, transaction, ct))
                                if (indexOpt.FilterCompleteness == Query.IndexOptimizer.FilterCompleteness.Exact || GetCompiled()(item)) { yield return item; if (++yielded >= fetchLimit) yield break; }
                        }
                    }
                    else
                    {
                        await foreach (var item in QueryIndexAsync(indexOpt.IndexName, indexOpt.MinValue, indexOpt.MaxValue, true, 0, int.MaxValue, transaction, ct))
                            if (indexOpt.FilterCompleteness == Query.IndexOptimizer.FilterCompleteness.Exact || GetCompiled()(item)) { yield return item; if (++yielded >= fetchLimit) yield break; }
                    }
                }
                yield break;
            }

            // ── Strategy 2: BSON-level predicate scan ─────────────────────────
            // Filters at raw-BSON level before deserializing — no compiled Func<T,bool> needed.
            if (BsonExpressionEvaluator.TryCompile<T>(whereClause, ConverterRegistry, _storage.GetKeyMap()) is { } bsonPred)
            {
                await foreach (var item in ScanAsync(bsonPred, transaction, ct))
                {
                    yield return item;
                    if (++yielded >= fetchLimit) yield break;
                }
                yield break;
            }

            // ── Strategy 3: full scan + in-memory filter ──────────────────────
            // Reuses compiledWhere if Strategy 1 already triggered it; compiles otherwise.
            await foreach (var item in FindAllAsync(transaction, ct))
                if (GetCompiled()(item)) { yield return item; if (++yielded >= fetchLimit) yield break; }
        }
        else
        {
            // ── No WHERE: plain full scan with optional limit ─────────────────
            await foreach (var item in FindAllAsync(transaction, ct))
            {
                yield return item;
                if (++yielded >= fetchLimit) yield break;
            }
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

    private static readonly IEqualityComparer<object?> s_inProbeKeyComparer = new InProbeKeyComparer();

    private sealed class InProbeKeyComparer : IEqualityComparer<object?>
    {
        bool IEqualityComparer<object?>.Equals(object? x, object? y)
        {
            if (ReferenceEquals(x, y)) return true;
            if (x is null || y is null) return false;
            if (x is byte[] xb && y is byte[] yb) return xb.AsSpan().SequenceEqual(yb);
            return x.Equals(y);
        }

        int IEqualityComparer<object?>.GetHashCode(object? obj)
        {
            if (obj is null) return 0;
            if (obj is byte[] bytes)
            {
                var hc = new HashCode();
                foreach (var b in bytes) hc.Add(b);
                return hc.ToHashCode();
            }
            return obj.GetHashCode();
        }
    }

    #endregion

    /// <summary>
    /// Serializes an entity with adaptive buffer sizing (Stepped Retry).
    /// Strategies:
    /// 1. 64KB (Covers 99% of docs, small overhead)
    /// 2. 2MB (Covers large docs)
    /// 3. 16MB (Max limit)
    /// </summary>
    private int SerializeWithRetry(T entity, out byte[] rentedBuffer)
    {
        // Cache once — avoids repeated volatile reads of the FrozenDictionary snapshot inside the loop.
        var keyMap = _storage.GetFrozenKeyMap();

        // Stored as compiler-constant data segment — no heap allocation.
        ReadOnlySpan<int> steps = [65536, 524288, 2097152, 16777216]; // 64KB, 512KB, 2MB, 16MB

        int minSize = _lastSerializedSize;

        foreach (var size in steps)
        {
            int bufSize = size < _storage.PageSize ? _storage.PageSize : size;

            // Skip steps that are smaller than the last known serialized size.
            // This avoids predictable failures and the associated exception overhead.
            if (bufSize < minSize) continue;

            var buffer = ArrayPool<byte>.Shared.Rent(bufSize);
            try
            {
                int bytesWritten = _mapper.Serialize(entity, new BsonSpanWriter(buffer, keyMap));

                // Inject schema version if available
                if (CurrentSchemaVersion != null)
                {
                    if (bytesWritten + 8 > buffer.Length)
                    {
                        throw new IndexOutOfRangeException("Not enough space for version field");
                    }
                    AppendVersionField(buffer, ref bytesWritten);
                }

                // Update warm-start hint: last size + 25% margin so the next document of
                // similar size starts at the right step without needing a retry.
                _lastSerializedSize = Math.Max(_lastSerializedSize, bytesWritten + (bytesWritten >> 2));

                rentedBuffer = buffer;
                return bytesWritten;
            }
            catch (Exception ex) when (ex is ArgumentException || ex is IndexOutOfRangeException || ex is ArgumentOutOfRangeException)
            {
                ArrayPool<byte>.Shared.Return(buffer);
                // Continue to next step
            }
            catch
            {
                ArrayPool<byte>.Shared.Return(buffer);
                throw;
            }
        }

        rentedBuffer = null!; // specific compiler satisfaction, though we throw
        throw new BLiteValidationException($"Document too large. Maximum size allowed is 16MB.");
    }

    /// <summary>
    /// Appends a version field to the specified BSON buffer if a current schema version is set.
    /// </summary>
    /// <remarks>The version field is only appended if a current schema version is available. The method
    /// updates the BSON document's size and ensures the buffer remains in a valid BSON format.</remarks>
    /// <param name="buffer">The byte array buffer to which the version field is appended. Must be large enough to accommodate the additional
    /// bytes.</param>
    /// <param name="bytesWritten">A reference to the number of bytes written to the buffer. Updated to reflect the new total after the version
    /// field is appended.</param>
    private void AppendVersionField(byte[] buffer, ref int bytesWritten)
    {
        if (CurrentSchemaVersion == null) return;

        int version = CurrentSchemaVersion.Value.Version;

        // BSON element for _v (Int32) with Compressed Key:
        // Type (1 byte: 0x10)
        // Key ID (2 bytes, little-endian)
        // Value (4 bytes: int32)
        // Total = 7 bytes

        int pos = bytesWritten - 1; // Position of old 0x00 terminator
        buffer[pos++] = 0x10; // Int32

        ushort versionKeyId = _storage.GetOrAddDictionaryEntry("_v");
        BinaryPrimitives.WriteUInt16LittleEndian(buffer.AsSpan(pos, 2), versionKeyId);
        pos += 2;

        BinaryPrimitives.WriteInt32LittleEndian(buffer.AsSpan(pos, 4), version);
        pos += 4;

        buffer[pos++] = 0x00; // new document terminator

        bytesWritten = pos;

        // UpdateAsync total size (first 4 bytes)
        BinaryPrimitives.WriteInt32LittleEndian(buffer.AsSpan(0, 4), bytesWritten);
    }

    /// <summary>
    /// Asynchronously performs a vector similarity search on the specified index and returns up to
    /// the top-k matching documents.
    /// </summary>
    /// <param name="indexName">The name of the index to search</param>
    /// <param name="query">The query vector</param>
    /// <param name="k">Maximum number of nearest neighbors to return</param>
    /// <param name="efSearch">Size of the dynamic candidate list during search</param>
    /// <param name="ct">Cancellation token</param>
    /// <returns>Async enumerable of matching documents</returns>
    public async IAsyncEnumerable<T> VectorSearchAsync(
        string indexName,
        float[] query,
        int k,
        int efSearch = 100,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        var index = _indexManager.GetReadableIndex(indexName);
        if (index == null)
            throw new ArgumentException($"Index '{indexName}' not found.", nameof(indexName));

        foreach (var result in index.VectorSearch(query, k, efSearch, null))
        {
            ct.ThrowIfCancellationRequested();
            var doc = await FindByLocationAsync(result.Location, 0UL, ct);
            if (doc != null) yield return doc;
        }
    }

    /// <summary>
    /// Returns the <paramref name="k"/> documents that best match <paramref name="query"/> in a
    /// full-text index, best first, each with its BM25 relevance score.
    /// </summary>
    /// <param name="indexName">The name of the full-text index to search.</param>
    /// <param name="query">The terms to look for, analyzed like the indexed text.</param>
    /// <param name="k">Maximum number of documents to return.</param>
    /// <param name="matchAllTerms">
    /// <c>true</c> (the default) to return only documents containing every query term;
    /// <c>false</c> to return documents containing any of them, ranked by relevance.
    /// </param>
    /// <param name="ct">Cancellation token.</param>
    public async IAsyncEnumerable<FullTextSearchResult<T>> FullTextSearchAsync(
        string indexName,
        string query,
        int k,
        bool matchAllTerms = true,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        var index = _indexManager.GetReadableIndex(indexName);
        if (index == null)
            throw new ArgumentException($"Index '{indexName}' not found.", nameof(indexName));

        // Hits are re-checked against the document, so a stale posting can never surface another
        // document; candidates past the first k are taken until k hits survive the re-check.
        int returned = 0;
        foreach (var (location, score) in index.FullTextSearchExpanding(query, k, matchAllTerms))
        {
            ct.ThrowIfCancellationRequested();
            var doc = await FindByLocationAsync(location, 0UL, ct);
            if (doc == null || !index.FullTextContains(doc, query, matchAllTerms)) continue;

            yield return new FullTextSearchResult<T>(doc, score);
            if (++returned == k) yield break;
        }
    }

    /// <summary>
    /// Asynchronously finds all documents located within a specified radius of a geographic center
    /// point using a spatial index.
    /// </summary>
    /// <param name="indexName">The name of the spatial index to use for the search</param>
    /// <param name="center">Latitude and longitude of the center point</param>
    /// <param name="radiusKm">The search radius in kilometers</param>
    /// <param name="ct">Cancellation token</param>
    /// <returns>Async enumerable of matching documents</returns>
    public async IAsyncEnumerable<T> NearAsync(
        string indexName,
        (double Latitude, double Longitude) center,
        double radiusKm,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        var index = _indexManager.GetReadableIndex(indexName);
        if (index == null)
            throw new ArgumentException($"Index '{indexName}' not found.", nameof(indexName));

        foreach (var loc in index.Near(center, radiusKm, null))
        {
            ct.ThrowIfCancellationRequested();
            var doc = await FindByLocationAsync(loc, 0UL, ct);
            if (doc != null) yield return doc;
        }
    }

    /// <summary>
    /// Asynchronously returns all documents within the specified rectangular geographic area from
    /// the given spatial index.
    /// </summary>
    /// <param name="indexName">The name of the spatial index to search within</param>
    /// <param name="min">Minimum latitude and longitude coordinates</param>
    /// <param name="max">Maximum latitude and longitude coordinates</param>
    /// <param name="ct">Cancellation token</param>
    /// <returns>Async enumerable of matching documents</returns>
    public async IAsyncEnumerable<T> WithinAsync(
        string indexName,
        (double Latitude, double Longitude) min,
        (double Latitude, double Longitude) max,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        var index = _indexManager.GetReadableIndex(indexName);
        if (index == null)
            throw new ArgumentException($"Index '{indexName}' not found.", nameof(indexName));

        foreach (var loc in index.Within(min, max, null))
        {
            ct.ThrowIfCancellationRequested();
            var doc = await FindByLocationAsync(loc, 0UL, ct);
            if (doc != null) yield return doc;
        }
    }

    /// <summary>
    /// Subscribes to a change stream that notifies observers of changes to the collection.
    /// </summary>
    /// <remarks>
    /// The returned observable emits events as changes are detected in the collection.
    /// When <see cref="WatchOptions.CapturePayload"/> is <see langword="true"/>, personal-data
    /// fields (annotated with <c>[PersonalData]</c> or registered via <c>HasPersonalData</c>)
    /// are masked by default (<c>RevealPersonalData</c> defaults to <see langword="false"/>).
    /// </remarks>
    /// <param name="options">
    /// Controls payload capture and GDPR masking behaviour. Pass <see langword="null"/> (or
    /// omit the argument) to use the default — no payload, GDPR-safe masking if payload is
    /// later enabled.
    /// </param>
    /// <returns>An observable sequence of change stream events for the collection.</returns>
    /// <exception cref="InvalidOperationException">Thrown if CDC is not initialized for the storage.</exception>
    [System.Diagnostics.CodeAnalysis.RequiresUnreferencedCode(
        "Watch resolves personal-data fields via PersonalDataResolver which uses reflection.")]
    public IObservable<ChangeStreamEvent<TId, T>> Watch(WatchOptions? options = null)
    {
        if (_storage.Cdc == null) throw new InvalidOperationException("CDC is not initialized.");

        var opts = options ?? new WatchOptions();

        // Defensively copy the field lists so that mutations to the caller's collection
        // after Watch() returns do not affect the registered masking policy.
        // Only copy when the lists are non-empty (ExcludeFields) or non-null and non-empty
        // (IncludeOnlyFields) to avoid unnecessary allocation for the common case.
        var needsCopy = opts.ExcludeFields.Count > 0 || (opts.IncludeOnlyFields?.Count ?? 0) > 0;
        var safeOpts = needsCopy
            ? new WatchOptions
            {
                CapturePayload = opts.CapturePayload,
                RevealPersonalData = opts.RevealPersonalData,
                PersonalDataMaskValue = opts.PersonalDataMaskValue,
                ExcludeFields = opts.ExcludeFields.Count > 0
                    ? Array.AsReadOnly(opts.ExcludeFields.ToArray())
                    : Array.Empty<string>(),
                IncludeOnlyFields = opts.IncludeOnlyFields?.Count > 0
                    ? Array.AsReadOnly(opts.IncludeOnlyFields.ToArray())
                    : null
            }
            : opts;

        // Resolve personal-data fields once at Watch() time and cache on the observable
        // so the dispatch path is O(personalFields) per event, not O(types) per event.
        // Skip the reflection work entirely when CapturePayload is false — the field list
        // is irrelevant for metadata-only events.
        var personalDataFields = safeOpts.CapturePayload
            ? BLite.Core.GDPR.PersonalDataResolver.Resolve(typeof(T))
            : Array.Empty<BLite.Core.GDPR.PersonalDataField>();

        return new ChangeStreamObservable<TId, T>(
            _storage.Cdc,
            _collectionName,
            safeOpts,
            _mapper,
            _storage.GetKeyReverseMap(),
            _storage.GetFrozenKeyMap(),
            personalDataFields);
    }

    /// <summary>
    /// Subscribes to a change stream that notifies observers of changes to the collection.
    /// </summary>
    /// <param name="capturePayload">
    /// When <see langword="true"/>, each event includes the full BSON payload of the changed
    /// document (after applying GDPR masking rules). When <see langword="false"/> (default),
    /// only metadata is included.
    /// </param>
    /// <returns>An observable sequence of change stream events for the collection.</returns>
    /// <exception cref="InvalidOperationException">Thrown if CDC is not initialized for the storage.</exception>
    [System.Diagnostics.CodeAnalysis.RequiresUnreferencedCode(
        "Watch resolves personal-data fields via PersonalDataResolver which uses reflection.")]
    public IObservable<ChangeStreamEvent<TId, T>> Watch(bool capturePayload)
        => Watch(new WatchOptions { CapturePayload = capturePayload });

    private Task NotifyCdc(OperationType type, TId id, ITransaction transaction, ReadOnlyMemory<byte> docData = default)
    {
        if (_storage.Cdc == null) return Task.CompletedTask;

        // Early exit if no watchers for this collection - avoid allocations
        if (!_storage.Cdc.HasAnyWatchers(_collectionName)) return Task.CompletedTask;

        ReadOnlyMemory<byte>? payload = null;
        if (!docData.IsEmpty && _storage.Cdc.HasPayloadWatchers(_collectionName))
        {
            payload = docData.ToArray();
        }

        var idBytes = _mapper.ToIndexKey(id).Data.ToArray();

        if (transaction is Transaction t)
        {
            t.AddChange(new InternalChangeEvent
            {
                Timestamp = DateTime.UtcNow.Ticks,
                TransactionId = transaction.TransactionId,
                CollectionName = _collectionName,
                Type = type,
                IdBytes = idBytes,
                PayloadBytes = payload
            });
        }

        return Task.CompletedTask;
    }

    /// <summary>
    /// Releases all resources used by the current instance of the class.
    /// </summary>
    /// <remarks>Call this method when you are finished using the object to free unmanaged resources
    /// immediately. After calling Dispose, the object should not be used.</remarks>
    public void Dispose()
    {
        _retentionTimer?.Dispose();
        _retentionTimer = null;
        _indexManager.Dispose();
        GC.SuppressFinalize(this);
    }

    public ValueTask<TId> InsertAsync(T entity, CancellationToken ct = default)
    {
        return InsertAsync(entity, null, ct);
    }

    public ValueTask<List<TId>> InsertBulkAsync(IEnumerable<T> entities, CancellationToken ct = default)
    {
        return InsertBulkAsync(entities, null, ct);
    }

    public ValueTask<bool> UpdateAsync(T entity, CancellationToken ct = default)
    {
        return UpdateAsync(entity, null, ct);
    }

    public ValueTask<int> UpdateBulkAsync(IEnumerable<T> entities, CancellationToken ct = default)
    {
        return UpdateBulkAsync(entities, null, ct);
    }

    public ValueTask<bool> DeleteAsync(TId id, CancellationToken ct = default)
    {
        return DeleteAsync(id, null, ct);
    }

    public ValueTask<int> DeleteBulkAsync(IEnumerable<TId> ids, CancellationToken ct = default)
    {
        return DeleteBulkAsync(ids, null, ct);
    }
}
