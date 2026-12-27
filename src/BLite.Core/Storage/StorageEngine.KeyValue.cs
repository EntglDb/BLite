using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Text;

namespace BLite.Core.Storage;

/// <summary>
/// In-memory location pointer for a KV entry.
/// 6 bytes: fits in one CPU register on 64-bit.
/// </summary>
internal readonly record struct KvEntryLocation(uint PageId, ushort SlotIndex);

/// <summary>A single operation inside a <see cref="KeyValue.KvBatch"/>.</summary>
internal readonly record struct KvBatchEntry(string Key, byte[]? Value, long ExpiryTicks);

public sealed partial class StorageEngine
{
    // ── KV state ──────────────────────────────────────────────────────────────

    // Hash index:  UTF-8 key string → page+slot location.
    // Populated at open-time by warm-up scan; kept in sync on every mutation.
    // Read without a lock, changed under _kvWriteLock. Compaction moves the entries, so it
    // builds a new index and replaces this one.
    private volatile ConcurrentDictionary<string, KvEntryLocation> _kvIndex =
        new(StringComparer.Ordinal);

    /// <summary>Ordered list of KV data page IDs (newest page at the end).</summary>
    private readonly List<uint> _kvPageIds = [];

    /// <summary>
    /// Serialises every write to the KV pages. A write reads the page, changes it and writes it
    /// back, so two of them on the same page would lose one.
    /// </summary>
    private readonly object _kvWriteLock = new();

    /// <summary>First directory page for KV (0 = not yet initialised).</summary>
    private uint _kvRootPageId;

    /// <summary>Last page of the directory chain, where new data pages are listed.</summary>
    private uint _kvLastDirectoryPageId;

    // ── Initialisation ────────────────────────────────────────────────────────

    /// <summary>
    /// Called by the StorageEngine constructor after InitializeDictionary().
    /// Reads the KV root from page-0 header and warm-starts the in-memory index.
    /// </summary>
    internal void InitializeKv()
    {
        var buf = new byte[PageSize];
        ReadPage(0, null, buf);
        var header    = PageHeader.ReadFrom(buf);
        _kvRootPageId = header.KvRootPageId;

        if (_kvRootPageId == 0)
            return; // No KV data yet — lazy init on first write

        var directoryPages = ReadKvDirectory(out var mayHaveUnlistedPages);
        var expiredKeys    = new HashSet<string>(StringComparer.Ordinal);
        _kvIndex = WarmUpKvIndex(expiredKeys);

        if (mayHaveUnlistedPages)
            RecoverUnlistedKvPages(directoryPages, expiredKeys);
    }

    /// <summary>
    /// Reads the IDs of the data pages from the chain of directory pages, and returns the IDs of
    /// the directory pages. <paramref name="mayHaveUnlistedPages"/> is set when the only directory
    /// page is full: releases up to 5.4 had no chain, and dropped the pages that did not fit (#361).
    /// </summary>
    private HashSet<uint> ReadKvDirectory(out bool mayHaveUnlistedPages)
    {
        var directoryPages = new HashSet<uint>();
        var dirBuf         = new byte[PageSize];
        ReadOnlySpan<byte> dirView = dirBuf;

        for (var pageId = _kvRootPageId; pageId != 0 && directoryPages.Add(pageId); pageId = KvPage.GetNextPageId(dirView))
        {
            ReadPage(pageId, null, dirBuf);
            _kvLastDirectoryPageId = pageId;

            var count = KvPage.GetEntryCount(dirView);
            for (int d = 0; d < count; d++)
            {
                var slot = KvPage.SlotAt(dirView, d);
                if (KvPage.IsDeleted(slot)) continue;
                var pageIdBytes = KvPage.GetValueSpan(dirView, slot);
                if (pageIdBytes.Length < 4) continue;
                _kvPageIds.Add(System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(pageIdBytes));
            }
        }

        mayHaveUnlistedPages = directoryPages.Count == 1 && KvPage.IsDirectoryFull(dirView);
        return directoryPages;
    }

    /// <summary>Indexes the live entries of every data page. Keys whose entry has expired go to
    /// <paramref name="expiredKeys"/>.</summary>
    private ConcurrentDictionary<string, KvEntryLocation> WarmUpKvIndex(HashSet<string>? expiredKeys = null)
    {
        var index   = new ConcurrentDictionary<string, KvEntryLocation>(StringComparer.Ordinal);
        var dataBuf = new byte[PageSize];
        long now    = DateTime.UtcNow.Ticks;
        foreach (var pageId in _kvPageIds)
        {
            ReadPage(pageId, null, dataBuf);
            ReadOnlySpan<byte> dataView = dataBuf;
            var count = KvPage.GetEntryCount(dataView);
            for (ushort s = 0; s < count; s++)
            {
                var slot = KvPage.SlotAt(dataView, s);
                if (KvPage.IsDeleted(slot)) continue;
                var key = Encoding.UTF8.GetString(KvPage.GetKeySpan(dataView, slot));
                if (KvPage.IsExpired(dataView, slot, now))
                    expiredKeys?.Add(key);
                else
                    index[key] = new KvEntryLocation(pageId, s);
            }
        }
        return index;
    }

    /// <summary>
    /// Finds the data pages that releases up to 5.4 could not list in a full directory (#361),
    /// indexes them and lists them in new directory pages. It reads the header of every page of the
    /// file, once: afterwards the directory has a second page, even if nothing was found. A database
    /// opened read-only gets the keys in memory only, at every open.
    /// <para>
    /// A key can be in several pages, because a key that was lost could be set again. A listed page
    /// has the newer entry: with the old one known, setting the key would have deleted it. Among
    /// the pages found here, the one with the higher ID was allocated later, unless it is a reused
    /// free page. The older entries are deleted. An expired entry counts as well, or the older
    /// value would come back.
    /// </para>
    /// </summary>
    private void RecoverUnlistedKvPages(HashSet<uint> directoryPages, HashSet<string> expiredKeys)
    {
        var listed = new HashSet<uint>(_kvPageIds);
        var found  = new List<uint>();
        var buf    = new byte[PageSize];
        ReadOnlySpan<byte> view = buf;

        for (uint pageId = 1; pageId < PageCount; pageId++)
        {
            if (listed.Contains(pageId) || directoryPages.Contains(pageId)) continue;

            // An encrypted file can hold pages that were never written, and these do not decrypt.
            try { ReadPageHeader(pageId, null, buf.AsSpan(0, 32)); }
            catch (System.Security.Cryptography.CryptographicException) { continue; }

            var header = PageHeader.ReadFrom(view);
            if (header.PageType != PageType.KeyValue || header.PageId != pageId) continue;

            // A directory page that never got into the chain is not a data page.
            ReadPage(pageId, null, buf);
            if (KvPage.IsWellFormed(view) && !KvPage.IsDirectory(view))
                found.Add(pageId);
        }

        long now = DateTime.UtcNow.Ticks;
        for (int i = found.Count - 1; i >= 0; i--)
        {
            var pageId = found[i];
            ReadPage(pageId, null, buf);
            var count   = KvPage.GetEntryCount(view);
            var changed = false;
            for (ushort s = 0; s < count; s++)
            {
                var slot = KvPage.SlotAt(view, s);
                if (KvPage.IsDeleted(slot)) continue;
                var key = Encoding.UTF8.GetString(KvPage.GetKeySpan(view, slot));
                if (_kvIndex.ContainsKey(key) || expiredKeys.Contains(key))
                {
                    KvPage.SoftDelete(buf, s);
                    changed = true;
                }
                else if (KvPage.IsExpired(view, slot, now))
                    expiredKeys.Add(key);
                else
                    _kvIndex[key] = new KvEntryLocation(pageId, s);
            }
            if (changed && !IsReadOnly)
                WritePageImmediate(pageId, buf);
        }
        _kvPageIds.AddRange(found);

        if (!IsReadOnly)
            AppendKvDirectoryPages(found);
    }

    /// <summary>
    /// Lists data pages in new directory pages, at least one. The chain is linked to the existing
    /// directory last, so that a process that dies before then starts the recovery again.
    /// </summary>
    private void AppendKvDirectoryPages(List<uint> dataPageIds)
    {
        var firstId = AllocatePage();
        var pageId  = firstId;
        var buf     = new byte[PageSize];
        KvPage.Initialize(buf, pageId);

        foreach (var dataPageId in dataPageIds)
        {
            if (KvPage.TryAddDirectoryEntry(buf, dataPageId)) continue;

            var nextId = AllocatePage();
            KvPage.SetNextPageId(buf, nextId);
            WritePageImmediate(pageId, buf);

            pageId = nextId;
            KvPage.Initialize(buf, pageId);
            KvPage.TryAddDirectoryEntry(buf, dataPageId);
        }
        WritePageImmediate(pageId, buf);

        ReadPage(_kvLastDirectoryPageId, null, buf);
        KvPage.SetNextPageId(buf, firstId);
        WritePageImmediate(_kvLastDirectoryPageId, buf);
        _kvLastDirectoryPageId = pageId;
    }

    // ── Public KV primitives ─────────────────────────────────────────────────

    /// <summary>
    /// Retrieves the value stored for <paramref name="key"/>, or <c>null</c> if not found / expired.
    /// </summary>
    internal byte[]? KvGet(string key) => KvGetWithExpiry(key).Value;

    /// <summary>
    /// Retrieves both the value and the raw expiry timestamp (UTC ticks) for
    /// <paramref name="key"/>. Returns <c>(null, 0)</c> if the key is absent or has expired.
    /// A returned <c>ExpiryTicks</c> of <c>0</c> means the entry has no expiry.
    /// </summary>
    internal (byte[]? Value, long ExpiryTicks) KvGetWithExpiry(string key)
    {
        byte[]? buf = null;
        if (!TryReadKvEntry(key, ref buf, out var slotIndex)) return (null, 0);

        ReadOnlySpan<byte> view = buf;
        var slot = KvPage.SlotAt(view, slotIndex);
        return (KvPage.GetValueSpan(view, slot).ToArray(), KvPage.GetExpiryTicks(view, slot));
    }

    /// <summary>
    /// Reads the page that holds the entry of <paramref name="key"/> into <paramref name="page"/>,
    /// allocated if null and the key is known. Returns <c>false</c> if the key is absent or has expired; an expired entry is removed.
    /// <para>
    /// The first read takes no lock. A concurrent write can move the entry between the lookup in
    /// the index and the read of the page. The slot then holds a deleted entry or one of another
    /// key, and the lookup is repeated under the write lock.
    /// </para>
    /// </summary>
    private bool TryReadKvEntry(string key, [NotNullWhen(true)] ref byte[]? page, out ushort slotIndex)
    {
        slotIndex = 0;
        if (!_kvIndex.TryGetValue(key, out var loc)) return false;

        page ??= new byte[PageSize];
        ReadPage(loc.PageId, null, page);
        slotIndex = loc.SlotIndex;
        if (HoldsKvEntry(page, slotIndex, key, out var expired) && !expired) return true;

        lock (_kvWriteLock)
        {
            if (!_kvIndex.TryGetValue(key, out loc)) return false;

            ReadPage(loc.PageId, null, page);
            slotIndex = loc.SlotIndex;
            var held = HoldsKvEntry(page, slotIndex, key, out expired);
            if (held && !expired) return true;

            if (held && !IsReadOnly)
                KvSoftDeleteInPlace(loc.PageId, slotIndex);
            _kvIndex.TryRemove(key, out _);
            return false;
        }
    }

    /// <summary>Whether a slot of a page holds the entry of <paramref name="key"/>, not deleted.</summary>
    private static bool HoldsKvEntry(ReadOnlySpan<byte> page, ushort slotIndex, string key, out bool expired)
    {
        expired = false;
        if (slotIndex >= KvPage.GetEntryCount(page)) return false;

        var slot = KvPage.SlotAt(page, slotIndex);
        if (KvPage.IsDeleted(slot)) return false;

        Span<byte> keyUtf8 = stackalloc byte[255]; // KvSet accepts no longer key
        var length = Encoding.UTF8.GetBytes(key.AsSpan(), keyUtf8);
        if (!KvPage.GetKeySpan(page, slot).SequenceEqual(keyUtf8[..length])) return false;

        expired = KvPage.IsExpired(page, slot, DateTime.UtcNow.Ticks);
        return true;
    }

    /// <summary>
    /// Stores <paramref name="value"/> under <paramref name="key"/> with optional TTL.
    /// Thread-safe; serialises structural mutations (new page alloc, compaction) but allows
    /// concurrent reads.
    /// </summary>
    internal void KvSet(string key, ReadOnlySpan<byte> value, long expiryTicks = 0)
    {
        var keyUtf8 = Encoding.UTF8.GetBytes(key);
        if (keyUtf8.Length > 255) throw new ArgumentException("KV key must be ≤ 255 UTF-8 bytes.", nameof(key));

        // Checked before anything changes: the old value must survive a new one that is refused.
        if (!KvPage.Fits(PageSize, keyUtf8.Length, value.Length, expiryTicks))
            throw new InvalidOperationException(
                $"KV value too large for page (key={key}, valueLen={value.Length}).");

        lock (_kvWriteLock)
        {
            EnsureKvInitialised();

            // If key exists, soft-delete old entry first
            if (_kvIndex.TryGetValue(key, out var oldLoc))
                KvSoftDeleteInPlace(oldLoc.PageId, oldLoc.SlotIndex);

            // Try to insert into existing pages (newest-first)
            for (int i = _kvPageIds.Count - 1; i >= 0; i--)
            {
                var pageId = _kvPageIds[i];
                var buf    = new byte[PageSize];
                ReadPage(pageId, null, buf);

                if (KvPage.TryInsert(buf, keyUtf8, value, expiryTicks))
                {
                    var slotIndex = (ushort)(KvPage.GetEntryCount(buf) - 1);
                    WritePageImmediate(pageId, buf);
                    _kvIndex[key] = new KvEntryLocation(pageId, slotIndex);
                    return;
                }
            }

            // All pages full — allocate a new data page
            var newPageId = AllocateKvDataPage();
            var newBuf    = new byte[PageSize];
            ReadPage(newPageId, null, newBuf);

            if (!KvPage.TryInsert(newBuf, keyUtf8, value, expiryTicks))
                throw new InvalidOperationException(
                    $"KV value too large for page (key={key}, valueLen={value.Length}).");

            var newSlot = (ushort)(KvPage.GetEntryCount(newBuf) - 1);
            WritePageImmediate(newPageId, newBuf);
            _kvIndex[key] = new KvEntryLocation(newPageId, newSlot);
        }
    }

    /// <summary>Removes a key. Returns <c>true</c> if the key existed.</summary>
    internal bool KvDelete(string key)
    {
        lock (_kvWriteLock)
        {
            if (!_kvIndex.TryRemove(key, out var loc)) return false;
            KvSoftDeleteInPlace(loc.PageId, loc.SlotIndex);
            return true;
        }
    }

    /// <summary>Returns <c>true</c> if the key exists and has not expired.</summary>
    internal bool KvExists(string key)
    {
        byte[]? buf = null;
        return TryReadKvEntry(key, ref buf, out _);
    }

    /// <summary>
    /// Refreshes the TTL of an existing key without changing its value.
    /// Returns <c>false</c> if the key does not exist or has already expired.
    /// </summary>
    internal bool KvRefresh(string key, long newExpiryTicks)
    {
        lock (_kvWriteLock)
        {
            var existing = KvGet(key);
            if (existing == null) return false;
            KvSet(key, existing, newExpiryTicks);
            return true;
        }
    }

    /// <summary>
    /// Enumerates all non-expired, non-deleted keys with the given prefix (ordinal comparison).
    /// </summary>
    internal IEnumerable<string> KvScanKeys(string prefix = "")
    {
        byte[]? buf = null;
        foreach (var key in _kvIndex.Keys)
        {
            if (!string.IsNullOrEmpty(prefix) && !key.StartsWith(prefix, StringComparison.Ordinal))
                continue;
            if (TryReadKvEntry(key, ref buf, out _))
                yield return key;
        }
    }

    /// <summary>
    /// Purges all soft-deleted and expired entries from every KV page.
    /// Returns the number of entries removed.
    /// </summary>
    internal int KvPurgeExpired()
    {
        int removed = 0;
        long now = DateTime.UtcNow.Ticks;
        var buf = new byte[PageSize];

        lock (_kvWriteLock)
        {
            foreach (var pageId in _kvPageIds)
            {
                ReadPage(pageId, null, buf);
                ReadOnlySpan<byte> purgePre = buf;
                int before = KvPage.GetEntryCount(purgePre);
                KvPage.Compact(buf, now);
                ReadOnlySpan<byte> purgePost = buf;
                int after = KvPage.GetEntryCount(purgePost);
                removed += before - after;
                WritePageImmediate(pageId, buf);
            }

            // Rebuild index after compaction (slot indices changed)
            _kvIndex = WarmUpKvIndex();
        }

        return removed;
    }

    // ── Batch execution ───────────────────────────────────────────────────────

    /// <summary>
    /// Executes a batch of Set / Delete operations under a single write-lock acquisition.
    /// Returns the count of operations that had a visible effect.
    /// </summary>
    internal int KvExecuteBatch(IReadOnlyList<KvBatchEntry> ops)
    {
        if (ops.Count == 0) return 0;

        lock (_kvWriteLock)
        {
            EnsureKvInitialised();
            int count = 0;
            foreach (var op in ops)
            {
                if (op.Value is null)
                {
                    if (_kvIndex.TryRemove(op.Key, out var loc))
                    {
                        KvSoftDeleteInPlace(loc.PageId, loc.SlotIndex);
                        count++;
                    }
                }
                else
                {
                    // _kvWriteLock is reentrant per-thread so calling KvSet here is safe.
                    KvSet(op.Key, op.Value, op.ExpiryTicks);
                    count++;
                }
            }
            return count;
        }
    }

    // ── Private helpers ───────────────────────────────────────────────────────

    private void EnsureKvInitialised()
    {
        if (_kvRootPageId != 0) return;

        _kvRootPageId = AllocatePage();
        var dirBuf = new byte[PageSize];
        KvPage.Initialize(dirBuf, _kvRootPageId);
        WritePageImmediate(_kvRootPageId, dirBuf);
        _kvLastDirectoryPageId = _kvRootPageId;

        // Persist root page ID in the file header via the struct field
        var headerBuf = new byte[PageSize];
        ReadPage(0, null, headerBuf);
        var hdr         = PageHeader.ReadFrom(headerBuf);
        hdr.KvRootPageId = _kvRootPageId;
        hdr.WriteTo(headerBuf);
        WritePageImmediate(0, headerBuf);
    }

    private uint AllocateKvDataPage()
    {
        var dataPageId = AllocatePage();
        var pageBuf    = new byte[PageSize];
        KvPage.Initialize(pageBuf, dataPageId);
        WritePageImmediate(dataPageId, pageBuf);

        // List the new data page in the last directory page, or in a new one when it is full
        ReadPage(_kvLastDirectoryPageId, null, pageBuf);
        if (KvPage.TryAddDirectoryEntry(pageBuf, dataPageId))
            WritePageImmediate(_kvLastDirectoryPageId, pageBuf);
        else
            AppendKvDirectoryPages([dataPageId]);

        _kvPageIds.Add(dataPageId);
        return dataPageId;
    }

    // Call under _kvWriteLock.
    private void KvSoftDeleteInPlace(uint pageId, ushort slotIndex)
    {
        var buf = new byte[PageSize];
        ReadPage(pageId, null, buf);
        KvPage.SoftDelete(buf, slotIndex);
        WritePageImmediate(pageId, buf);
    }
}
