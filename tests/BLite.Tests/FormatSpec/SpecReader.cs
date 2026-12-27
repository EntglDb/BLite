using System.Buffers.Binary;
using System.Globalization;
using System.Numerics;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Nodes;

namespace BLite.Tests.FormatSpec;

/// <summary>
/// A read-only BLite reader written from RFC.md and C-BSON.md alone. It must not use any BLite
/// type: that is what makes it a check of the specification rather than of the engine. If a format
/// change makes it fail, change the specification first, then this reader.
/// </summary>
internal sealed class SpecReader
{
    private readonly PageStore _main;
    private readonly PageStore? _index;
    private readonly Dictionary<int, PageStore> _collectionFiles = new();
    private readonly Dictionary<uint, byte[]> _walPages = new();
    private readonly Dictionary<ushort, string> _names = new();

    public int PageSize => _main.PageSize;
    public byte FormatVersion { get; }
    public int WalPagesApplied => _walPages.Count;
    public int DictionaryPages { get; }
    public IReadOnlyDictionary<ushort, string> Names => _names;
    public IReadOnlyList<SpecCollection> Collections { get; }

    public SpecReader(string path, string? passphrase = null, byte[]? masterKey = null)
    {
        var secret = new Secret(passphrase is null ? null : Encoding.UTF8.GetBytes(passphrase), masterKey);
        var dir = Path.GetDirectoryName(path)!;
        var name = Path.GetFileNameWithoutExtension(path);

        _main = PageStore.Open(path, secret);

        var indexPath = Path.ChangeExtension(path, ".idx");
        if (File.Exists(indexPath)) _index = PageStore.Open(indexPath, secret);

        var collectionDir = Path.Combine(dir, "collections", name);
        if (Directory.Exists(collectionDir))
            foreach (var line in File.ReadAllLines(Path.Combine(collectionDir, ".slots")))
            {
                var comma = line.IndexOf(',');
                var file = Path.Combine(collectionDir, line[(comma + 1)..].ToLowerInvariant() + ".db");
                _collectionFiles[int.Parse(line[..comma], CultureInfo.InvariantCulture)] = PageStore.Open(file, secret);
            }

        var serverWal = Path.Combine(dir, "wal", name + ".wal");
        ReadWal(File.Exists(serverWal) ? serverWal : Path.ChangeExtension(path, ".wal"), secret);

        var header = Page(0);
        if (header[4] != 1) throw new InvalidDataException("Page 0 is not a header page.");
        FormatVersion = header[31];
        if (FormatVersion != 1) throw new InvalidDataException($"Format version {FormatVersion}.");

        for (var id = U32(header, 23); id != 0; id = U32(Page(id), 7))
        {
            ReadDictionaryPage(Page(id));
            DictionaryPages++;
        }

        Collections = ReadCollections();
    }

    // ── Pages, routing, WAL ──────────────────────────────────────────────────

    public byte[] Page(uint id) => _walPages.TryGetValue(id, out var image) ? image : FilePage(id);

    private byte[] FilePage(uint id)
    {
        if (_index != null && id >> 30 == 0b10) return _index.Read(id & 0x3FFF_FFFF);
        if (_collectionFiles.Count > 0 && id >> 30 == 0b11)
            return _collectionFiles[(int)(id >> 24 & 0x3F)].Read(id & 0x00FF_FFFF);
        return _main.Read(id);
    }

    /// <summary>The free list of the main file, head first.</summary>
    public List<uint> FreePages()
    {
        var pages = new List<uint>();
        for (var id = U32(_main.Read(0), 7); id != 0; id = U32(_main.Read(id), 7))
        {
            if (_main.Read(id)[4] != 10) throw new InvalidDataException($"Page {id} is on the free list but not free.");
            pages.Add(id);
        }
        return pages;
    }

    private void ReadWal(string path, Secret secret)
    {
        if (!File.Exists(path)) return;
        var wal = File.ReadAllBytes(path);
        if (secret.IsSet) wal = DecryptWal(wal, secret);

        var writes = new Dictionary<ulong, List<(uint Page, byte[] Image)>>();
        for (int pos = 0; pos + 17 <= wal.Length;)
        {
            var txn = BinaryPrimitives.ReadUInt64LittleEndian(wal.AsSpan(pos + 1));
            switch (wal[pos])
            {
                case 1: writes[txn] = new(); pos += 17; break;
                case 2:
                    var length = I32(wal, pos + 13);
                    if (length < 0 || pos + 17 + length > wal.Length) return; // torn tail
                    if (!writes.TryGetValue(txn, out var list)) writes[txn] = list = new();
                    list.Add((U32(wal, pos + 9), wal[(pos + 17)..(pos + 17 + length)]));
                    pos += 17 + length;
                    break;
                case 3:
                    if (writes.Remove(txn, out var committed))
                        foreach (var (page, image) in committed) _walPages[page] = image;
                    pos += 17;
                    break;
                case 4: writes.Remove(txn); pos += 17; break;
                default: return;
            }
        }
    }

    private byte[] DecryptWal(byte[] file, Secret secret)
    {
        if (file.Length < 64) return [];
        using var aes = secret.OpenFile(file);
        var records = new MemoryStream();
        for (int pos = 64; pos + 4 <= file.Length;)
        {
            var length = I32(file, pos);
            if (length <= 0 || pos + 4 + 12 + length + 16 > file.Length) break; // torn tail
            var plain = new byte[length];
            try { aes.Decrypt(file.AsSpan(pos + 4, 12), file.AsSpan(pos + 16, length), file.AsSpan(pos + 16 + length, 16), plain); }
            catch (CryptographicException) { break; } // the end of the log, like a torn record
            records.Write(plain);
            pos += 4 + 12 + length + 16;
        }
        return records.ToArray();
    }

    // ── Dictionary, collection metadata, schemas ─────────────────────────────

    private void ReadDictionaryPage(byte[] page)
    {
        Expect(page, 7);
        for (int i = 0, count = U16(page, 32); i < count; i++)
        {
            int at = U16(page, 36 + 2 * i), length = page[at];
            _names[U16(page, at + 1 + length)] = Encoding.UTF8.GetString(page, at + 1, length);
        }
    }

    private List<SpecCollection> ReadCollections()
    {
        var result = new List<SpecCollection>();
        for (uint id = 1; id != 0;)
        {
            var page = Page(id);
            Expect(page, 2);
            for (int i = 0, count = U16(page, 8); i < count; i++)
            {
                int slot = 24 + 8 * i;
                if ((U32(page, slot + 4) & 1) != 0) continue;
                result.Add(SpecCollection.Parse(this, page.AsSpan(U16(page, slot), U16(page, slot + 2)).ToArray()));
            }
            id = U32(page, 14);
        }
        return result;
    }

    /// <summary>The schema documents of a collection, oldest first, decoded like any document.</summary>
    public List<JsonObject> Schemas(uint root)
    {
        var bytes = new List<byte>();
        for (var id = root; id != 0; id = U32(Page(id), 7))
        {
            var page = Page(id);
            Expect(page, 8);
            bytes.AddRange(page.AsSpan(32, PageSize - 32 - U16(page, 5)));
        }
        var all = bytes.ToArray();
        var schemas = new List<JsonObject>();
        for (int pos = 0; pos + 4 <= all.Length; pos += I32(all, pos))
            schemas.Add(ReadDocument(all.AsSpan(pos, I32(all, pos))));
        return schemas;
    }

    // ── B+tree ───────────────────────────────────────────────────────────────

    public sealed record Entry(byte[] Key, uint Page, ushort Slot);

    public List<Entry> ReadTree(uint root) => ReadTree(root, out _);

    public List<Entry> ReadTree(uint root, out int height)
    {
        height = 1;
        var page = Page(root);
        for (; page[32 + 4] == 0; height++) page = Page(U32(page, 52)); // leftmost child
        var entries = new List<Entry>();
        while (true)
        {
            Expect(page, 4);
            int pos = 52;
            for (int i = 0, count = U16(page, 32 + 5); i < count; i++)
            {
                int length = I32(page, pos);
                entries.Add(new Entry(page.AsSpan(pos + 4, length).ToArray(), U32(page, pos + 4 + length), U16(page, pos + 8 + length)));
                pos += 4 + length + 6;
            }
            var next = U32(page, 32 + 11);
            if (next == 0) return entries;
            page = Page(next);
        }
    }

    /// <summary>Finds a key by descending from the root, as a point lookup does.</summary>
    public Entry? Find(uint root, byte[] key)
    {
        var page = Page(root);
        while (page[32 + 4] == 0)
        {
            var child = U32(page, 52);
            int pos = 56;
            for (int i = 0, count = U16(page, 32 + 5); i < count; i++)
            {
                int length = I32(page, pos);
                // Entries equal to a separator may also sit left of it: go right only past it.
                if (page.AsSpan(pos + 4, length).SequenceCompareTo(key) >= 0) break;
                child = U32(page, pos + 4 + length);
                pos += 8 + length;
            }
            page = Page(child);
        }
        while (true)
        {
            int pos = 52;
            for (int i = 0, count = U16(page, 32 + 5); i < count; i++)
            {
                int length = I32(page, pos);
                int order = page.AsSpan(pos + 4, length).SequenceCompareTo(key);
                if (order == 0) return new Entry(key, U32(page, pos + 4 + length), U16(page, pos + 8 + length));
                if (order > 0) return null;
                pos += 4 + length + 6;
            }
            var next = U32(page, 32 + 11);
            if (next == 0) return null;
            page = Page(next);
        }
    }

    // ── Documents ────────────────────────────────────────────────────────────

    public byte[] DocumentBytes(uint pageId, ushort slotIndex)
    {
        var page = Page(pageId);
        if (page[4] == 12) // time series: the slot index is the byte offset of the document
            return page.AsSpan(slotIndex, I32(page, slotIndex)).ToArray();

        Expect(page, 3);
        int slot = 24 + 8 * slotIndex;
        var flags = U32(page, slot + 4);
        if (slotIndex >= U16(page, 8) || (flags & 1) != 0)
            throw new InvalidDataException($"No live slot {slotIndex} on page {pageId}.");
        var data = page.AsSpan(U16(page, slot), U16(page, slot + 2));
        if ((flags & 2) == 0) return data.ToArray();

        var document = new byte[I32(page, U16(page, slot))];
        data[8..].CopyTo(document);
        int filled = data.Length - 8;
        for (var next = BinaryPrimitives.ReadUInt32LittleEndian(data[4..]); next != 0;)
        {
            var overflow = Page(next);
            Expect(overflow, 6);
            int take = Math.Min(PageSize - 24, document.Length - filled);
            overflow.AsSpan(24, take).CopyTo(document.AsSpan(filled));
            filled += take;
            next = U32(overflow, 14);
        }
        if (filled != document.Length) throw new InvalidDataException("Overflow chain too short.");
        return document;
    }

    public JsonObject ReadDocument(ReadOnlySpan<byte> data) => ReadContainer(data, out _);

    /// <summary>Reads one embedded or root document; <paramref name="offsets"/> is its v2 table, if any.</summary>
    public JsonObject ReadContainer(ReadOnlySpan<byte> data, out Dictionary<ushort, ushort>? offsets)
    {
        var result = new JsonObject();
        int pos = Start(data, out offsets);
        while (data[pos] != 0)
        {
            var type = data[pos];
            var id = BinaryPrimitives.ReadUInt16LittleEndian(data[(pos + 1)..]);
            if (offsets != null && offsets.TryGetValue(id, out var offset) && offset != pos)
                throw new InvalidDataException($"Offset table points field {id} at {offset}, found at {pos}.");
            pos += 3;
            result[_names.TryGetValue(id, out var name) ? name : id.ToString(CultureInfo.InvariantCulture)] = ReadValue(type, data, ref pos);
        }
        if (pos + 1 != data.Length) throw new InvalidDataException("Document size does not match its content.");
        return result;
    }

    private static int Start(ReadOnlySpan<byte> data, out Dictionary<ushort, ushort>? offsets)
    {
        offsets = null;
        if (BinaryPrimitives.ReadInt32LittleEndian(data) != data.Length) throw new InvalidDataException("Document size.");
        if (data[4] != 0xCB) return 4;
        offsets = new();
        int count = data[5];
        var min = BinaryPrimitives.ReadUInt16LittleEndian(data[6..]);
        for (int i = 0; i < count; i++)
        {
            var offset = BinaryPrimitives.ReadUInt16LittleEndian(data[(8 + 2 * i)..]);
            if (offset != 0xFFFF) offsets[(ushort)(min + i)] = offset;
        }
        return 8 + 2 * count;
    }

    private JsonNode? ReadValue(byte type, ReadOnlySpan<byte> data, ref int pos)
    {
        var at = data[pos..];
        switch (type)
        {
            case 0x01: pos += 8; return SpecValue.Double(BinaryPrimitives.ReadDoubleLittleEndian(at));
            case 0x02:
                int bytes = BinaryPrimitives.ReadInt32LittleEndian(at);
                if (at[4 + bytes - 1] != 0) throw new InvalidDataException("String without terminator.");
                pos += 4 + bytes;
                return SpecValue.String(Encoding.UTF8.GetString(at.Slice(4, bytes - 1)));
            case 0x03:
            {
                int size = BinaryPrimitives.ReadInt32LittleEndian(at);
                pos += size;
                return SpecValue.Document(ReadContainer(at[..size], out _));
            }
            case 0x04:
            {
                int size = BinaryPrimitives.ReadInt32LittleEndian(at);
                var array = at[..size];
                var items = new JsonArray();
                int p = 4;
                while (array[p] != 0)
                {
                    var itemType = array[p];
                    p += 3; // the 2-byte key of an array element carries no information
                    items.Add(ReadValue(itemType, array, ref p));
                }
                if (p + 1 != size) throw new InvalidDataException("Array size does not match its content.");
                pos += size;
                return SpecValue.Of("array", items);
            }
            case 0x05:
                int length = BinaryPrimitives.ReadInt32LittleEndian(at);
                pos += 5 + length;
                return SpecValue.Binary(at.Slice(5, length), at[4]);
            case 0x07: pos += 12; return SpecValue.ObjectId(at[..12]);
            case 0x08: pos += 1; return SpecValue.Bool(at[0] != 0);
            case 0x09: pos += 8; return SpecValue.DateTime(BinaryPrimitives.ReadInt64LittleEndian(at));
            case 0x0A: return null;
            case 0x10: pos += 4; return SpecValue.Int32(BinaryPrimitives.ReadInt32LittleEndian(at));
            case 0x12: pos += 8; return SpecValue.Int64(BinaryPrimitives.ReadInt64LittleEndian(at));
            case 0x13: pos += 16; return SpecValue.Of("decimal", DecimalText(at));
            case 0x14:
                pos += 10;
                return SpecValue.DateTimeOffset(BinaryPrimitives.ReadInt64LittleEndian(at), BinaryPrimitives.ReadInt16LittleEndian(at[8..]));
            default: throw new InvalidDataException($"Element type 0x{type:X2}.");
        }
    }

    private static string DecimalText(ReadOnlySpan<byte> b)
    {
        BigInteger unscaled = new(b[..12], isUnsigned: true);
        var flags = BinaryPrimitives.ReadUInt32LittleEndian(b[12..]);
        int scale = (int)(flags >> 16 & 0xFF);
        var digits = unscaled.ToString(CultureInfo.InvariantCulture).PadLeft(scale + 1, '0');
        var text = scale == 0 ? digits : digits[..^scale] + "." + digits[^scale..];
        return (flags >> 31) != 0 ? "-" + text : text;
    }

    // ── Other page types ─────────────────────────────────────────────────────

    public sealed record KeyValue(string Key, byte[] Value, long? ExpiresAtTicks);

    public List<KeyValue> KeyValues()
    {
        var result = new List<KeyValue>();
        for (var directory = U32(Page(0), 27); directory != 0; directory = U32(Page(directory), 7))
        {
            foreach (var (key, value, _) in KvPage(Page(directory)))
            {
                if (!key.StartsWith('p')) continue;
                result.AddRange(KvPage(Page(U32(value, 0))));
            }
        }
        return result;
    }

    private static List<KeyValue> KvPage(byte[] page)
    {
        Expect(page, 13);
        var result = new List<KeyValue>();
        for (int i = 0, count = U16(page, 32); i < count; i++)
        {
            int slot = 36 + 10 * i, at = U16(page, slot), keyLength = page[slot + 2], valueLength = (int)U32(page, slot + 4);
            var flags = page[slot + 3];
            if ((flags & 1) != 0) continue;
            result.Add(new KeyValue(
                Encoding.UTF8.GetString(page, at, keyLength),
                page.AsSpan(at + keyLength, valueLength).ToArray(),
                (flags & 2) != 0 ? BinaryPrimitives.ReadInt64LittleEndian(page.AsSpan(at + keyLength + valueLength)) : null));
        }
        return result;
    }

    public sealed record SpatialEntry(double[] Box, uint Page, ushort Slot);

    public List<SpatialEntry> ReadSpatial(uint root)
    {
        var page = Page(root);
        Expect(page, 11);
        var result = new List<SpatialEntry>();
        for (int i = 0, count = U16(page, 34); i < count; i++)
        {
            int at = 48 + 38 * i;
            var box = new double[4];
            for (int j = 0; j < 4; j++) box[j] = BinaryPrimitives.ReadDoubleLittleEndian(page.AsSpan(at + 8 * j));
            var entry = new SpatialEntry(box, U32(page, at + 32), U16(page, at + 36));
            if (page[32] != 0) result.Add(entry); else result.AddRange(ReadSpatial(entry.Page));
        }
        return result;
    }

    public sealed record VectorNode(float[] Vector, int Level, int NeighboursAtLevel0, uint Page, ushort Slot);

    public List<VectorNode> ReadVectors(uint root)
    {
        var result = new List<VectorNode>();
        for (var id = root; id != 0; id = U32(Page(id), 7))
        {
            var page = Page(id);
            Expect(page, 9);
            int dimensions = I32(page, 32), m = I32(page, 36), nodeSize = I32(page, 40), count = I32(page, 44);
            for (int i = 0; i < count; i++)
            {
                int at = 60 + nodeSize * i;
                var location = (Page: U32(page, at), Slot: U16(page, at + 4));
                if (location.Page == 0) continue;
                var vector = new float[dimensions];
                for (int d = 0; d < dimensions; d++) vector[d] = BinaryPrimitives.ReadSingleLittleEndian(page.AsSpan(at + 7 + 4 * d));
                int links = 0;
                for (int l = 0; l < 2 * m; l++) if (U32(page, at + 7 + 4 * dimensions + 6 * l) != 0) links++;
                result.Add(new VectorNode(vector, page[at + 6], links, location.Page, location.Slot));
            }
        }
        return result;
    }

    public sealed record Posting(string Term, uint Page, ushort Slot, int Count, uint Length);

    public (List<Posting> Postings, ulong Documents, ulong Terms) ReadFullText(uint root)
    {
        var postings = new List<Posting>();
        ulong documents = 0, terms = 0;
        foreach (var (key, _, _) in ReadTree(root))
        {
            if (key[0] == 0x10)
            {
                int end = Array.IndexOf(key, (byte)0, 1);
                var rest = key.AsSpan(end + 1);
                postings.Add(new Posting(Encoding.UTF8.GetString(key, 1, end - 1),
                    BinaryPrimitives.ReadUInt32LittleEndian(rest), BinaryPrimitives.ReadUInt16LittleEndian(rest[4..]),
                    BinaryPrimitives.ReadUInt16BigEndian(rest[6..]), BinaryPrimitives.ReadUInt32BigEndian(rest[8..])));
            }
            else if (key[0] == 0x20)
            {
                documents = BinaryPrimitives.ReadUInt64BigEndian(key.AsSpan(1));
                terms = BinaryPrimitives.ReadUInt64BigEndian(key.AsSpan(9));
            }
        }
        return (postings, documents, terms);
    }

    // ── Helpers ──────────────────────────────────────────────────────────────

    private static void Expect(byte[] page, byte type)
    {
        if (page[4] != type) throw new InvalidDataException($"Page {U32(page, 0)} has type {page[4]}, expected {type}.");
    }

    internal static ushort U16(byte[] b, int at) => BinaryPrimitives.ReadUInt16LittleEndian(b.AsSpan(at));
    internal static uint U32(byte[] b, int at) => BinaryPrimitives.ReadUInt32LittleEndian(b.AsSpan(at));
    internal static int I32(byte[] b, int at) => BinaryPrimitives.ReadInt32LittleEndian(b.AsSpan(at));

    /// <summary>Passphrase (PBKDF2) or master key (HKDF), and the salt of the main file.</summary>
    private sealed class Secret(byte[]? passphrase, byte[]? masterKey)
    {
        private byte[]? _mainSalt;
        public bool IsSet => passphrase != null || masterKey != null;

        public AesGcm OpenFile(byte[] file)
        {
            if (!file.AsSpan(0, 6).SequenceEqual(new byte[] { 0x45, 0x43, 0x4C, 0x42, 1, 1 }))
                throw new InvalidDataException("Not an encrypted BLite file.");
            var salt = file[8..40];
            byte[] key;
            if (file[6] == 1)
                key = Rfc2898DeriveBytes.Pbkdf2(passphrase!, salt, I32(file, 40), HashAlgorithmName.SHA256, 32);
            else
            {
                if (file[7] == 0) _mainSalt = salt;
                key = HKDF.DeriveKey(HashAlgorithmName.SHA256, masterKey!, 32, _mainSalt, [file[7], file[44], file[45]]);
            }
            return new AesGcm(key, 16);
        }
    }

    /// <summary>One file of fixed-size pages, plain or encrypted.</summary>
    private sealed class PageStore
    {
        private readonly byte[] _file;
        private readonly AesGcm? _aes;
        public int PageSize { get; }

        private PageStore(byte[] file, AesGcm? aes, int pageSize) => (_file, _aes, PageSize) = (file, aes, pageSize);

        public static PageStore Open(string path, Secret secret)
        {
            var file = File.ReadAllBytes(path);
            if (!secret.IsSet) return new PageStore(file, null, U16(file, 5) + 32);

            // The page size is only stored encrypted: try each size on page 0.
            var aes = secret.OpenFile(file);
            foreach (var size in new[] { 8192, 16384, 32768 })
                try
                {
                    var store = new PageStore(file, aes, size);
                    if (U16(store.Read(0), 5) + 32 == size) return store;
                }
                catch (Exception e) when (e is CryptographicException or ArgumentException) { }
            throw new InvalidDataException("Wrong secret, or unknown page size.");
        }

        public byte[] Read(uint page)
        {
            if (_aes is null) return _file.AsSpan(checked((int)(page * (long)PageSize)), PageSize).ToArray();
            var stored = _file.AsSpan(checked((int)(64 + page * (long)(PageSize + 28))), PageSize + 28);
            var plain = new byte[PageSize];
            _aes.Decrypt(stored[..12], stored.Slice(12, PageSize), stored[^16..], plain);
            return plain;
        }
    }
}

/// <summary>A collection metadata record (RFC.md section 3.8).</summary>
internal sealed class SpecCollection
{
    public required string Name { get; init; }
    public required uint PrimaryRoot { get; init; }
    public required uint SchemaRoot { get; init; }
    public List<SpecIndex> Indexes { get; } = new();
    public uint TimeSeriesHead { get; private set; }
    public string? TimeSeriesField { get; private set; }
    public long Sequence { get; private set; }

    public static SpecCollection Parse(SpecReader db, byte[] record)
    {
        using var r = new BinaryReader(new MemoryStream(record), Encoding.UTF8);
        var c = new SpecCollection { Name = r.ReadString(), PrimaryRoot = r.ReadUInt32(), SchemaRoot = r.ReadUInt32() };
        for (int i = 0, count = r.ReadInt32(); i < count; i++)
        {
            var name = r.ReadString();
            var unique = r.ReadBoolean();
            var type = r.ReadByte();
            var root = r.ReadUInt32();
            var paths = new string[r.ReadInt32()];
            for (int p = 0; p < paths.Length; p++) paths[p] = r.ReadString();
            var index = new SpecIndex { Name = name, Unique = unique, Type = type, Root = root, Paths = paths };
            if (type == 4) { index.Dimensions = r.ReadInt32(); index.Metric = r.ReadByte(); }
            c.Indexes.Add(index);
        }

        bool More() => r.BaseStream.Position < r.BaseStream.Length;
        if (More() && r.ReadBoolean())
        {
            c.TimeSeriesHead = r.ReadUInt32();
            r.ReadInt64();
            if (r.ReadBoolean()) c.TimeSeriesField = r.ReadString();
            r.ReadInt64();
            r.ReadInt32();
        }
        if (More() && r.ReadBoolean())
        {
            r.ReadString();
            for (int i = 0, count = r.ReadInt32(); i < count; i++)
            {
                r.ReadString();
                if (r.ReadBoolean()) r.ReadString();
                if (r.ReadBoolean()) r.ReadString();
            }
        }
        if (More()) c.Sequence = r.ReadInt64();
        if (More() && r.ReadBoolean())
        {
            r.ReadBytes(4 * 8);
            if (r.ReadBoolean()) r.ReadString();
            r.ReadInt32();
        }
        if (More())
            for (int i = 0, count = r.ReadInt32(); i < count; i++)
            {
                var format = r.ReadByte();
                if (i < c.Indexes.Count) c.Indexes[i].KeyFormat = format;
            }
        if (More())
            for (int i = 0, count = r.ReadInt32(); i < count; i++)
            {
                var feature = r.ReadString();
                var requirement = r.ReadByte();
                var description = r.ReadString();
                if (requirement != 2 && feature != "fulltext-index")
                    throw new InvalidDataException($"The collection needs {description}.");
            }
        return c;
    }
}

internal sealed class SpecIndex
{
    public required string Name { get; init; }
    public required bool Unique { get; init; }
    public required byte Type { get; init; }
    public required uint Root { get; init; }
    public required string[] Paths { get; init; }
    public int Dimensions { get; set; }
    public byte Metric { get; set; }
    public byte KeyFormat { get; set; }
}
