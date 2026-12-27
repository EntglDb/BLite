using System;
using BLite.Bson;
using BLite.Core.Storage;

namespace BLite.Core.Indexing;

/// <summary>
/// What the keys of a typed B-tree index are made of. Recorded in the index's
/// <see cref="IndexMetadata.KeyFormat"/> as <see cref="IndexMetadata.CheckedTypedKeyFormat"/> plus
/// this value, so the values must not change.
/// </summary>
internal enum TypedKeyKind : byte
{
    /// <summary>The key cannot be derived from the stored document (a value converter, a renamed field).</summary>
    Unknown = 0,
    String = 1,
    Int32 = 2,
    /// <summary>A long or an enum.</summary>
    Int64 = 3,
    /// <summary>A double or a float.</summary>
    Double = 4,
    Decimal = 5,
    /// <summary>A DateTime or a DateTimeOffset, as Unix milliseconds.</summary>
    Timestamp = 6,
    ObjectId = 7,
    Guid = 8,
    Binary = 9,

    // Types CollectionSecondaryIndex has no encoding for: it keys their ToString().
    Boolean = 10,
    /// <summary>A byte, sbyte, short or ushort.</summary>
    Int32Text = 11,
    /// <summary>A uint or ulong.</summary>
    UInt64Text = 12,
    TimeSpan = 13,
    DateOnly = 14,
    TimeOnly = 15,

    /// <summary>The values of several properties, see <see cref="TypedIndexKey.OfValues"/>.</summary>
    Compound = 16
}

/// <summary>
/// The user part of a typed B-tree key, <c>[user key][document id]</c>, derived from the stored
/// document instead of the .NET object. It lets <see cref="DynamicCollection"/> maintain the indexes
/// of a typed collection (#362), so it must produce what
/// <c>CollectionSecondaryIndex.ConvertToIndexKey</c> produces for the property the mapper reads.
/// </summary>
internal static class TypedIndexKey
{
    /// <summary>The kinds whose key can be derived from a stored value.</summary>
    public static readonly TypedKeyKind[] KnownKinds =
    {
        TypedKeyKind.String, TypedKeyKind.Int32, TypedKeyKind.Int64, TypedKeyKind.Double, TypedKeyKind.Decimal,
        TypedKeyKind.Timestamp, TypedKeyKind.ObjectId, TypedKeyKind.Guid, TypedKeyKind.Binary, TypedKeyKind.Boolean,
        TypedKeyKind.Int32Text, TypedKeyKind.UInt64Text, TypedKeyKind.TimeSpan, TypedKeyKind.DateOnly, TypedKeyKind.TimeOnly
    };

    public static TypedKeyKind KindOf(Type type)
    {
        if (type.IsEnum || type == typeof(long)) return TypedKeyKind.Int64;
        if (type == typeof(string)) return TypedKeyKind.String;
        if (type == typeof(int)) return TypedKeyKind.Int32;
        if (type == typeof(double) || type == typeof(float)) return TypedKeyKind.Double;
        if (type == typeof(decimal)) return TypedKeyKind.Decimal;
        if (type == typeof(DateTime) || type == typeof(DateTimeOffset)) return TypedKeyKind.Timestamp;
        if (type == typeof(ObjectId)) return TypedKeyKind.ObjectId;
        if (type == typeof(Guid)) return TypedKeyKind.Guid;
        if (type == typeof(byte[])) return TypedKeyKind.Binary;
        if (type == typeof(bool)) return TypedKeyKind.Boolean;
        if (type == typeof(byte) || type == typeof(sbyte) || type == typeof(short) || type == typeof(ushort)) return TypedKeyKind.Int32Text;
        if (type == typeof(uint) || type == typeof(ulong)) return TypedKeyKind.UInt64Text;
        if (type == typeof(TimeSpan)) return TypedKeyKind.TimeSpan;
#if NET6_0_OR_GREATER
        if (type == typeof(DateOnly)) return TypedKeyKind.DateOnly;
        if (type == typeof(TimeOnly)) return TypedKeyKind.TimeOnly;
#endif
        return TypedKeyKind.Unknown;
    }

    public static byte FormatOf(TypedKeyKind kind) => (byte)(IndexMetadata.CheckedTypedKeyFormat + (byte)kind);

    /// <summary>The kind a key format records, or null for one that records none.</summary>
    public static TypedKeyKind? KindOf(byte keyFormat)
        => keyFormat >= IndexMetadata.CheckedTypedKeyFormat ? (TypedKeyKind)(keyFormat - IndexMetadata.CheckedTypedKeyFormat) : null;

    /// <summary>
    /// The key of a stored value, or null if a property of this kind cannot hold it. Numbers are
    /// converted as the mapper converts them when it reads the property.
    /// </summary>
    public static IndexKey? FromBsonValue(TypedKeyKind kind, BsonValue value)
    {
        switch (kind)
        {
            case TypedKeyKind.String:
                return value.Type == BsonType.String ? new IndexKey(value.AsString) : null;
            case TypedKeyKind.Int32:
                return TryGetInt32(value, out var i) ? new IndexKey(i) : null;
            case TypedKeyKind.Int64:
                return TryGetInt64(value, out var l) ? new IndexKey(l) : null;
            case TypedKeyKind.Double:
                return value.Type switch
                {
                    BsonType.Double     => new IndexKey(value.AsDouble),
                    BsonType.Int32      => new IndexKey((double)value.AsInt32),
                    BsonType.Int64      => new IndexKey((double)value.AsInt64),
                    BsonType.Decimal128 => new IndexKey((double)value.AsDecimal),
                    _ => null
                };
            case TypedKeyKind.Decimal:
                return value.Type == BsonType.Decimal128 ? new IndexKey(value.AsDecimal) : null;
            case TypedKeyKind.Timestamp:
                return value.Type is BsonType.DateTime or BsonType.DateTimeOffset
                    ? new IndexKey(value.AsDateTimeOffset.ToUnixTimeMilliseconds()) : null;
            case TypedKeyKind.ObjectId:
                return value.Type == BsonType.ObjectId ? new IndexKey(value.AsObjectId) : null;
            case TypedKeyKind.Guid:
                return value.Type == BsonType.String && Guid.TryParse(value.AsString, out var guid)
                    ? new IndexKey(guid.ToByteArray()) : null;
            case TypedKeyKind.Binary:
                return value.Type == BsonType.Binary ? new IndexKey(value.AsBinary) : null;
            case TypedKeyKind.Boolean:
                return value.Type == BsonType.Boolean ? new IndexKey(value.AsBoolean.ToString()) : null;
            case TypedKeyKind.Int32Text:
                // Not converted from another type: the text of a number does not tell which one it was.
                return value.Type == BsonType.Int32 ? new IndexKey(value.AsInt32.ToString()) : null;
            case TypedKeyKind.UInt64Text:
                return value.Type == BsonType.Int64 ? new IndexKey(unchecked((ulong)value.AsInt64).ToString()) : null;
            case TypedKeyKind.TimeSpan:
                return value.Type == BsonType.Int64 ? new IndexKey(new TimeSpan(value.AsInt64).ToString()) : null;
#if NET6_0_OR_GREATER
            case TypedKeyKind.DateOnly:
                return value.Type == BsonType.Int32 && value.AsInt32 >= DateOnly.MinValue.DayNumber && value.AsInt32 <= DateOnly.MaxValue.DayNumber
                    ? new IndexKey(DateOnly.FromDayNumber(value.AsInt32).ToString()) : null;
            case TypedKeyKind.TimeOnly:
                return value.Type == BsonType.Int64 && value.AsInt64 >= TimeOnly.MinValue.Ticks && value.AsInt64 <= TimeOnly.MaxValue.Ticks
                    ? new IndexKey(new TimeOnly(value.AsInt64).ToString()) : null;
#endif
            default:
                return null;
        }
    }

    /// <summary>
    /// The key of a property that is not nullable when the document has no such field: the mapper
    /// leaves the property at its default. Null for the kinds that are reference types.
    /// </summary>
    public static IndexKey? OfDefault(TypedKeyKind kind) => kind switch
    {
        TypedKeyKind.Timestamp => new IndexKey(new DateTimeOffset(default(DateTime).ToUniversalTime()).ToUnixTimeMilliseconds()),
        TypedKeyKind.ObjectId  => new IndexKey(default(ObjectId)),
        TypedKeyKind.Guid      => new IndexKey(Guid.Empty.ToByteArray()),
        TypedKeyKind.Boolean   => new IndexKey(false.ToString()),
        TypedKeyKind.Decimal   => new IndexKey(0m),
        TypedKeyKind.TimeSpan  => new IndexKey(default(TimeSpan).ToString()),
#if NET6_0_OR_GREATER
        TypedKeyKind.DateOnly  => new IndexKey(default(DateOnly).ToString()),
        TypedKeyKind.TimeOnly  => new IndexKey(default(TimeOnly).ToString()),
#endif
        TypedKeyKind.Int32     => new IndexKey(0),
        TypedKeyKind.Int64     => new IndexKey(0L),
        TypedKeyKind.Double    => new IndexKey(0.0),
        TypedKeyKind.Int32Text or TypedKeyKind.UInt64Text => new IndexKey(0.ToString()),
        _ => null
    };

    /// <summary>
    /// The key of the values of a compound index. Each value is <c>02</c> if null, otherwise
    /// <c>03</c>, its own key with every <c>00</c> written as <c>00 FF</c>, and <c>00 01</c>. So no
    /// key is the beginning of another, and the keys sort by the first value, then by the second.
    /// </summary>
    public static IndexKey OfValues(IndexKey?[] keys)
    {
        var length = 0;
        foreach (var key in keys)
        {
            length++;
            if (key is not { } value) continue;
            length += value.Data.Length + 2;
            foreach (var b in value.Data) if (b == 0) length++;
        }

        var bytes = new byte[length];
        var at = 0;
        foreach (var key in keys)
        {
            bytes[at++] = key == null ? (byte)2 : (byte)3;
            if (key is not { } value) continue;
            foreach (var b in value.Data)
            {
                bytes[at++] = b;
                if (b == 0) bytes[at++] = 0xFF;
            }
            bytes[at++] = 0;
            bytes[at++] = 1;
        }
        return IndexKey.FromOwnedArray(bytes);
    }

    /// <summary>[user key][document id]: documents that share a value have entries of their own.</summary>
    public static IndexKey Compose(IndexKey userKey, IndexKey documentIdKey)
    {
        // Allocated once: ownership is transferred to the IndexKey, no second copy.
        var bytes = new byte[userKey.Data.Length + documentIdKey.Data.Length];
        userKey.Data.CopyTo(bytes);
        documentIdKey.Data.CopyTo(bytes.AsSpan(userKey.Data.Length));
        return IndexKey.FromOwnedArray(bytes);
    }

    /// <summary>Whether <paramref name="key"/> is some user key followed by this document id.</summary>
    public static bool EndsWithId(IndexKey key, IndexKey documentIdKey)
        => key.Data.Length > documentIdKey.Data.Length && key.Data.EndsWith(documentIdKey.Data);

    /// <summary>
    /// Whether the index has an entry with this user key for another document. Every id key starts
    /// with its type's prefix byte, so the entries of the value lie in [user key][prefix] ..
    /// [user key][prefix + 1]. Bounding the scan there skips the entries of longer values starting
    /// with this one (e.g. "10", "11", ... when checking "1").
    /// </summary>
    public static bool HeldByAnotherDocument(BTreeIndex index, IndexKey userKey, IndexKey ownIdKey, bool fixedSizeId, ulong? transactionId)
    {
        var idPrefix = ownIdKey.Data[0];
        foreach (var entry in index.Range(Append(userKey, idPrefix), Append(userKey, (byte)(idPrefix + 1)), IndexDirection.Forward, transactionId))
        {
            var idPart = entry.Key.Data.Slice(userKey.Data.Length);
            if (idPart.SequenceEqual(ownIdKey.Data))
                continue; // this document's own entry

            // A longer value whose next byte is the prefix byte itself still falls in the range
            // (e.g. "ab\u0002c" when checking "ab"); for fixed-size ids its id part has the wrong length.
            if (fixedSizeId && idPart.Length != ownIdKey.Data.Length)
                continue;

            return true;
        }
        return false;
    }

    private static IndexKey Append(IndexKey key, byte last)
    {
        var bytes = new byte[key.Data.Length + 1];
        key.Data.CopyTo(bytes);
        bytes[^1] = last;
        return IndexKey.FromOwnedArray(bytes);
    }

    private static bool TryGetInt32(BsonValue value, out int result)
    {
        var known = TryGetInt64(value, out var wide);
        result = value.Type == BsonType.Double ? (int)value.AsDouble : unchecked((int)wide);
        return known;
    }

    private static bool TryGetInt64(BsonValue value, out long result)
    {
        switch (value.Type)
        {
            case BsonType.Int32:  result = value.AsInt32; return true;
            case BsonType.Int64:  result = value.AsInt64; return true;
            case BsonType.Double: result = (long)value.AsDouble; return true;
            default:              result = 0; return false;
        }
    }
}
