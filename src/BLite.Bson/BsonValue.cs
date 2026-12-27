using System;
using System.Collections.Generic;
using System.Text;

namespace BLite.Bson;

/// <summary>
/// Represents a polymorphic BSON value for dynamic/server mode.
/// Wraps any supported BSON type in a single struct without boxing for primitives.
/// </summary>
public readonly struct BsonValue : IEquatable<BsonValue>
{
    private readonly BsonType _type;
    private readonly double _numericValue;   // Holds int (widened), long (bits), double
    private readonly object? _refValue;      // Holds string, byte[], BsonDocument, List<BsonValue>, ObjectId (boxed), Guid (boxed), decimal (boxed)

    /// <summary>The BSON type of this value.</summary>
    public BsonType Type => _type;

    /// <summary>Returns true if this value is null or default.</summary>
    public bool IsNull => _type == BsonType.Null || _type == BsonType.EndOfDocument;

    #region Constructors

    private BsonValue(BsonType type, double numericValue = 0, object? refValue = null)
    {
        _type = type;
        _numericValue = numericValue;
        _refValue = refValue;
    }

    #endregion

    #region Factory methods

    public static BsonValue Null => new(BsonType.Null);

    public static BsonValue FromInt32(int value) => new(BsonType.Int32, value);
    public static BsonValue FromInt64(long value) => new(BsonType.Int64, BitConverter.Int64BitsToDouble(value));
    public static BsonValue FromDouble(double value) => new(BsonType.Double, value);
    public static BsonValue FromDecimal(decimal value) => new(BsonType.Decimal128, refValue: value);
    public static BsonValue FromString(string value) => new(BsonType.String, refValue: value ?? throw new ArgumentNullException(nameof(value)));
    public static BsonValue FromBoolean(bool value) => new(BsonType.Boolean, value ? 1 : 0);
    public static BsonValue FromObjectId(ObjectId value) => new(BsonType.ObjectId, refValue: value);
    public static BsonValue FromDateTime(DateTime value) => new(BsonType.DateTime, BitConverter.Int64BitsToDouble(new DateTimeOffset(value.ToUniversalTime()).ToUnixTimeMilliseconds()));

    /// <summary>
    /// Tagged <see cref="BsonType.DateTimeOffset"/>, not <see cref="BsonType.DateTime"/>, so the
    /// offset survives a round-trip through <see cref="WriteTo"/>/<see cref="ReadFrom"/> instead of
    /// being silently normalised to UTC. The offset itself rides in <c>_refValue</c> (boxed
    /// <see cref="short"/> minutes) since <c>_numericValue</c> already holds the packed instant.
    /// </summary>
    public static BsonValue FromDateTimeOffset(DateTimeOffset value) =>
        new(BsonType.DateTimeOffset, BitConverter.Int64BitsToDouble(value.ToUnixTimeMilliseconds()), (short)value.Offset.TotalMinutes);
    public static BsonValue FromGuid(Guid value) => new(BsonType.String, refValue: value.ToString());
    public static BsonValue FromBinary(byte[] value) => new(BsonType.Binary, refValue: value ?? throw new ArgumentNullException(nameof(value)));
    public static BsonValue FromDocument(BsonDocument value) => new(BsonType.Document, refValue: value ?? throw new ArgumentNullException(nameof(value)));
    public static BsonValue FromArray(List<BsonValue> value) => new(BsonType.Array, refValue: value ?? throw new ArgumentNullException(nameof(value)));
    public static BsonValue FromCoordinates((double Lat, double Lon) value) => new(BsonType.Array, refValue: new double[] { value.Lat, value.Lon });

    #endregion

    #region Implicit conversions

    public static implicit operator BsonValue(int value) => FromInt32(value);
    public static implicit operator BsonValue(long value) => FromInt64(value);
    public static implicit operator BsonValue(double value) => FromDouble(value);
    public static implicit operator BsonValue(decimal value) => FromDecimal(value);
    public static implicit operator BsonValue(string value) => FromString(value);
    public static implicit operator BsonValue(bool value) => FromBoolean(value);
    public static implicit operator BsonValue(ObjectId value) => FromObjectId(value);
    public static implicit operator BsonValue(DateTime value) => FromDateTime(value);

    #endregion

    #region Value accessors

    public int AsInt32 => _type == BsonType.Int32
        ? (int)_numericValue
        : throw new InvalidOperationException($"BsonValue is {_type}, not Int32");

    public long AsInt64 => _type switch
    {
        BsonType.Int32 => (long)_numericValue,
        BsonType.Int64 => BitConverter.DoubleToInt64Bits(_numericValue),
        _ => throw new InvalidOperationException($"BsonValue is {_type}, not Int64")
    };

    public double AsDouble => _type switch
    {
        BsonType.Double => _numericValue,
        BsonType.Int32 => _numericValue,
        BsonType.Int64 => (double)BitConverter.DoubleToInt64Bits(_numericValue),
        _ => throw new InvalidOperationException($"BsonValue is {_type}, not Double")
    };

    public decimal AsDecimal => _type == BsonType.Decimal128 && _refValue is decimal d
        ? d
        : throw new InvalidOperationException($"BsonValue is {_type}, not Decimal128");

    public Guid AsGuid => _type == BsonType.String && _refValue is string s && Guid.TryParse(s, out var g)
        ? g
        : throw new InvalidOperationException($"BsonValue is {_type}, not a valid Guid string");

    public int AsTimestamp => _type == BsonType.Timestamp
        ? (int)_numericValue
        : throw new InvalidOperationException($"BsonValue is {_type}, not Timestamp");

    public string AsString => _type == BsonType.String && _refValue is string s
        ? s
        : throw new InvalidOperationException($"BsonValue is {_type}, not String");

    public bool AsBoolean => _type == BsonType.Boolean
        ? _numericValue != 0
        : throw new InvalidOperationException($"BsonValue is {_type}, not Boolean");

    public ObjectId AsObjectId => _type == BsonType.ObjectId && _refValue is ObjectId oid
        ? oid
        : throw new InvalidOperationException($"BsonValue is {_type}, not ObjectId");

    public DateTime AsDateTime => _type switch
    {
        BsonType.DateTime or BsonType.DateTimeOffset =>
            DateTimeOffset.FromUnixTimeMilliseconds(BitConverter.DoubleToInt64Bits(_numericValue)).UtcDateTime,
        _ => throw new InvalidOperationException($"BsonValue is {_type}, not DateTime")
    };

    /// <summary>
    /// For <see cref="BsonType.DateTime"/> (a value written before offsets were tracked, or a plain
    /// <see cref="DateTime"/> field) the offset is unknown and comes back as 0 (UTC). For
    /// <see cref="BsonType.DateTimeOffset"/> the original offset (boxed in <c>_refValue</c>) is
    /// restored via <see cref="DateTimeOffset.ToOffset"/>, which re-expresses the same instant -
    /// it does not shift it.
    /// </summary>
    public DateTimeOffset AsDateTimeOffset => _type switch
    {
        BsonType.DateTimeOffset =>
            DateTimeOffset.FromUnixTimeMilliseconds(BitConverter.DoubleToInt64Bits(_numericValue))
                .ToOffset(TimeSpan.FromMinutes((short)_refValue!)),
        BsonType.DateTime =>
            DateTimeOffset.FromUnixTimeMilliseconds(BitConverter.DoubleToInt64Bits(_numericValue)),
        _ => throw new InvalidOperationException($"BsonValue is {_type}, not DateTime")
    };

    public byte[] AsBinary => _type == BsonType.Binary && _refValue is byte[] b
        ? b
        : throw new InvalidOperationException($"BsonValue is {_type}, not Binary");

    public BsonDocument AsDocument => _type == BsonType.Document && _refValue is BsonDocument doc
        ? doc
        : throw new InvalidOperationException($"BsonValue is {_type}, not Document");

    public List<BsonValue> AsArray => _type == BsonType.Array && _refValue is List<BsonValue> arr
        ? arr
        : throw new InvalidOperationException($"BsonValue is {_type}, not Array");

    public (double Lat, double Lon) AsCoordinates
    {
        get
        {
            if (_type == BsonType.Array && _refValue is double[] arr && arr.Length == 2)
                return (arr[0], arr[1]);
            // Documents round-tripped through ReadArray store elements as List<BsonValue>
            if (_type == BsonType.Array && _refValue is List<BsonValue> list && list.Count == 2 && list[0].IsDouble && list[1].IsDouble)
                return (list[0].AsDouble, list[1].AsDouble);
            throw new InvalidOperationException($"BsonValue is {_type}, not Coordinates");
        }
    }

    public bool IsString => Type == BsonType.String;
    public bool IsInt32 => Type == BsonType.Int32;
    public bool IsInt64 => Type == BsonType.Int64;
    public bool IsDouble => Type == BsonType.Double;
    public bool IsBoolean => Type == BsonType.Boolean;
    public bool IsDateTime => Type == BsonType.DateTime;
    public bool IsDateTimeOffset => Type == BsonType.DateTimeOffset;
    public bool IsDecimal => Type == BsonType.Decimal128;
    public bool IsBinary => Type == BsonType.Binary;
    public bool IsObjectId => Type == BsonType.ObjectId;
    public bool IsDocument => Type == BsonType.Document;
    public bool IsArray => Type == BsonType.Array;
    public bool IsTimestamp => Type == BsonType.Timestamp;
    public bool IsGuid => Type == BsonType.String && _refValue is string s && Guid.TryParse(s, out _);
    public bool IsCoordinates => Type == BsonType.Array && _refValue is double[] arr && arr.Length == 2
        || Type == BsonType.Array && _refValue is List<BsonValue> list && list.Count == 2 && list[0].IsDouble && list[1].IsDouble;


    #endregion

    #region BSON I/O

    /// <summary>
    /// Writes this value as a named BSON element.
    /// </summary>
    public void WriteTo(ref BsonSpanWriter writer, string fieldName)
    {
        switch (_type)
        {
            case BsonType.Int32:
                writer.WriteInt32(fieldName, (int)_numericValue);
                break;
            case BsonType.Int64:
                writer.WriteInt64(fieldName, BitConverter.DoubleToInt64Bits(_numericValue));
                break;
            case BsonType.Double:
                writer.WriteDouble(fieldName, _numericValue);
                break;
            case BsonType.Decimal128:
                writer.WriteDecimal128(fieldName, (decimal)_refValue!);
                break;
            case BsonType.String:
                writer.WriteString(fieldName, (string)_refValue!);
                break;
            case BsonType.Boolean:
                writer.WriteBoolean(fieldName, _numericValue != 0);
                break;
            case BsonType.ObjectId:
                writer.WriteObjectId(fieldName, (ObjectId)_refValue!);
                break;
            case BsonType.DateTime:
                var dt = DateTimeOffset.FromUnixTimeMilliseconds(BitConverter.DoubleToInt64Bits(_numericValue)).UtcDateTime;
                writer.WriteDateTime(fieldName, dt);
                break;
            case BsonType.DateTimeOffset:
                writer.WriteDateTimeOffset(fieldName, AsDateTimeOffset);
                break;
            case BsonType.Binary:
                writer.WriteBinary(fieldName, (byte[])_refValue!);
                break;
            case BsonType.Null:
                writer.WriteNull(fieldName);
                break;
            case BsonType.Array when _refValue is double[] { Length: 2 } point:
                writer.WriteCoordinates(fieldName, (point[0], point[1]));
                break;
            case BsonType.Array when _refValue is List<BsonValue> arr:
                var arrPos = writer.BeginArray(fieldName);
                for (int i = 0; i < arr.Count; i++)
                {
                    arr[i].WriteToArray(ref writer, i);
                }
                writer.EndArray(arrPos);
                break;
            case BsonType.Document when _refValue is BsonDocument doc:
                // Nested document: write raw bytes
                var docPos = writer.BeginDocument(fieldName);
                doc.WriteFieldsTo(ref writer);
                writer.EndDocument(docPos);
                break;
            default:
                throw new NotSupportedException($"Cannot write BsonValue of type {_type}");
        }
    }

    /// <summary>
    /// Writes this value as an element inside a BSON array using a raw positional index.
    /// Does NOT use the key dictionary.
    /// </summary>
    public void WriteToArray(ref BsonSpanWriter writer, int index)
    {
        switch (_type)
        {
            case BsonType.Int32:
                writer.WriteArrayInt32(index, (int)_numericValue);
                break;
            case BsonType.Int64:
                writer.WriteArrayInt64(index, BitConverter.DoubleToInt64Bits(_numericValue));
                break;
            case BsonType.Double:
                writer.WriteArrayDouble(index, _numericValue);
                break;
            case BsonType.Decimal128:
                writer.WriteArrayDecimal128(index, (decimal)_refValue!);
                break;
            case BsonType.String:
                writer.WriteArrayString(index, (string)_refValue!);
                break;
            case BsonType.Boolean:
                writer.WriteArrayBoolean(index, _numericValue != 0);
                break;
            case BsonType.ObjectId:
                writer.WriteArrayObjectId(index, (ObjectId)_refValue!);
                break;
            case BsonType.DateTime:
                writer.WriteArrayDateTime(index, DateTimeOffset.FromUnixTimeMilliseconds(BitConverter.DoubleToInt64Bits(_numericValue)).UtcDateTime);
                break;
            case BsonType.DateTimeOffset:
                writer.WriteArrayDateTimeOffset(index, AsDateTimeOffset);
                break;
            case BsonType.Null:
                writer.WriteArrayNull(index);
                break;
            case BsonType.Array when _refValue is double[] { Length: 2 } point:
                FromArray([FromDouble(point[0]), FromDouble(point[1])]).WriteToArray(ref writer, index);
                break;
            case BsonType.Array when _refValue is List<BsonValue> arr:
                writer.WriteArrayElementHeader(BsonType.Array, index);
                var innerPos = writer.WriteDocumentSizePlaceholder();
                for (int i = 0; i < arr.Count; i++)
                {
                    arr[i].WriteToArray(ref writer, i);
                }
                writer.EndArray(innerPos);
                break;
            case BsonType.Document when _refValue is BsonDocument doc:
                var docPos = writer.BeginArrayDocument(index);
                doc.WriteFieldsTo(ref writer);
                writer.EndDocument(docPos);
                break;
            default:
                throw new NotSupportedException($"Cannot write BsonValue of type {_type} to array");
        }
    }

    /// <summary>
    /// Reads a BsonValue from a reader given the BSON type.
    /// </summary>
    public static BsonValue ReadFrom(ref BsonSpanReader reader, BsonType type)
    {
        return type switch
        {
            BsonType.Int32 => FromInt32(reader.ReadInt32()),
            BsonType.Int64 => FromInt64(reader.ReadInt64()),
            BsonType.Double => FromDouble(reader.ReadDouble()),
            BsonType.Decimal128 => FromDecimal(reader.ReadDecimal128()),
            BsonType.String => FromString(reader.ReadString()),
            BsonType.Boolean => FromBoolean(reader.ReadBoolean()),
            BsonType.ObjectId => FromObjectId(reader.ReadObjectId()),
            // Must stay tagged BsonType.DateTime, matching the wire tag just read - not
            // FromDateTimeOffset, which now tags BsonType.DateTimeOffset. Using it here would flip
            // the in-memory type for every plain DateTime field (and every legacy DateTimeOffset
            // value still under the old tag), so a later WriteTo would silently re-emit it in the
            // new 10-byte layout even though nothing about its offset was actually recovered.
            BsonType.DateTime => FromDateTime(reader.ReadDateTime()),
            BsonType.DateTimeOffset => FromDateTimeOffset(reader.ReadDateTimeOffset(BsonType.DateTimeOffset)),
            BsonType.Null => Null,
            BsonType.Binary => FromBinary(reader.ReadBinary(out _).ToArray()),
            BsonType.Array => ReadArray(ref reader),
            BsonType.Document => ReadNestedDocument(ref reader),
            _ => throw new NotSupportedException($"BsonType {type} is not supported in BsonValue")
        };
    }

    private static BsonValue ReadArray(ref BsonSpanReader reader)
    {
        var list = new List<BsonValue>();
        reader.ReadDocumentSize(); // array size
        while (reader.Remaining > 0)
        {
            var elemType = reader.ReadBsonType();
            if (elemType == BsonType.EndOfDocument) break;
            reader.SkipArrayKey(); // positional index — value always discarded; works for both keymap and raw uint16 encoding
            list.Add(ReadFrom(ref reader, elemType));
        }
        return FromArray(list);
    }

    private static BsonValue ReadNestedDocument(ref BsonSpanReader reader)
    {
        var docSize = reader.PeekInt32();
        var docData = reader.RemainingBytes()[..docSize].ToArray();
        // Advance reader past the subdocument
        for (int i = 0; i < docSize; i++) reader.ReadByte();
        return FromDocument(new BsonDocument(docData, reader.Keys));
    }

    #endregion

    #region Equality

    public bool Equals(BsonValue other)
    {
        if (_type != other._type) return false;
        return _type switch
        {
            // Int32 and Boolean are stored as exact small doubles; `==` is exact for them.
            BsonType.Int32 or BsonType.Boolean => _numericValue == other._numericValue,
            // Int64, DateTime and DateTimeOffset are stored as the *bits* of a long reinterpreted as a
            // double (see FromInt64). Those bits must be compared as a long, never as a double: every
            // long in [-(2^52 - 1), -1] (and every pre-1970 instant) is a NaN bit pattern, and a NaN is
            // not `==` to itself; 0 and long.MinValue are +0.0 and -0.0, which are `==`.
            BsonType.Int64 or BsonType.DateTime => StoredBits == other.StoredBits,
            // Unlike DateTimeOffset.Equals (instant-only), the offset is treated as significant here:
            // it's the whole reason this type exists, so two values landing on the same instant but
            // written with a different offset are NOT the same BsonValue. Keeps this consistent with
            // GetHashCode, which combines both the instant bits and _refValue (the boxed offset).
            BsonType.DateTimeOffset => StoredBits == other.StoredBits && (short)_refValue! == (short)other._refValue!,
            // Double is the one type that really holds a double. double.Equals, not `==`: a NaN equals
            // a NaN and -0.0 equals +0.0, so a value equals itself and agrees with double.GetHashCode.
            BsonType.Double => _numericValue.Equals(other._numericValue),
            BsonType.String => string.Equals((string?)_refValue, (string?)other._refValue, StringComparison.Ordinal),
            BsonType.ObjectId => Equals(_refValue, other._refValue),
            BsonType.Null => true,
            _ => ReferenceEquals(_refValue, other._refValue) || Equals(_refValue, other._refValue)
        };
    }

    /// <summary>The long whose bits <c>_numericValue</c> carries (Int64, DateTime, DateTimeOffset).</summary>
    private long StoredBits => BitConverter.DoubleToInt64Bits(_numericValue);

    public override bool Equals(object? obj) => obj is BsonValue other && Equals(other);

    public override int GetHashCode() => _type switch
    {
        // Hash the long, not the double: double.GetHashCode folds every NaN bit pattern into one
        // value, so hashing the double would send every negative long into a single bucket.
        BsonType.Int64 or BsonType.DateTime or BsonType.DateTimeOffset => HashCode.Combine(_type, StoredBits, _refValue),
        _ => HashCode.Combine(_type, _numericValue, _refValue)
    };

    public static bool operator ==(BsonValue left, BsonValue right) => left.Equals(right);
    public static bool operator !=(BsonValue left, BsonValue right) => !left.Equals(right);

    #endregion

    public override string ToString()
    {
        return _type switch
        {
            BsonType.Int32 => ((int)_numericValue).ToString(),
            BsonType.Int64 => BitConverter.DoubleToInt64Bits(_numericValue).ToString(),
            BsonType.Double => _numericValue.ToString(),
            BsonType.String => $"\"{_refValue}\"",
            BsonType.Boolean => (_numericValue != 0).ToString(),
            BsonType.ObjectId => _refValue?.ToString() ?? "(null)",
            BsonType.DateTime => AsDateTime.ToString("O"),
            BsonType.DateTimeOffset => AsDateTimeOffset.ToString("O"),
            BsonType.Null => "null",
            _ => $"({_type})"
        };
    }
}
