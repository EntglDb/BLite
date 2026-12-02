using System;
using System.Numerics;
using BLite.Bson;

namespace BLite.Core.Indexing;

/// <summary>
/// Keys of a <see cref="DynamicCollection"/> B-tree index, written in
/// <see cref="IndexMetadata.DynamicKeyFormat"/> (#254, #269).
/// <para>
/// Every number (Int32, Int64, Double, Decimal128) is keyed in one space ordered by exact numeric
/// value, so a bound of any numeric type finds values of every numeric type and an index-served sort
/// is numeric:
/// <list type="bullet">
/// <item>A Double, and an Int32, Int64 or Decimal128 that a double holds exactly, is keyed as
/// <see cref="IndexKey(double)"/> (big-endian, sign-flipped; -0.0 and +0.0 share a key, every NaN
/// takes one key below -Infinity), as typed indexes key doubles.</item>
/// <item>An Int64 or Decimal128 that no double holds exactly is keyed as the largest double below
/// it followed by its exact <see cref="IndexKey(decimal)"/> encoding. It sorts after that double and
/// before the next one, and keeps a key of its own: Int64 values above 2^53 that round to the same
/// double neither collide in a unique index nor match each other.</item>
/// </list>
/// Numerically equal values share a key whatever their BSON type (5, 5L, 5.0, 5.00m).
/// Boolean values are keyed as one byte (false before true). Other types are keyed as before.
/// </para>
/// </summary>
internal static class DynamicIndexKey
{
    // Appended to a double's key to bound every entry that starts with it: the exact suffixes start
    // with DecimalKeyPrefix, which sorts below PrefixUpperBound.
    private static readonly byte[] s_bucketEnd = { IndexKey.PrefixUpperBound };

    // Appended to a double's key to skip that double itself but keep the values just above it.
    private static readonly byte[] s_aboveExact = { IndexKey.DecimalKeyPrefix };

    private const long MaxExactInt64 = 1L << 53;

    /// <summary>The key of a stored value, or null for a type that is not indexed.</summary>
    public static IndexKey? FromBsonValue(BsonValue value) => value.Type switch
    {
        BsonType.Null       => IndexKey.NullSentinel,
        BsonType.Boolean    => BooleanKey(value.AsBoolean),
        BsonType.Int32      => new IndexKey((double)value.AsInt32),
        BsonType.Int64      => Int64Key(value.AsInt64),
        BsonType.Double     => new IndexKey(value.AsDouble),
        BsonType.Decimal128 => ExactKey(value.AsDecimal),
        BsonType.String     => new IndexKey(value.AsString),
        BsonType.ObjectId   => new IndexKey(value.AsObjectId),
        // Keyed by instant, not offset, for DateTimeOffset too: the offset must not perturb range-scan
        // ordering, only how the value is displayed once read back.
        BsonType.DateTime or BsonType.DateTimeOffset => new IndexKey(value.AsDateTimeOffset.ToUnixTimeMilliseconds()),
        _ => null
    };

    /// <summary>
    /// The key BLite 5.3 and earlier gave a stored value (doubles as their little-endian bytes, each
    /// numeric type in its own encoding, no Decimal128 or Boolean keys). Used only to recognise an
    /// index those versions wrote.
    /// </summary>
    public static IndexKey? LegacyFromBsonValue(BsonValue value) => value.Type switch
    {
        BsonType.Null     => IndexKey.NullSentinel,
        BsonType.Int32    => new IndexKey(value.AsInt32),
        BsonType.Int64    => new IndexKey(value.AsInt64),
        BsonType.String   => new IndexKey(value.AsString),
        BsonType.ObjectId => new IndexKey(value.AsObjectId),
        BsonType.Double   => new IndexKey(BitConverter.GetBytes(value.AsDouble)),
        BsonType.DateTime or BsonType.DateTimeOffset => new IndexKey(value.AsDateTimeOffset.ToUnixTimeMilliseconds()),
        _ => null
    };

    /// <summary>
    /// The key of a query bound, encoded like the stored values. The range between two such keys
    /// holds exactly the values between the bounds in numeric order, whatever their numeric types.
    /// </summary>
    public static IndexKey FromObject(object bound) => bound switch
    {
        int i => new IndexKey((double)i),
        long l => Int64Key(l),
        double d => new IndexKey(d),
        decimal m => ExactKey(m),
        bool b => BooleanKey(b),
        _ => NonNumericKey(bound)
    };

    /// <summary>
    /// The lowest key a BLQL range scan must start from to find every value at or above
    /// <paramref name="bound"/> as <c>BsonValueComparer</c> compares them. The comparer compares a
    /// Double with another number through <c>double</c>, so an Int64 or Decimal128 that rounds to a
    /// Double bound is equal to it although its exact key lies just below or above. The range may
    /// include such values that the comparer does not match either; BLQL's residual filter drops them.
    /// </summary>
    public static IndexKey LowerBound(object bound)
    {
        switch (bound)
        {
            case double d:
                // A value just below d whose conversion rounds up to d is keyed after the double
                // below d: start right after that double's own key.
                d = Normalize(d);
                if (double.IsNaN(d) || double.IsNegativeInfinity(d)) return new IndexKey(d);
                return Concat(new IndexKey(NextDown(d)), s_aboveExact);
            case long l when l < -MaxExactInt64 || l > MaxExactInt64:
                return ExactLowerBound(l, (double)l);
            case decimal m:
                return ExactLowerBound(m, (double)m);
            default:
                return FromObject(bound);
        }
    }

    /// <summary>
    /// The highest key a BLQL range scan must reach to find every value at or below
    /// <paramref name="bound"/> as <c>BsonValueComparer</c> compares them (see <see cref="LowerBound"/>).
    /// </summary>
    public static IndexKey UpperBound(object bound)
    {
        switch (bound)
        {
            case double d:
                // Every value that converts to d, including those keyed after d itself.
                return Concat(new IndexKey(Normalize(d)), s_bucketEnd);
            case long l when l < -MaxExactInt64 || l > MaxExactInt64:
                return ExactUpperBound(l, (double)l);
            case decimal m:
                return ExactUpperBound(m, (double)m);
            default:
                return FromObject(bound);
        }
    }

    /// <summary>The key BLite 5.3 gave a bound, for an index still in that format.</summary>
    public static IndexKey LegacyFromObject(object bound) => bound switch
    {
        int i => new IndexKey(i),
        long l => new IndexKey(l),
        double d => new IndexKey(BitConverter.GetBytes(d)),
        _ => NonNumericKey(bound)
    };

    private static IndexKey NonNumericKey(object value) => value switch
    {
        DBNull => IndexKey.NullSentinel, // explicit null equality query
        string s => new IndexKey(s),
        ObjectId oid => new IndexKey(oid),
        Guid g => new IndexKey(g),
        BsonId bid => new IndexKey(bid.ToBytes()),
        // Keyed like the stored values: the instant in Unix milliseconds, a DateTime converted to
        // UTC the way the BSON writer converts it (#270).
        DateTime dt => new IndexKey(new DateTimeOffset(dt.ToUniversalTime()).ToUnixTimeMilliseconds()),
        DateTimeOffset dto => new IndexKey(dto.ToUnixTimeMilliseconds()),
        _ => throw new ArgumentException($"Cannot create IndexKey from type {value.GetType().Name}")
    };

    private static IndexKey BooleanKey(bool value) => new IndexKey(new[] { value ? (byte)1 : (byte)0 });

    private static IndexKey Int64Key(long value)
        => value >= -MaxExactInt64 && value <= MaxExactInt64 ? new IndexKey((double)value) : ExactKey(value);

    private static IndexKey ExactKey(decimal value)
    {
        var floor = FloorToDouble(value, out var exact);
        return exact ? new IndexKey(floor) : Concat(new IndexKey(floor), new IndexKey(value).Data);
    }

    // An Int64 or Decimal128 bound b. Against another exact number the comparer compares exactly,
    // which the key order follows; against a Double it compares (double)b. So the scan starts at b's
    // own key, or at (double)b when that conversion rounded down, to include the Double equal to it.
    private static IndexKey ExactLowerBound(decimal value, double converted)
    {
        var floor = FloorToDouble(value, out var exact);
        if (exact || converted <= floor) return new IndexKey(Math.Min(converted, floor));
        return Concat(new IndexKey(floor), new IndexKey(value).Data);
    }

    // The scan ends at b's own key, or at (double)b when that conversion rounded up.
    private static IndexKey ExactUpperBound(decimal value, double converted)
    {
        var floor = FloorToDouble(value, out var exact);
        if (exact || converted > floor) return new IndexKey(Math.Max(converted, floor));
        return Concat(new IndexKey(floor), new IndexKey(value).Data);
    }

    /// <summary>The largest double not above <paramref name="value"/>; <paramref name="exact"/> when equal to it.</summary>
    private static double FloorToDouble(decimal value, out bool exact)
    {
        var d = (double)value;
        var cmp = CompareExact(value, d);
        while (cmp < 0)
        {
            d = NextDown(d);
            cmp = CompareExact(value, d);
        }
        while (cmp > 0)
        {
            var up = NextUp(d);
            var upCmp = CompareExact(value, up);
            if (upCmp < 0) break;
            d = up;
            cmp = upCmp;
        }
        exact = cmp == 0;
        return Normalize(d);
    }

    /// <summary>The sign of <paramref name="m"/> - <paramref name="d"/>, computed exactly (<paramref name="d"/> finite).</summary>
    private static int CompareExact(decimal m, double d)
    {
        int signM = m > 0m ? 1 : m < 0m ? -1 : 0;
        int signD = d > 0 ? 1 : d < 0 ? -1 : 0;
        if (signM != signD || signM == 0) return signM.CompareTo(signD);

        // |m| = n / 10^scale, |d| = mantissa * 2^exponent.
        var parts = decimal.GetBits(m);
        var n = ((BigInteger)(uint)parts[2] << 64) | ((BigInteger)(uint)parts[1] << 32) | (uint)parts[0];
        int scale = (parts[3] >> 16) & 0xFF;

        long bits = BitConverter.DoubleToInt64Bits(d);
        int biased = (int)((bits >> 52) & 0x7FF);
        long fraction = bits & 0xF_FFFF_FFFF_FFFFL;
        BigInteger mantissa = biased == 0 ? fraction : fraction | (1L << 52);
        int exponent = biased == 0 ? -1074 : biased - 1075;

        var left = n;
        var right = mantissa * BigInteger.Pow(10, scale);
        if (exponent >= 0) right <<= exponent;
        else left <<= -exponent;

        int magnitude = left.CompareTo(right);
        return signM > 0 ? magnitude : -magnitude;
    }

    private static double Normalize(double d) => d == 0 ? 0.0 : d;

    private static double NextUp(double d)
    {
        if (double.IsNaN(d) || double.IsPositiveInfinity(d)) return d;
        if (d == 0) return double.Epsilon;
        long bits = BitConverter.DoubleToInt64Bits(d);
        return BitConverter.Int64BitsToDouble(d > 0 ? bits + 1 : bits - 1);
    }

    private static double NextDown(double d) => -NextUp(-d);

    private static IndexKey Concat(IndexKey head, ReadOnlySpan<byte> tail)
    {
        var bytes = new byte[head.Data.Length + tail.Length];
        head.Data.CopyTo(bytes);
        tail.CopyTo(bytes.AsSpan(head.Data.Length));
        return IndexKey.FromOwnedArray(bytes);
    }
}
