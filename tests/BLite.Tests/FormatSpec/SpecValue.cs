using System.Buffers.Binary;
using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.Json.Nodes;

namespace BLite.Tests.FormatSpec;

/// <summary>
/// The language-neutral value notation of tests/format-fixtures, and the index keys of
/// RFC.md section 5.1.3. Written from the specification: it must not use any BLite type.
/// </summary>
internal static class SpecValue
{
    public static JsonObject Of(string type, JsonNode? value) => new() { [type] = value };
    public static JsonObject Int32(int v) => Of("int32", v);
    public static JsonObject Int64(long v) => Of("int64", v.ToString(CultureInfo.InvariantCulture));
    public static JsonObject Double(double v) => Of("double", DoubleText(v));
    public static JsonObject Decimal(decimal v) => Of("decimal", v.ToString(CultureInfo.InvariantCulture));
    public static JsonObject String(string v) => Of("string", v);
    public static JsonObject Bool(bool v) => Of("bool", v);
    public static JsonObject DateTime(long unixMs) => Of("dateTime", unixMs.ToString(CultureInfo.InvariantCulture));
    public static JsonObject DateTimeOffset(long unixMs, int offsetMinutes) => Of("dateTimeOffset",
        new JsonObject { ["utc"] = unixMs.ToString(CultureInfo.InvariantCulture), ["offsetMinutes"] = offsetMinutes });
    public static JsonObject ObjectId(ReadOnlySpan<byte> raw) => Of("objectId", Convert.ToHexString(raw));
    public static JsonObject Guid(string v) => Of("guid", v);
    public static JsonObject Binary(ReadOnlySpan<byte> v, byte subtype = 0) => Of("binary",
        new JsonObject { ["subtype"] = subtype, ["hex"] = Convert.ToHexString(v) });
    public static JsonObject Array(params JsonNode?[] items) => Of("array", new JsonArray(items));
    public static JsonObject Document(JsonObject fields) => Of("document", fields);

    public static string DoubleText(double v) =>
        double.IsNaN(v) ? "NaN"
        : double.IsPositiveInfinity(v) ? "Infinity"
        : double.IsNegativeInfinity(v) ? "-Infinity"
        : v.ToString("R", CultureInfo.InvariantCulture);

    public static double ParseDouble(string text) => text switch
    {
        "NaN" => double.NaN,
        "Infinity" => double.PositiveInfinity,
        "-Infinity" => double.NegativeInfinity,
        _ => double.Parse(text, CultureInfo.InvariantCulture),
    };

    // ── Index keys (RFC.md 5.1.3) ────────────────────────────────────────────

    /// <summary>The key of a value; <paramref name="dynamicFormat"/> selects KeyFormat 2.</summary>
    public static byte[] IndexKey(JsonNode? value, bool dynamicFormat)
    {
        if (value is null) return [0x00];
        var (type, v) = value.AsObject().First();
        switch (type)
        {
            case "int32":
                var i = v!.GetValue<int>();
                return dynamicFormat ? DoubleKey(i) : Int32Key(i);
            case "int64":
                var l = long.Parse(v!.GetValue<string>(), CultureInfo.InvariantCulture);
                return dynamicFormat ? ExactKey(l, 0) : Int64Key(l);
            case "double":
                return DoubleKey(ParseDouble(v!.GetValue<string>()));
            case "decimal":
                var (unscaled, scale) = ParseDecimal(v!.GetValue<string>());
                return dynamicFormat ? ExactKey(unscaled, scale) : DecimalKey(unscaled, scale);
            case "bool":
                return [0x02, v!.GetValue<bool>() ? (byte)1 : (byte)0];
            case "string":
                return [0x02, .. Encoding.UTF8.GetBytes(v!.GetValue<string>())];
            case "objectId":
                return [0x02, .. Convert.FromHexString(v!.GetValue<string>())];
            case "guid":
                return [0x02, .. GuidBytes(v!.GetValue<string>())];
            case "dateTime":
                return Int64Key(long.Parse(v!.GetValue<string>(), CultureInfo.InvariantCulture));
            case "dateTimeOffset":
                return Int64Key(long.Parse(v!["utc"]!.GetValue<string>(), CultureInfo.InvariantCulture));
            default:
                throw new NotSupportedException($"No index key for {type}.");
        }
    }

    private static byte[] Int32Key(int v)
    {
        var key = new byte[5];
        key[0] = 0x02;
        BinaryPrimitives.WriteUInt32BigEndian(key.AsSpan(1), (uint)v ^ 0x8000_0000u);
        return key;
    }

    private static byte[] Int64Key(long v)
    {
        var key = new byte[9];
        key[0] = 0x02;
        BinaryPrimitives.WriteUInt64BigEndian(key.AsSpan(1), (ulong)v ^ 0x8000_0000_0000_0000ul);
        return key;
    }

    private static byte[] DoubleKey(double v)
    {
        if (v == 0) v = 0.0; // -0.0 takes the key of +0.0
        var bits = double.IsNaN(v) ? 0xFFF8_0000_0000_0000ul : BitConverter.DoubleToUInt64Bits(v);
        bits = (bits >> 63) != 0 ? ~bits : bits | 0x8000_0000_0000_0000ul;
        var key = new byte[9];
        key[0] = 0x02;
        BinaryPrimitives.WriteUInt64BigEndian(key.AsSpan(1), bits);
        return key;
    }

    /// <summary>Key of unscaled / 10^scale in the decimal space (prefix 0x03).</summary>
    private static byte[] DecimalKey(BigInteger unscaled, int scale)
    {
        var key = new byte[18];
        key[0] = 0x03;
        if (unscaled.IsZero) { key[1] = 0x01; return key; }

        var digits = BigInteger.Abs(unscaled).ToString(CultureInfo.InvariantCulture);
        key[1] = 0x02;
        key[2] = (byte)(digits.Length - scale + 64);
        digits = digits.TrimEnd('0').PadRight(30, '0');
        for (int i = 0; i < 15; i++)
            key[3 + i] = (byte)((digits[2 * i] - '0') << 4 | (digits[2 * i + 1] - '0'));
        if (unscaled.Sign < 0)
        {
            key[1] = 0x00;
            for (int i = 2; i < key.Length; i++) key[i] = (byte)~key[i];
        }
        return key;
    }

    /// <summary>
    /// KeyFormat 2: the double key when a double holds the number exactly, otherwise the key of the
    /// largest double below it followed by the decimal key.
    /// </summary>
    private static byte[] ExactKey(BigInteger unscaled, int scale)
    {
        var text = unscaled.ToString(CultureInfo.InvariantCulture) + "E-" + scale.ToString(CultureInfo.InvariantCulture);
        var d = double.Parse(text, CultureInfo.InvariantCulture);
        var order = CompareExact(d, unscaled, scale);
        if (order == 0) return DoubleKey(d);
        if (order > 0) d = Math.BitDecrement(d);
        return [.. DoubleKey(d), .. DecimalKey(unscaled, scale)];
    }

    /// <summary>Compares a finite double with unscaled / 10^scale without rounding.</summary>
    private static int CompareExact(double d, BigInteger unscaled, int scale)
    {
        var bits = BitConverter.DoubleToInt64Bits(d);
        int exponent = (int)(bits >> 52 & 0x7FF);
        BigInteger mantissa = bits & 0xF_FFFF_FFFF_FFFF;
        if (exponent == 0) exponent = 1; else mantissa |= 1L << 52;
        if (bits < 0) mantissa = -mantissa;
        exponent -= 1075;
        var left = mantissa * BigInteger.Pow(10, scale);
        var right = unscaled;
        if (exponent > 0) left <<= exponent; else right <<= -exponent;
        return left.CompareTo(right);
    }

    private static (BigInteger Unscaled, int Scale) ParseDecimal(string text)
    {
        var point = text.IndexOf('.');
        return point < 0
            ? (BigInteger.Parse(text, CultureInfo.InvariantCulture), 0)
            : (BigInteger.Parse(text.Remove(point, 1), CultureInfo.InvariantCulture), text.Length - point - 1);
    }

    /// <summary>16 bytes: the first three groups little-endian, the last two in text order.</summary>
    private static byte[] GuidBytes(string text)
    {
        var b = Convert.FromHexString(text.Replace("-", ""));
        System.Array.Reverse(b, 0, 4);
        System.Array.Reverse(b, 4, 2);
        System.Array.Reverse(b, 6, 2);
        return b;
    }
}
