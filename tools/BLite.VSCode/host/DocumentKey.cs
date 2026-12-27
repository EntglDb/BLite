using System.Globalization;
using BLite.Bson;

namespace BLite.VSCode.Host;

/// <summary>Document ids as text that keeps their type: <c>"int:42"</c>, <c>"string:42"</c>.</summary>
public static class DocumentKey
{
    public static string Format(BsonId id) => id.Type switch
    {
        BsonIdType.ObjectId => "oid:" + id.AsObjectId(),
        BsonIdType.Int32 => "int:" + id.AsInt32().ToString(CultureInfo.InvariantCulture),
        BsonIdType.Int64 => "long:" + id.AsInt64().ToString(CultureInfo.InvariantCulture),
        BsonIdType.Guid => "guid:" + id.AsGuid().ToString("D"),
        BsonIdType.String => "string:" + id.AsString(),
        _ => throw new HostException(HostException.Invalid, "The document has no id."),
    };

    public static BsonId Parse(string key)
    {
        var separator = key.IndexOf(':');
        var value = key[(separator + 1)..];
        try
        {
            return key[..Math.Max(separator, 0)] switch
            {
                "oid" => new BsonId(new ObjectId(Convert.FromHexString(value))),
                "int" => new BsonId(int.Parse(value, CultureInfo.InvariantCulture)),
                "long" => new BsonId(long.Parse(value, CultureInfo.InvariantCulture)),
                "guid" => new BsonId(Guid.Parse(value)),
                "string" => new BsonId(value),
                _ => throw new FormatException(),
            };
        }
        catch (Exception ex) when (ex is FormatException or OverflowException or ArgumentException)
        {
            throw new HostException(HostException.BadRequest, $"'{key}' is not a document id.", ex);
        }
    }
}
