using System.Globalization;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using BLite.Bson;

namespace BLite.VSCode.Host;

/// <summary>
/// Converts documents to the JSON shown in the editor and back without losing their BSON types.
/// <para>
/// JSON has fewer types than BSON: a decimal, a date or an ObjectId is just a number or a string.
/// So a document is never rebuilt from its JSON alone. A value whose JSON did not change keeps the
/// stored value, and a changed one is converted to the type the stored value has. To choose a type
/// explicitly, write a wrapper such as <c>{"$decimal": "19.90"}</c> (see <see cref="s_wrappers"/>).
/// </para>
/// </summary>
public static class BsonJson
{
    private static readonly JsonWriterOptions s_indented = new()
    {
        Indented = true,
        NewLine = "\n",
        // Readable text instead of \u escapes; this JSON is never embedded in HTML.
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
    };

    private static readonly JsonWriterOptions s_compact = s_indented with { Indented = false };

    private static readonly Dictionary<string, BsonType> s_wrappers = new(StringComparer.Ordinal)
    {
        ["$oid"] = BsonType.ObjectId,
        ["$date"] = BsonType.DateTime,
        ["$dateOffset"] = BsonType.DateTimeOffset,
        ["$decimal"] = BsonType.Decimal128,
        ["$double"] = BsonType.Double,
        ["$int"] = BsonType.Int32,
        ["$long"] = BsonType.Int64,
        ["$binary"] = BsonType.Binary,
        ["$string"] = BsonType.String,
    };

    // ── BSON → JSON ──────────────────────────────────────────────────────────

    public static string ToJson(BsonDocument document, bool indented = true)
        => Write(indented, writer => WriteDocument(writer, document));

    public static string ToJson(BsonValue value)
        => Write(indented: false, writer => WriteValue(writer, value));

    private static string Write(bool indented, Action<Utf8JsonWriter> write)
    {
        using var buffer = new MemoryStream();
        using (var writer = new Utf8JsonWriter(buffer, indented ? s_indented : s_compact))
            write(writer);
        return Encoding.UTF8.GetString(buffer.GetBuffer(), 0, (int)buffer.Length);
    }

    public static void WriteDocument(Utf8JsonWriter writer, BsonDocument document)
    {
        writer.WriteStartObject();
        foreach (var (name, value) in document.EnumerateFields())
        {
            writer.WritePropertyName(name);
            WriteValue(writer, value);
        }
        writer.WriteEndObject();
    }

    private static void WriteValue(Utf8JsonWriter writer, BsonValue value)
    {
        switch (value.Type)
        {
            case BsonType.Boolean:
                writer.WriteBooleanValue(value.AsBoolean);
                break;
            case BsonType.Int32:
                writer.WriteNumberValue(value.AsInt32);
                break;
            case BsonType.Int64:
                writer.WriteNumberValue(value.AsInt64);
                break;
            case BsonType.Double when !double.IsFinite(value.AsDouble):
                writer.WriteStartObject();
                writer.WriteString("$double", value.AsDouble.ToString(CultureInfo.InvariantCulture));
                writer.WriteEndObject();
                break;
            case BsonType.Double:
                // "600.0" rather than "600", so that it reads as a floating-point number.
                var text = value.AsDouble.ToString("R", CultureInfo.InvariantCulture);
                writer.WriteRawValue(text.AsSpan().ContainsAny('.', 'E') ? text : text + ".0");
                break;
            case BsonType.Decimal128:
                writer.WriteNumberValue(value.AsDecimal);
                break;
            case BsonType.String:
                writer.WriteStringValue(value.AsString);
                break;
            case BsonType.DateTime:
                writer.WriteStringValue(FormatDate(value.AsDateTime));
                break;
            case BsonType.DateTimeOffset:
                writer.WriteStringValue(FormatDate(value.AsDateTimeOffset));
                break;
            case BsonType.ObjectId:
                writer.WriteStringValue(value.AsObjectId.ToString());
                break;
            case BsonType.Binary:
                writer.WriteBase64StringValue(value.AsBinary);
                break;
            case BsonType.Array when value.IsCoordinates:
                var (latitude, longitude) = value.AsCoordinates;
                writer.WriteStartArray();
                writer.WriteNumberValue(latitude);
                writer.WriteNumberValue(longitude);
                writer.WriteEndArray();
                break;
            case BsonType.Array:
                writer.WriteStartArray();
                foreach (var item in value.AsArray) WriteValue(writer, item);
                writer.WriteEndArray();
                break;
            case BsonType.Document:
                WriteDocument(writer, value.AsDocument);
                break;
            default:
                writer.WriteNullValue();
                break;
        }
    }

    private static string FormatDate(DateTime date)
        => date.ToUniversalTime().ToString("yyyy-MM-dd'T'HH:mm:ss.FFFFFFF'Z'", CultureInfo.InvariantCulture);

    private static string FormatDate(DateTimeOffset date)
        => date.ToString("yyyy-MM-dd'T'HH:mm:ss.FFFFFFFzzz", CultureInfo.InvariantCulture);

    // ── JSON → BSON ──────────────────────────────────────────────────────────

    /// <summary>Creates a document from field values, registering the field names it needs.</summary>
    public delegate BsonDocument DocumentFactory(string[] fieldNames, Action<BsonDocumentBuilder> build);

    /// <summary>
    /// Reads the object <paramref name="json"/> as a document.
    /// </summary>
    /// <param name="reference">
    /// The stored document being edited or, for a new one, another document of the collection.
    /// </param>
    /// <param name="strict">
    /// Whether a value that does not fit the type it has in <paramref name="reference"/> is an
    /// error (editing) or gets the type its JSON suggests (a new document, where the reference is
    /// only a hint).
    /// </param>
    /// <param name="id">The id to store, or <c>null</c> to leave it out.</param>
    public static BsonDocument ToDocument(JsonElement json, BsonDocument? reference, bool strict, BsonId? id, DocumentFactory create)
        => new Reader(strict, create).ReadDocument(json, reference, id, "");

    /// <summary>Reads one value, with <paramref name="reference"/> as in <see cref="ToDocument"/>.</summary>
    public static BsonValue ToValue(JsonElement json, BsonValue? reference, string path, DocumentFactory create)
        => new Reader(Strict: true, create).ReadValue(json, reference, path);

    /// <summary>Reads a value with an explicit type, such as <c>{"$date": "2026-01-31"}</c>.</summary>
    public static bool TryReadWrapped(JsonElement json, string path, out BsonValue value)
    {
        value = default;
        if (!TryUnwrap(json, out var type, out var inner)) return false;
        value = Reader.Convert(inner, type, path);
        return true;
    }

    public static bool TryConvert(JsonElement json, BsonType type, out BsonValue value)
    {
        try
        {
            value = Reader.Convert(json, type, "");
            return true;
        }
        catch (HostException)
        {
            value = default;
            return false;
        }
    }

    /// <summary>Reads the <c>_id</c> of a new document as an id of the collection's type.</summary>
    public static BsonId ToId(JsonElement json, BsonIdType type)
    {
        if (TryUnwrap(json, out _, out var inner)) json = inner;
        try
        {
            switch (type)
            {
                case BsonIdType.Int32 when json.TryGetInt32Safe(out var number):
                    return new BsonId(number);
                case BsonIdType.Int64 when json.TryGetInt64Safe(out var number):
                    return new BsonId(number);
                case BsonIdType.String when json.ValueKind == JsonValueKind.String:
                    return new BsonId(json.GetString()!);
                case BsonIdType.Guid when json.ValueKind == JsonValueKind.String:
                    return new BsonId(Guid.Parse(json.GetString()!));
                case BsonIdType.ObjectId when json.ValueKind == JsonValueKind.String:
                    return new BsonId(ParseObjectId(json.GetString()!));
            }
        }
        catch (FormatException)
        {
        }
        throw new HostException(HostException.Invalid, $"_id: {json.GetRawText()} is not a valid {type} id.");
    }

    /// <summary>The type of id that JSON suggests, for a collection without documents to follow.</summary>
    public static BsonIdType InferIdType(JsonElement json)
    {
        if (TryUnwrap(json, out var type, out _))
            return type switch
            {
                BsonType.ObjectId => BsonIdType.ObjectId,
                BsonType.Int32 => BsonIdType.Int32,
                BsonType.Int64 => BsonIdType.Int64,
                _ => BsonIdType.String,
            };
        if (json.ValueKind == JsonValueKind.Number)
            return json.TryGetInt32(out _) ? BsonIdType.Int32 : BsonIdType.Int64;
        if (json.ValueKind != JsonValueKind.String) return BsonIdType.ObjectId;
        var text = json.GetString()!;
        if (text.Length == 24 && text.All(char.IsAsciiHexDigit)) return BsonIdType.ObjectId;
        return Guid.TryParseExact(text, "D", out _) ? BsonIdType.Guid : BsonIdType.String;
    }

    private static ObjectId ParseObjectId(string text)
        => text.Length == 24 ? new ObjectId(Convert.FromHexString(text)) : throw new FormatException();

    private static bool TryGetInt32Safe(this JsonElement json, out int value)
    {
        value = 0;
        return json.ValueKind == JsonValueKind.Number && json.TryGetInt32(out value);
    }

    private static bool TryGetInt64Safe(this JsonElement json, out long value)
    {
        value = 0;
        return json.ValueKind == JsonValueKind.Number && json.TryGetInt64(out value);
    }

    private static bool TryUnwrap(JsonElement json, out BsonType type, out JsonElement inner)
    {
        type = default;
        inner = default;
        if (json.ValueKind != JsonValueKind.Object) return false;
        using var properties = json.EnumerateObject();
        if (!properties.MoveNext()) return false;
        var property = properties.Current;
        inner = property.Value;
        return s_wrappers.TryGetValue(property.Name, out type) && !properties.MoveNext();
    }

    private sealed record Reader(bool Strict, DocumentFactory Create)
    {
        public BsonDocument ReadDocument(JsonElement json, BsonDocument? reference, BsonId? id, string path)
        {
            if (json.ValueKind != JsonValueKind.Object)
                throw Invalid(path, "must be a JSON object ({…}).");

            var stored = new Dictionary<string, BsonValue>(StringComparer.OrdinalIgnoreCase);
            if (reference != null)
                foreach (var (name, value) in reference.EnumerateFields())
                    stored[name] = value;

            // The engine stores field names in lower case, so "Name" and "name" are one field.
            var fields = new List<(string Name, BsonValue Value)>();
            var names = new HashSet<string>(StringComparer.Ordinal);
            foreach (var property in json.EnumerateObject())
            {
                var name = property.Name.ToLowerInvariant();
                var fieldPath = path.Length == 0 ? name : $"{path}.{name}";
                if (name.Length == 0) throw Invalid(path, "has a field with an empty name.");
                if (!names.Add(name)) throw Invalid(fieldPath, "appears more than once (field names ignore case).");
                if (path.Length == 0 && name == "_id") continue;
                fields.Add((name, ReadValue(property.Value, stored.TryGetValue(name, out var value) ? value : (BsonValue?)null, fieldPath)));
            }

            return Create([.. names, "_id"], builder =>
            {
                if (id is { } documentId) builder.AddId(documentId);
                foreach (var (name, value) in fields) builder.Add(name, value);
            });
        }

        public BsonValue ReadValue(JsonElement json, BsonValue? reference, string path)
        {
            if (reference is { } stored && IsUnchanged(json, stored)) return stored;
            if (TryUnwrap(json, out var type, out var inner)) return Convert(inner, type, path);

            switch (json.ValueKind)
            {
                case JsonValueKind.Null:
                    return BsonValue.Null;
                case JsonValueKind.True or JsonValueKind.False:
                    return BsonValue.FromBoolean(json.GetBoolean());
                case JsonValueKind.Object:
                    return BsonValue.FromDocument(ReadDocument(json,
                        reference is { IsDocument: true } document ? document.AsDocument : null, null, path));
                case JsonValueKind.Array:
                    // Items may have been added or removed, so the item at the same position is
                    // only a hint for the type, and the last one stands in for those added.
                    var items = reference is { IsArray: true } array && !array.IsCoordinates ? array.AsArray : [];
                    return BsonValue.FromArray(json.EnumerateArray()
                        .Select((item, i) => ReadValue(item, items.Count == 0 ? (BsonValue?)null : items[Math.Min(i, items.Count - 1)], $"{path}[{i}]"))
                        .ToList());
            }

            if (reference is { } typed && HasScalarKind(typed.Type, json.ValueKind))
            {
                try
                {
                    return Convert(json, typed.Type, path);
                }
                catch (HostException) when (!Strict)
                {
                }
            }
            return Infer(json);
        }

        private static bool IsUnchanged(JsonElement json, BsonValue stored)
        {
            using var current = JsonDocument.Parse(ToJson(stored));
            return JsonElement.DeepEquals(json, current.RootElement);
        }

        /// <summary>Whether values of <paramref name="type"/> are shown as JSON of this kind.</summary>
        private static bool HasScalarKind(BsonType type, JsonValueKind kind) => kind switch
        {
            JsonValueKind.Number => type is BsonType.Int32 or BsonType.Int64 or BsonType.Double or BsonType.Decimal128,
            JsonValueKind.String => type is BsonType.String or BsonType.DateTime or BsonType.DateTimeOffset or BsonType.ObjectId or BsonType.Binary,
            _ => false,
        };

        public static BsonValue Convert(JsonElement json, BsonType type, string path)
        {
            var text = json.ValueKind switch
            {
                JsonValueKind.String => json.GetString()!,
                JsonValueKind.Number => json.GetRawText(),
                _ => throw Invalid(path, $"{json.GetRawText()} is not a valid {TypeName(type)}."),
            };
            var invariant = CultureInfo.InvariantCulture;
            switch (type)
            {
                case BsonType.String:
                    return BsonValue.FromString(text);
                case BsonType.Int32 when int.TryParse(text, NumberStyles.AllowLeadingSign, invariant, out var value):
                    return BsonValue.FromInt32(value);
                case BsonType.Int64 when long.TryParse(text, NumberStyles.AllowLeadingSign, invariant, out var value):
                    return BsonValue.FromInt64(value);
                case BsonType.Double when double.TryParse(text, NumberStyles.Float, invariant, out var value):
                    return BsonValue.FromDouble(value);
                case BsonType.Decimal128 when decimal.TryParse(text, NumberStyles.Float, invariant, out var value):
                    return BsonValue.FromDecimal(value);
                case BsonType.DateTime when TryParseDate(text, out var value):
                    return BsonValue.FromDateTime(value.UtcDateTime);
                case BsonType.DateTimeOffset when TryParseDate(text, out var value):
                    return BsonValue.FromDateTimeOffset(value);
                case BsonType.ObjectId when text.Length == 24 && text.All(char.IsAsciiHexDigit):
                    return BsonValue.FromObjectId(ParseObjectId(text));
                case BsonType.Binary:
                    var bytes = new byte[text.Length];
                    if (System.Convert.TryFromBase64String(text, bytes, out var length))
                        return BsonValue.FromBinary(bytes[..length]);
                    break;
            }
            throw Invalid(path, $"{json.GetRawText()} is not a valid {TypeName(type)}. " +
                "To change the type of the field, state it, e.g. {\"$string\": \"…\"}.");
        }

        private static BsonValue Infer(JsonElement json)
        {
            if (json.ValueKind == JsonValueKind.String)
            {
                var text = json.GetString()!;
                // Only full timestamps with a time zone; "2026-01-31" may well be meant as text.
                return text.Length >= 20 && text[10] == 'T' && TryParseDate(text, out var date)
                    ? BsonValue.FromDateTime(date.UtcDateTime)
                    : BsonValue.FromString(text);
            }

            if (!json.GetRawText().AsSpan().ContainsAny('.', 'e', 'E'))
            {
                if (json.TryGetInt32(out var int32)) return BsonValue.FromInt32(int32);
                if (json.TryGetInt64(out var int64)) return BsonValue.FromInt64(int64);
            }
            return BsonValue.FromDouble(json.GetDouble());
        }

        private static bool TryParseDate(string text, out DateTimeOffset date)
            => DateTimeOffset.TryParse(text, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out date)
                && text.Length >= 10 && char.IsAsciiDigit(text[0]) && text[4] == '-';

        private static HostException Invalid(string path, string message)
            => new(HostException.Invalid, path.Length == 0 ? $"The document {message}" : $"{path}: {message}");
    }

    /// <summary>The name of a type as the interface shows it.</summary>
    public static string TypeName(BsonType type) => type switch
    {
        BsonType.Int32 => "int",
        BsonType.Int64 => "long",
        BsonType.Double => "double",
        BsonType.Decimal128 => "decimal",
        BsonType.String => "string",
        BsonType.Boolean => "bool",
        BsonType.DateTime => "date",
        BsonType.DateTimeOffset => "dateOffset",
        BsonType.ObjectId => "objectId",
        BsonType.Binary => "binary",
        BsonType.Document => "object",
        BsonType.Array => "array",
        BsonType.Null => "null",
        _ => type.ToString(),
    };
}
