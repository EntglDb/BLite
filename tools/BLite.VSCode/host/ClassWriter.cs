using System.Text;
using System.Text.RegularExpressions;
using BLite.Bson;

namespace BLite.VSCode.Host;

/// <summary>
/// Writes C# classes that BLite can read the documents of a collection into, from a sample of them.
/// BLite stores the names of fields in lower case, so <c>unitPrice</c> comes back as
/// <c>Unitprice</c>: renaming a property is safe as long as only its case changes.
/// </summary>
public sealed partial class ClassWriter
{
    private static readonly HashSet<string> s_types = ["ObjectId", "DateTime", "DateTimeOffset", "Guid", "List", "Column", "Table"];

    private readonly StringBuilder _output = new();
    private readonly HashSet<string> _classes = new(s_types);

    /// <summary>What the values of a field have in common.</summary>
    private sealed class Shape
    {
        public int Count;
        public bool HasNull;
        public bool IsAlwaysPoint = true;
        public readonly HashSet<BsonType> Types = [];
        /// <summary>The fields of the values that are documents.</summary>
        public Fields? Fields;
        /// <summary>The items of the values that are arrays.</summary>
        public Shape? Items;

        public void Add(BsonValue value)
        {
            Count++;
            if (value.IsNull)
            {
                HasNull = true;
                return;
            }
            Types.Add(value.Type);
            if (value.IsDocument) (Fields ??= new Fields()).Add(value.AsDocument);
            if (!value.IsArray) return;
            IsAlwaysPoint &= value.IsCoordinates;
            Items ??= new Shape();
            foreach (var item in value.AsArray) Items.Add(item);
        }
    }

    private sealed class Fields
    {
        public int Documents;
        public readonly List<(string Name, Shape Shape)> Items = [];

        public void Add(BsonDocument document)
        {
            Documents++;
            foreach (var (name, value) in document.EnumerateFields())
            {
                var shape = Items.Find(item => item.Name == name).Shape;
                if (shape == null) Items.Add((name, shape = new Shape()));
                shape.Add(value);
            }
        }
    }

    public static string Write(string collection, BsonIdType? idType, IEnumerable<BsonDocument> documents)
    {
        var fields = new Fields();
        foreach (var document in documents) fields.Add(document);
        var writer = new ClassWriter();
        writer._output.Append("using System.ComponentModel.DataAnnotations.Schema;\nusing BLite.Bson;\n");
        writer.WriteClass(writer.UniqueName(Singular(PascalCase(collection)), ""), fields, collection, idType);
        return writer._output.ToString();
    }

    private void WriteClass(string name, Fields fields, string? collection, BsonIdType? idType)
    {
        var nested = new List<(string Name, Fields Fields)>();
        _output.Append('\n');
        if (collection != null) _output.Append($"[Table({Literal(collection)})]\n");
        _output.Append($"public class {name}\n{{\n");
        var properties = new HashSet<string> { name };
        if (collection != null)
        {
            _output.Append($"    public {IdType(idType)} Id {{ get; set; }}{(idType == BsonIdType.String ? " = \"\";" : "")}\n");
            properties.Add("Id");
        }

        foreach (var (field, shape) in fields.Items)
        {
            if (collection != null && field == "_id") continue;
            var property = PascalCase(field);
            while (!properties.Add(property)) property += "Value";

            var (type, note) = TypeOf(shape, isItem => UseClass(isItem ? Singular(PascalCase(field)) : PascalCase(field)));
            var isPoint = type == Point;
            var column = property.ToLowerInvariant() == field ? "" : Literal(field);
            if (isPoint) column += $"{(column == "" ? "" : ", ")}TypeName = \"geopoint\"";
            if (column != "") _output.Append($"    [Column({column})]\n");

            var isNullable = shape.HasNull || shape.Count < fields.Documents;
            var isReference = type is "string" or "byte[]" || type.StartsWith("List<") || shape.Types.SetEquals([BsonType.Document]);
            var initial = isNullable || !isReference ? "" : type switch
            {
                "string" => " = \"\";",
                "byte[]" => " = [];",
                _ when type.StartsWith("List<") => " = [];",
                _ => " = new();",
            };
            _output.Append($"    public {type}{(isNullable ? "?" : "")} {property} {{ get; set; }}{initial}{(note == null ? "" : $" // {note}")}\n");

            string UseClass(string wanted)
            {
                var unique = UniqueName(wanted, name);
                var inner = shape;
                while (inner.Fields == null) inner = inner.Items!;
                nested.Add((unique, inner.Fields));
                return unique;
            }
        }
        _output.Append("}\n");
        foreach (var (nestedName, nestedFields) in nested) WriteClass(nestedName, nestedFields, null, null);
    }

    private const string Point = "(double Latitude, double Longitude)";

    /// <param name="useClass">Names the class for a document, given whether it is an item of a list.</param>
    private static (string Type, string? Note) TypeOf(Shape shape, Func<bool, string> useClass, bool isItem = false)
    {
        var types = shape.Types;
        if (types.Count == 0) return ("string", isItem ? "empty in every document read" : "null in every document read");
        if (types.Count == 1)
        {
            switch (types.Single())
            {
                case BsonType.Document: return (useClass(isItem), null);
                case BsonType.Array when shape.IsAlwaysPoint && !isItem: return (Point, null);
                case BsonType.Array:
                    var (item, note) = TypeOf(shape.Items!, useClass, isItem: true);
                    return ($"List<{item}{(shape.Items!.HasNull ? "?" : "")}>", note);
                default: return (Scalar(types.Single()), null);
            }
        }
        // Numbers of several types fit the widest.
        if (types.IsSubsetOf([BsonType.Int32, BsonType.Int64, BsonType.Double, BsonType.Decimal128]))
        {
            var widest = types.Contains(BsonType.Decimal128) ? "decimal" : types.Contains(BsonType.Double) ? "double" : "long";
            return (widest, $"also {string.Join(", ", types.Select(Scalar).Where(type => type != widest).Order())}");
        }
        var names = types.Select(BsonJson.TypeName).Order();
        return ("string", $"holds values of several types ({string.Join(", ", names)}), which one property cannot read");
    }

    private static string Scalar(BsonType type) => type switch
    {
        BsonType.Int32 => "int",
        BsonType.Int64 => "long",
        BsonType.Double => "double",
        BsonType.Decimal128 => "decimal",
        BsonType.Boolean => "bool",
        BsonType.DateTime => "DateTime",
        BsonType.DateTimeOffset => "DateTimeOffset",
        BsonType.ObjectId => "ObjectId",
        BsonType.Binary => "byte[]",
        _ => "string",
    };

    private static string IdType(BsonIdType? type) => type switch
    {
        BsonIdType.Int32 => "int",
        BsonIdType.Int64 => "long",
        BsonIdType.String => "string",
        BsonIdType.Guid => "Guid",
        _ => "ObjectId",
    };

    private string UniqueName(string wanted, string parent)
    {
        if (_classes.Add(wanted)) return wanted;
        var name = parent + wanted;
        for (var i = 2; !_classes.Add(name); i++) name = $"{parent}{wanted}{i}";
        return name;
    }

    private static string PascalCase(string name)
    {
        var words = NotIdentifier().Split(name).Where(word => word != "").Select(word => char.ToUpperInvariant(word[0]) + word[1..]);
        var result = string.Concat(words);
        return result == "" || char.IsDigit(result[0]) ? "Field" + result : result;
    }

    private static string Singular(string name) => name switch
    {
        _ when name.EndsWith("People", StringComparison.Ordinal) => name[..^6] + "Person",
        _ when name.EndsWith("ies", StringComparison.Ordinal) && name.Length > 4 => name[..^3] + "y",
        _ when Regex.IsMatch(name, "(ss|sh|ch|x)es$") => name[..^2],
        _ when name.EndsWith('s') && !Regex.IsMatch(name, "(ss|us|is)$") && name.Length > 2 => name[..^1],
        _ => name,
    };

    private static string Literal(string text) => $"\"{text.Replace("\\", "\\\\").Replace("\"", "\\\"")}\"";

    [GeneratedRegex(@"[^\p{L}\p{N}]+")]
    private static partial Regex NotIdentifier();
}
