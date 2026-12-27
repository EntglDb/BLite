using System;
using BLite.Bson;

namespace BLite.Core.Query;

/// <summary>
/// The name of a field, or a dotted path to one inside other documents, such as
/// <c>address.city</c>. It is split once, not for every document it is looked up in.
/// </summary>
internal readonly struct FieldPath
{
    // Null for a plain name, which costs no more than the lookup itself.
    private readonly string[]? _parts;

    /// <summary>The whole path, in lower case as field names are stored.</summary>
    public string Name { get; }

    public FieldPath(string path)
    {
        if (path == null) throw new ArgumentNullException(nameof(path));
        Name = path.ToLowerInvariant();
        _parts = Name.IndexOf('.') >= 0 ? Name.Split('.') : null;
    }

    /// <summary>
    /// Gets the value a filter or a sort sees: the nested one, otherwise that of a field whose own
    /// name contains the dots, which the schema-less API allows.
    /// </summary>
    public bool TryGetValue(BsonDocument document, out BsonValue value)
        => TryGetNestedValue(document, out value) || (_parts != null && document.TryGetValue(Name, out value));

    /// <summary>
    /// Gets the value an index holds. Returns false if a field is missing or one on the way is not
    /// a document; the elements of an array are not searched.
    /// </summary>
    public bool TryGetNestedValue(BsonDocument document, out BsonValue value)
    {
        if (_parts == null) return document.TryGetValue(Name, out value);

        for (int i = 0; i < _parts.Length - 1; i++)
        {
            if (!document.TryGetValue(_parts[i], out value)) return false;
            if (value.Type != BsonType.Document)
            {
                value = BsonValue.Null;
                return false;
            }
            document = value.AsDocument;
        }
        return document.TryGetValue(_parts[_parts.Length - 1], out value);
    }

    public override string ToString() => Name;
}
