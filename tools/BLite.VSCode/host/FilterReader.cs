using System.Text.Json;
using BLite.Bson;
using BLite.Core.Query.Blql;

namespace BLite.VSCode.Host;

/// <summary>
/// Reads BLQL filters like <see cref="BlqlFilterParser"/>, except that a value compared with a
/// field is converted to the type of that field.
/// <para>
/// BLQL reads every JSON string as text, so <c>{"createdat": {"$gt": "2026-01-01"}}</c> matches
/// nothing when the field holds dates. Here it does what it says. Explicit types such as
/// <c>{"$date": "2026-01-01"}</c> work too.
/// </para>
/// </summary>
/// <param name="types">The type of a field, or <c>null</c> if it is not known.</param>
public sealed class FilterReader(Func<string, BsonType?> types)
{
    public BlqlFilter Read(string json)
    {
        using var document = JsonDocument.Parse(json, new JsonDocumentOptions { CommentHandling = JsonCommentHandling.Skip, AllowTrailingCommas = true });
        return ReadObject(document.RootElement);
    }

    private BlqlFilter ReadObject(JsonElement json)
    {
        // Let the BLQL parser report what is not a filter.
        if (json.ValueKind != JsonValueKind.Object) return Delegate(json);

        var filters = new List<BlqlFilter>();
        foreach (var property in json.EnumerateObject())
        {
            filters.Add(property.Name.ToLowerInvariant() switch
            {
                "$and" when property.Value.ValueKind == JsonValueKind.Array => BlqlFilter.And(property.Value.EnumerateArray().Select(ReadObject).ToList()),
                "$or" when property.Value.ValueKind == JsonValueKind.Array => BlqlFilter.Or(property.Value.EnumerateArray().Select(ReadObject).ToList()),
                "$nor" when property.Value.ValueKind == JsonValueKind.Array => BlqlFilter.Nor([.. property.Value.EnumerateArray().Select(ReadObject)]),
                "$not" => BlqlFilter.Not(ReadObject(property.Value)),
                var name when name.StartsWith('$') => Delegate(property.Name, property.Value),
                _ => ReadCondition(property.Name, property.Value),
            });
        }
        return filters.Count switch
        {
            0 => BlqlFilter.Empty,
            1 => filters[0],
            _ => BlqlFilter.And(filters),
        };
    }

    private BlqlFilter ReadCondition(string field, JsonElement condition)
    {
        EnsureTopLevel(field);
        if (TryReadTyped(field, condition, out var equal)) return BlqlFilter.Eq(field, equal);
        if (condition.ValueKind != JsonValueKind.Object || !condition.EnumerateObject().Any()) return Delegate(field, condition);

        var filters = condition.EnumerateObject().Select(op => ReadOperator(field, op)).ToList();
        return filters.Count == 1 ? filters[0] : BlqlFilter.And(filters);
    }

    private BlqlFilter ReadOperator(string field, JsonProperty op)
    {
        var name = op.Name.ToLowerInvariant();
        if (name is "$in" or "$nin" && op.Value.ValueKind == JsonValueKind.Array)
        {
            // One filter per item: some may be typed and others not.
            var items = op.Value.EnumerateArray().Select(item => ReadCondition(field, item)).ToList();
            if (items.Count > 0 && op.Value.EnumerateArray().Any(item => TryReadTyped(field, item, out _)))
                return name == "$in" ? BlqlFilter.Or(items) : BlqlFilter.Nor([.. items]);
        }
        else if (name == "$not" && op.Value.ValueKind == JsonValueKind.Object)
        {
            return BlqlFilter.Not(ReadCondition(field, op.Value));
        }
        else if (TryReadTyped(field, op.Value, out var value))
        {
            switch (name)
            {
                case "$eq": return BlqlFilter.Eq(field, value);
                case "$ne": return BlqlFilter.Ne(field, value);
                case "$gt": return BlqlFilter.Gt(field, value);
                case "$gte": return BlqlFilter.Gte(field, value);
                case "$lt": return BlqlFilter.Lt(field, value);
                case "$lte": return BlqlFilter.Lte(field, value);
            }
        }
        return Delegate(field, new Dictionary<string, JsonElement> { [op.Name] = op.Value });
    }

    /// <summary>
    /// Refuses paths into nested objects: BLQL looks for a field with that very name, finds none
    /// and matches nothing, which would look like missing data.
    /// </summary>
    public static void EnsureTopLevel(string field)
    {
        if (field.Contains('.'))
            throw new HostException(HostException.Invalid, $"{field}: BLQL cannot filter or sort by a field inside another one yet.");
    }

    /// <summary>Whether a value has a type that BLQL would not give it, and the value of that type.</summary>
    private bool TryReadTyped(string field, JsonElement json, out BsonValue value)
    {
        value = default;
        if (BsonJson.TryReadWrapped(json, field, out value)) return true;
        return json.ValueKind == JsonValueKind.String
            && types(field.ToLowerInvariant()) is BsonType.DateTime or BsonType.DateTimeOffset or BsonType.ObjectId
            && BsonJson.TryConvert(json, types(field.ToLowerInvariant())!.Value, out value);
    }

    private static BlqlFilter Delegate(string name, object value)
        => BlqlFilterParser.Parse(JsonSerializer.Serialize(new Dictionary<string, object> { [name] = value }));

    private static BlqlFilter Delegate(JsonElement json) => BlqlFilterParser.Parse(json.GetRawText());
}
