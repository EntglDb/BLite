namespace BLite.VSCode.Host;

public sealed record DatabaseInfo(
    long SizeBytes, bool IsEncrypted, bool IsReadOnly, IReadOnlyList<CollectionInfo> Collections, int KeyCount);

/// <param name="IdType">The type of the first document's id; <c>null</c> without documents.</param>
/// <param name="Error">Why the collection cannot be opened, if it cannot.</param>
public sealed record CollectionInfo(
    string Name, string? IdType, bool IsTimeSeries, IReadOnlyList<IndexInfo> Indexes, string? Error);

public sealed record IndexInfo(string Name, string Type, string Field, bool IsUnique, int? Dimensions, string? Metric);

/// <summary>A field found in a sample of a collection's documents, nested ones as <c>a.b</c>.</summary>
/// <param name="Example">The JSON of a value.</param>
public sealed record FieldInfo(string Name, string Type, string Example, int? VectorLength);

public sealed record QueryResult(IReadOnlyList<string> Columns, IReadOnlyList<Row> Rows, bool HasMore, double ElapsedMs);

/// <param name="Id">Identifies the document in other requests; see <see cref="DocumentKey"/>.</param>
/// <param name="Version">Changes whenever the document does.</param>
public sealed record Row(string Id, string Version, int Size, IReadOnlyDictionary<string, Cell> Cells);

/// <param name="Type">The BSON type, as <see cref="BsonJson.TypeName"/> names it.</param>
/// <param name="Text">What to show, shortened if long.</param>
/// <param name="IsShortened">Whether <paramref name="Text"/> is not the whole value.</param>
public sealed record Cell(string Type, string Text, bool? IsShortened);

public sealed record StoredDocument(string Id, string Version, string Json);

public sealed record ImportResult(long Inserted, long Replaced);

public sealed record KeyValueEntry(string Key, int Size, string Text, bool IsBinary);
