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
/// <param name="HasTextIndex">Whether <c>$search</c> works on it.</param>
/// <param name="HasVectorIndex">Whether <c>$similarTo</c> works on it.</param>
public sealed record FieldInfo(string Name, string Type, string Example, int? VectorLength, bool HasTextIndex, bool HasVectorIndex);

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

/// <param name="ExpiresAt">When the entry is dropped, if ever; changing the value does not change it.</param>
public sealed record KeyValueEntry(string Key, int Size, string Text, bool IsBinary, string Version, DateTime? ExpiresAt);

/// <param name="UndoId">What to undo the change by; missing if it is too large.</param>
/// <param name="IsCancelled">Whether it was cancelled after changing <paramref name="Count"/> documents.</param>
public sealed record EditResult(long Count, int? UndoId, bool IsCancelled);

/// <param name="CanUndo">Whether the documents are small enough to keep for undoing.</param>
/// <param name="CanRestore">Whether they could be put back after deleting them.</param>
public sealed record Measure(long Count, bool CanUndo, bool CanRestore);

/// <param name="Skipped">Documents left alone because someone changed them since.</param>
/// <param name="Effect">What happened to the documents: inserted, deleted or changed.</param>
public sealed record RevertResult(int Count, int Skipped, string Effect);
