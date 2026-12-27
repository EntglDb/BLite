using System.Diagnostics;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using BLite.Bson;
using BLite.Core;
using BLite.Core.Indexing;
using BLite.Core.KeyValue;
using BLite.Core.Query.Blql;

namespace BLite.VSCode.Host;

/// <summary>What the extension can do with an open database.</summary>
public static partial class Operations
{
    private const int MaxCellLength = 200;
    private const int MaxPageSize = 1000;
    private const int FieldSampleSize = 100;
    private const int MaxKeyValueEntries = 1000;

    // ── Database ─────────────────────────────────────────────────────────────

    public static async Task<DatabaseInfo> GetInfoAsync(BLiteEngine engine, DatabaseConnection connection, CancellationToken ct)
    {
        var collections = new List<CollectionInfo>();
        foreach (var name in engine.ListCollections().Order(StringComparer.OrdinalIgnoreCase))
            collections.Add(await DescribeCollectionAsync(engine, name, ct));
        return new DatabaseInfo(GetSize(connection.Path), connection.IsEncrypted, connection.IsReadOnly,
            collections, engine.KvStore.ScanKeys().Take(MaxKeyValueEntries).Count());
    }

    /// <summary>The size of the database file and the files next to it that belong to it.</summary>
    public static long GetSize(string path)
        => DatabaseSnapshot.CompanionFiles(path).Prepend(path).Sum(file => File.Exists(file) ? new FileInfo(file).Length : 0);

    private static async Task<CollectionInfo> DescribeCollectionAsync(BLiteEngine engine, string name, CancellationToken ct)
    {
        try
        {
            var collection = Open(engine, name);
            var indexes = collection.GetIndexDescriptors()
                .OrderBy(index => index.Name, StringComparer.OrdinalIgnoreCase)
                .Select(index => new IndexInfo(index.Name, index.Type.ToString(), index.FieldPath, index.IsUnique,
                    index.IsVector ? index.Dimensions : null, index.IsVector ? index.Metric.ToString() : null))
                .ToList();
            var example = await GetExampleAsync(collection, ct);
            var idType = example != null && example.TryGetId(out var id) ? id.Type.ToString() : null;
            return new CollectionInfo(name, idType, collection.IsTimeSeries, indexes, null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // One unreadable collection must not hide the others.
            return new CollectionInfo(name, null, false, [], ex.Message);
        }
    }

    private static DynamicCollection Open(BLiteEngine engine, string name)
    {
        // The engine only hands out collections it has loaded, and listing them loads them.
        if (!engine.ListCollections().Contains(name, StringComparer.Ordinal))
            throw new HostException(HostException.NotFound, $"The collection '{name}' does not exist any more.");
        return engine.GetCollection(name)
            ?? throw new HostException(HostException.Invalid, $"The collection '{name}' uses features this version of BLite does not support.");
    }

    // ── Collections ──────────────────────────────────────────────────────────

    public static void CreateCollection(BLiteEngine engine, string name)
    {
        if (string.IsNullOrWhiteSpace(name))
            throw new HostException(HostException.Invalid, "The collection needs a name.");
        if (engine.ListCollections().Contains(name, StringComparer.OrdinalIgnoreCase))
            throw new HostException(HostException.Invalid, $"The collection '{name}' already exists.");
        engine.GetOrCreateCollection(name);
    }

    public static void DropCollection(BLiteEngine engine, string name)
    {
        Open(engine, name);
        engine.DropCollection(name);
    }

    public static Task<int> TruncateAsync(BLiteEngine engine, string name, CancellationToken ct)
        => Open(engine, name).TruncateAsync(ct);

    public static async Task CreateIndexAsync(
        BLiteEngine engine, string collectionName, string field, string type, string? name, bool unique, int dimensions, string? metric)
    {
        var collection = Open(engine, collectionName);
        if (string.IsNullOrWhiteSpace(field))
            throw new HostException(HostException.Invalid, "The index needs a field.");
        if (string.IsNullOrWhiteSpace(name)) name = null;

        switch (type)
        {
            case "BTree":
                await collection.CreateIndexAsync(field, name, unique);
                break;
            case "FullText":
                await collection.CreateFullTextIndexAsync(field, name);
                break;
            case "Spatial":
                await collection.CreateSpatialIndexAsync(field, name);
                break;
            case "Vector" when dimensions > 0:
                await collection.CreateVectorIndexAsync(field, dimensions, ParseEnum<VectorMetric>(metric ?? "Cosine"), name);
                break;
            default:
                throw new HostException(HostException.Invalid, "Invalid index definition.");
        }
    }

    public static void DropIndex(BLiteEngine engine, string collectionName, string name)
    {
        if (!Open(engine, collectionName).DropIndex(name))
            throw new HostException(HostException.NotFound, $"The index '{name}' does not exist any more.");
    }

    /// <summary>The fields of the first documents, to complete names and to start a new document.</summary>
    public static async Task<IReadOnlyList<FieldInfo>> GetFieldsAsync(BLiteEngine engine, string collectionName, CancellationToken ct)
    {
        var collection = Open(engine, collectionName);
        var fields = await SampleFieldsAsync(collection, ct);
        return fields.Select(f => new FieldInfo(
            f.Key, BsonJson.TypeName(f.Value.Value.Type), Shorten(BsonJson.ToJson(f.Value.Value), out _), VectorLength(f.Value.Value),
            FindIndex(collection, f.Key, IndexType.FullText) != null, FindIndex(collection, f.Key, IndexType.Vector) != null)).ToList();
    }

    /// <summary>C# classes for the documents of a collection, from the first of them.</summary>
    public static async Task<string> WriteClassAsync(BLiteEngine engine, string collectionName, CancellationToken ct)
    {
        const int sampleSize = 1000;
        var collection = Open(engine, collectionName);
        var documents = new List<BsonDocument>();
        await foreach (var document in collection.FindAllAsync(ct))
        {
            documents.Add(document);
            if (documents.Count == sampleSize) break;
        }
        BsonIdType? idType = documents.Count > 0 && documents[0].TryGetId(out var id) ? id.Type : null;
        return ClassWriter.Write(collectionName, idType, documents);
    }

    private static int? VectorLength(BsonValue value)
        => value.IsArray && value.AsArray is { Count: > 0 } items && items.All(item => item.Type is BsonType.Double or BsonType.Int32 or BsonType.Int64 or BsonType.Decimal128) ? items.Count : null;

    /// <summary>A class, so that a missing entry is <c>null</c> rather than a default value.</summary>
    private sealed record SampledField(BsonValue Value);

    private static async Task<Dictionary<string, SampledField>> SampleFieldsAsync(DynamicCollection collection, CancellationToken ct)
    {
        var fields = new Dictionary<string, SampledField>(StringComparer.Ordinal);
        var sampled = 0;
        await foreach (var document in collection.FindAllAsync(ct))
        {
            Collect(document, "");
            if (++sampled == FieldSampleSize) break;
        }
        return fields;

        void Collect(BsonDocument document, string prefix)
        {
            foreach (var (name, value) in document.EnumerateFields())
            {
                var path = prefix + name;
                // A null says nothing about the type, so let a later document replace it.
                if (!fields.TryGetValue(path, out var known) || known.Value.IsNull) fields[path] = new SampledField(value);
                if (value.IsDocument) Collect(value.AsDocument, path + ".");
            }
        }
    }

    // ── Queries ──────────────────────────────────────────────────────────────

    /// <param name="expand">Paths of the objects whose fields are shown as columns of their own (<c>address.city</c>).</param>
    public static async Task<QueryResult> QueryAsync(
        BLiteEngine engine, string collectionName, string? filter, string? sort, int skip, int take, IReadOnlyCollection<string> expand, CancellationToken ct)
    {
        if (skip < 0 || take is < 1 or > MaxPageSize)
            throw new HostException(HostException.BadRequest, "Invalid page.");
        var query = await BuildQueryAsync(Open(engine, collectionName), filter, sort, ct);

        var timer = Stopwatch.StartNew();
        var columns = new List<string> { "_id" };
        var known = new HashSet<string>(columns);
        var rows = new List<Row>();
        var hasMore = false;
        // One more than the page, to know whether there is a next one without counting.
        await foreach (var document in query.ReadAsync(skip, take + 1, ct))
        {
            if (rows.Count == take)
            {
                hasMore = true;
                break;
            }
            var row = ToRow(document, expand);
            // A column that appears late goes after the one it follows in its document.
            var position = 0;
            foreach (var name in row.Cells.Keys)
            {
                if (known.Add(name)) columns.Insert(++position, name);
                else position = columns.IndexOf(name);
            }
            rows.Add(row);
        }
        return new QueryResult(columns, rows, hasMore, timer.Elapsed.TotalMilliseconds);
    }

    public static async Task<int> CountAsync(BLiteEngine engine, string collectionName, string? filter, CancellationToken ct)
        => await (await BuildQueryAsync(Open(engine, collectionName), filter, null, ct)).CountAsync(ct);

    private static async Task<DocumentQuery> BuildQueryAsync(DynamicCollection collection, string? filter, string? sort, CancellationToken ct)
    {
        try
        {
            var order = string.IsNullOrWhiteSpace(sort) ? null : BlqlSortParser.Parse(sort);
            if (string.IsNullOrWhiteSpace(filter)) return new DocumentQuery(collection, BlqlFilter.Empty, order, null);

            var types = await SampleFieldsAsync(collection, ct);
            var reader = new FilterReader(name => types.TryGetValue(name, out var field) ? field.Value.Type : null);
            var conditions = reader.Read(filter);
            if (reader.SimilarTo is { } similar)
                conditions = BlqlFilter.And(conditions, BlqlFilter.NearVector(similar.Field, await ReadVectorAsync(collection, similar.Field, similar.Document, ct), similar.K));
            (string, string)? search = reader.Search is { } words ? (FindIndex(collection, words.Field, IndexType.FullText)
                ?? throw new HostException(HostException.Invalid, $"{words.Field} has no full-text index. Create one to search it, or use contains."), words.Text) : null;
            if (reader.SimilarTo is { } near && FindIndex(collection, near.Field, IndexType.Vector) == null)
                throw new HostException(HostException.Invalid, $"{near.Field} has no index for similarity search. Create one first.");
            return new DocumentQuery(collection, conditions, order, search);
        }
        catch (JsonException ex)
        {
            throw new HostException(HostException.Invalid,
                $"The filter is not valid JSON (line {ex.LineNumber + 1}, column {ex.BytePositionInLine + 1}).", ex);
        }
        catch (Exception ex) when (ex is FormatException or ArgumentException or InvalidOperationException)
        {
            throw new HostException(HostException.Invalid, ex.Message, ex);
        }
    }

    private static string? FindIndex(DynamicCollection collection, string field, IndexType type)
        => collection.GetIndexDescriptors().FirstOrDefault(index => index.Type == type && index.FieldPath.Equals(field, StringComparison.OrdinalIgnoreCase))?.Name;

    private static async Task<float[]> ReadVectorAsync(DynamicCollection collection, string field, string key, CancellationToken ct)
    {
        var vector = GetField(await FindAsync(collection, key, ct), field);
        return VectorLength(vector) != null
            ? [.. vector.AsArray.Select(ToSingle)]
            : throw new HostException(HostException.Invalid, $"The document has no vector in {field}.");

        static float ToSingle(BsonValue number) => number.Type switch
        {
            BsonType.Double => (float)number.AsDouble,
            BsonType.Decimal128 => (float)number.AsDecimal,
            _ => number.AsInt64,
        };
    }

    /// <summary>The value at a path such as <c>address.city</c>, or a null.</summary>
    private static BsonValue GetField(BsonDocument document, string path)
    {
        if (document.TryGetValue(path, out var value)) return value;
        var dot = path.IndexOf('.');
        return dot > 0 && document.TryGetValue(path[..dot], out var inner) && inner.IsDocument ? GetField(inner.AsDocument, path[(dot + 1)..]) : BsonValue.Null;
    }

    private static Row ToRow(BsonDocument document, IReadOnlyCollection<string> expand)
    {
        var cells = new Dictionary<string, Cell>();
        Collect(document, "");
        return new Row(GetKey(document), GetVersion(document), document.Size, cells);

        void Collect(BsonDocument parent, string prefix)
        {
            foreach (var (name, value) in parent.EnumerateFields())
            {
                var path = prefix + name;
                if (value.IsDocument && expand.Contains(path)) Collect(value.AsDocument, path + ".");
                else cells[path] = ToCell(value);
            }
        }
    }

    private static Cell ToCell(BsonValue value)
    {
        var text = value.Type == BsonType.String ? value.AsString : BsonJson.ToJson(value);
        // Dates, ids and binaries are JSON strings; show them without the quotes.
        if (value.Type is BsonType.DateTime or BsonType.DateTimeOffset or BsonType.ObjectId or BsonType.Binary)
            text = text[1..^1];
        text = Shorten(text, out var isShortened);
        return new Cell(BsonJson.TypeName(value.Type), text, isShortened ? true : null);
    }

    private static string Shorten(string text, out bool isShortened)
    {
        isShortened = text.Length > MaxCellLength;
        if (!isShortened) return text;
        // Do not cut a surrogate pair in half.
        var length = char.IsHighSurrogate(text[MaxCellLength - 1]) ? MaxCellLength - 1 : MaxCellLength;
        return text[..length] + "…";
    }

    // ── Documents ────────────────────────────────────────────────────────────

    public static async Task<StoredDocument> ReadAsync(BLiteEngine engine, string collectionName, string key, CancellationToken ct)
        => ToStored(await FindAsync(Open(engine, collectionName), key, ct));

    private static async Task<BsonDocument> FindAsync(DynamicCollection collection, string key, CancellationToken ct)
        => await collection.FindByIdAsync(DocumentKey.Parse(key), ct)
            ?? throw new HostException(HostException.NotFound, "The document does not exist any more.");

    private static void EnsureVersion(BsonDocument stored, string? version)
    {
        if (version != null && version != GetVersion(stored))
            throw new HostException(HostException.Conflict, "The document was changed by someone else after it was loaded.");
    }

    private static async Task<BsonDocument?> GetExampleAsync(DynamicCollection collection, CancellationToken ct)
    {
        await foreach (var document in collection.FindAllAsync(ct)) return document;
        return null;
    }

    /// <summary>
    /// Reads a document to insert. Its id gets the type of the <paramref name="example"/>'s: the
    /// engine does not store the id type of a collection, so <see cref="DynamicCollection.IdType"/>
    /// is only a default after the database was reopened.
    /// </summary>
    private static BsonDocument ReadNewDocument(DynamicCollection collection, JsonElement json, BsonDocument? example)
    {
        BsonIdType? type = example != null && example.TryGetId(out var exampleId) ? exampleId.Type : null;
        BsonId id;
        if (json.ValueKind == JsonValueKind.Object && json.TryGetProperty("_id", out var idJson))
            id = BsonJson.ToId(idJson, type ?? BsonJson.InferIdType(idJson));
        else if (type is null or BsonIdType.ObjectId or BsonIdType.Guid)
            id = BsonId.NewId(type ?? BsonIdType.ObjectId);
        else
            throw new HostException(HostException.Invalid, $"_id: is required, because ids of type {type} are not generated.");
        return BsonJson.ToDocument(json, example, strict: false, id, collection.CreateDocument);
    }

    private static JsonDocument ParseJson(string json)
    {
        try
        {
            return JsonDocument.Parse(json, new JsonDocumentOptions { CommentHandling = JsonCommentHandling.Skip, AllowTrailingCommas = true });
        }
        catch (JsonException ex)
        {
            throw new HostException(HostException.Invalid,
                $"Not valid JSON at line {ex.LineNumber + 1}, column {ex.BytePositionInLine + 1}.", ex);
        }
    }

    /// <summary>
    /// Reads a value typed into a cell: text for a field that holds text (or something shown as
    /// text), otherwise JSON if it is valid JSON and text if it is not.
    /// </summary>
    private static JsonDocument ParseTyped(string text, BsonValue? current)
    {
        if (current is not { } value || value.Type is BsonType.Null or BsonType.Int32 or BsonType.Int64 or BsonType.Double
            or BsonType.Decimal128 or BsonType.Boolean or BsonType.Array or BsonType.Document)
        {
            try
            {
                return JsonDocument.Parse(text);
            }
            catch (JsonException)
            {
                // A wrong value for a typed field must not turn it into text.
                if (current is { IsNull: false } typed)
                    throw new HostException(HostException.Invalid, $"'{text}' is not a valid {BsonJson.TypeName(typed.Type)}.");
            }
        }
        return JsonDocument.Parse(JsonSerializer.Serialize(text));
    }

    private static StoredDocument ToStored(BsonDocument document)
        => new(GetKey(document), GetVersion(document), BsonJson.ToJson(document) + "\n");

    private static string GetKey(BsonDocument document)
        => document.TryGetId(out var id) ? DocumentKey.Format(id) : throw new HostException(HostException.Invalid, "The document has no id.");

    private static string GetVersion(BsonDocument document)
        => GetVersion(document.RawData.Span);

    private static string GetVersion(ReadOnlySpan<byte> content)
        => Convert.ToHexString(SHA256.HashData(content)[..12]);

    // ── Import and export ────────────────────────────────────────────────────

    private const int BatchSize = 500;

    /// <summary>
    /// Imports a JSON array of documents or a file with one document per line. Documents are
    /// written in batches, so an error leaves the ones before it imported.
    /// </summary>
    /// <param name="replace">Whether to replace documents whose id exists instead of failing.</param>
    public static async Task<ImportResult> ImportAsync(
        BLiteEngine engine, string collectionName, string file, bool replace, Action<long> report, CancellationToken ct)
    {
        var collection = Open(engine, collectionName);
        var example = await GetExampleAsync(collection, ct);
        var batch = new List<BsonDocument>(BatchSize);
        long inserted = 0, replaced = 0, read = 0;
        try
        {
            await foreach (var json in ReadDocumentsAsync(file, ct))
            {
                read++;
                batch.Add(ReadNewDocument(collection, json, example));
                if (batch.Count == BatchSize) await FlushAsync();
            }
            await FlushAsync();
            return new ImportResult(inserted, replaced);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            var reason = ex is JsonException ? "The file is not a JSON array of documents or a file with one JSON document per line." : ex.Message;
            throw new HostException(HostException.Invalid,
                $"Import stopped near document {read:N0}: {reason} {inserted + replaced:N0} documents were imported before.", ex);
        }

        async Task FlushAsync()
        {
            if (batch.Count == 0) return;
            if (replace)
            {
                foreach (var result in await collection.UpsertBulkAsync(batch, ct))
                    if (result.Inserted) inserted++;
                    else replaced++;
            }
            else
            {
                inserted += (await collection.InsertBulkAsync(batch, ct)).Count;
            }
            batch.Clear();
            report(inserted + replaced);
        }
    }

    private static async IAsyncEnumerable<JsonElement> ReadDocumentsAsync(
        string file, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
    {
        await using var stream = File.OpenRead(file);
        // An array is one top-level value; one document per line is a sequence of them.
        var isArray = await StartsWithArrayAsync(stream, ct);
        stream.Position = 0;
        await foreach (var json in JsonSerializer.DeserializeAsyncEnumerable<JsonElement>(stream, topLevelValues: !isArray, cancellationToken: ct))
            yield return json;
    }

    private static async Task<bool> StartsWithArrayAsync(Stream stream, CancellationToken ct)
    {
        using var reader = new StreamReader(stream, Encoding.UTF8, leaveOpen: true);
        var buffer = new char[256];
        int length;
        while ((length = await reader.ReadAsync(buffer, ct)) > 0)
            foreach (var c in buffer.AsMemory(0, length).ToArray())
                if (!char.IsWhiteSpace(c)) return c == '[';
        return false;
    }

    /// <summary>Writes the documents a query returns as <c>json</c>, <c>ndjson</c> or <c>csv</c>.</summary>
    public static async Task<long> ExportAsync(
        BLiteEngine engine, string collectionName, string? filter, string? sort, string file, string format, Action<long> report, CancellationToken ct)
    {
        var query = await BuildQueryAsync(Open(engine, collectionName), filter, sort, ct);
        // Written next to the target and moved over it at the end, so that an error or a
        // cancellation does not leave half a file or destroy an earlier export.
        var temporary = $"{file}.{Guid.NewGuid():N}.tmp";
        try
        {
            long count;
            await using (var writer = new StreamWriter(temporary, append: false, new UTF8Encoding(false)) { NewLine = "\n" })
                count = format == "csv" ? await WriteCsvAsync(query, writer, report, ct) : await WriteJsonAsync(query, writer, format == "json", report, ct);
            File.Move(temporary, file, overwrite: true);
            return count;
        }
        catch
        {
            File.Delete(temporary);
            throw;
        }
    }

    private static async Task<long> WriteJsonAsync(DocumentQuery query, TextWriter writer, bool asArray, Action<long> report, CancellationToken ct)
    {
        long count = 0;
        if (asArray) await writer.WriteAsync("[");
        await foreach (var document in query.ReadAsync(ct: ct))
        {
            if (asArray) await writer.WriteAsync(count == 0 ? "\n" : ",\n");
            await writer.WriteAsync(BsonJson.ToJson(document, indented: asArray));
            if (!asArray) await writer.WriteLineAsync();
            if (++count % 1000 == 0) report(count);
        }
        if (asArray) await writer.WriteLineAsync(count == 0 ? "]" : "\n]");
        return count;
    }

    private static async Task<long> WriteCsvAsync(DocumentQuery query, TextWriter writer, Action<long> report, CancellationToken ct)
    {
        // The header needs every field any document has, so go through them twice.
        var columns = new List<string>();
        var known = new HashSet<string>();
        await foreach (var document in query.ReadAsync(ct: ct))
            foreach (var (name, _) in document.EnumerateFields())
                if (known.Add(name)) columns.Add(name);
        await writer.WriteLineAsync(string.Join(',', columns.Select(EscapeCsv)));

        long count = 0;
        await foreach (var document in query.ReadAsync(ct: ct))
        {
            var values = new Dictionary<string, BsonValue>();
            foreach (var (name, value) in document.EnumerateFields()) values[name] = value;
            await writer.WriteLineAsync(string.Join(',', columns.Select(column =>
                values.TryGetValue(column, out var value) ? EscapeCsv(ToCsv(value)) : "")));
            if (++count % 1000 == 0) report(count);
        }
        return count;
    }

    private static string ToCsv(BsonValue value)
    {
        if (value.IsNull) return "";
        if (value.Type == BsonType.String) return value.AsString;
        var json = BsonJson.ToJson(value);
        return json.StartsWith('"') ? json[1..^1] : json;
    }

    private static string EscapeCsv(string text)
        => text.AsSpan().ContainsAny("\",\r\n") ? $"\"{text.Replace("\"", "\"\"")}\"" : text;

    // ── Key-value store ──────────────────────────────────────────────────────

    public static IReadOnlyList<string> ListKeys(BLiteEngine engine)
        => engine.KvStore.ScanKeys().Take(MaxKeyValueEntries).Order(StringComparer.Ordinal).ToList();

    public static KeyValueEntry GetKeyValue(BLiteEngine engine, string key)
    {
        var (value, expiry) = ReadKeyValue(engine, key);
        DateTime? expiresAt = expiry > 0 ? new DateTime(expiry, DateTimeKind.Utc) : null;
        return IsText(value, out var text)
            ? new KeyValueEntry(key, value.Length, text, false, GetVersion(value), expiresAt)
            : new KeyValueEntry(key, value.Length, Convert.ToHexString(value), true, GetVersion(value), expiresAt);
    }

    /// <summary>Adds an entry, which must not exist.</summary>
    public static KeyValueEntry CreateKeyValue(BLiteEngine engine, string key, string text)
    {
        if (key == "" || Encoding.UTF8.GetByteCount(key) > 255) throw new HostException(HostException.Invalid, "A key has 1 to 255 bytes.");
        if (engine.KvStore.Exists(key)) throw new HostException(HostException.Invalid, $"The key '{key}' already exists.");
        StoreKeyValue(engine, key, text, null);
        return GetKeyValue(engine, key);
    }

    /// <summary>Changes a text and leaves the time it expires at as it is.</summary>
    /// <param name="version">The version the edit started from; <c>null</c> overwrites whatever is there.</param>
    public static KeyValueEntry SetKeyValue(BLiteEngine engine, string key, string text, string? version)
    {
        var (value, expiry) = ReadKeyValue(engine, key);
        if (version != null && version != GetVersion(value))
            throw new HostException(HostException.Conflict, "The value was changed by someone else after it was loaded.");
        if (!IsText(value, out _)) throw new HostException(HostException.Invalid, "A binary value cannot be edited as text.");
        TimeSpan? remaining = expiry > 0 ? new DateTime(expiry, DateTimeKind.Utc) - DateTime.UtcNow : null;
        // Setting it now without a time would keep it for ever.
        if (remaining <= TimeSpan.Zero) throw KeyNotFound(key);
        StoreKeyValue(engine, key, text, remaining);
        return GetKeyValue(engine, key);
    }

    private static void StoreKeyValue(BLiteEngine engine, string key, string text, TimeSpan? remaining)
    {
        var value = Encoding.UTF8.GetBytes(text);
        try
        {
            engine.KvStore.Set(key, value, remaining);
        }
        catch (InvalidOperationException ex)
        {
            throw new HostException(HostException.Invalid,
                $"The value is too large ({value.Length:N0} bytes): it has to fit one page of the database, which is 16 KB by default.", ex);
        }
    }

    private static (byte[] Value, long ExpiryTicks) ReadKeyValue(BLiteEngine engine, string key)
    {
        var (value, expiry) = ((BLiteKvStore)engine.KvStore).GetWithExpiry(key);
        return (value ?? throw KeyNotFound(key), expiry);
    }

    private static HostException KeyNotFound(string key)
        => new(HostException.NotFound, $"The key '{key}' does not exist any more. It may have expired.");

    private static bool IsText(byte[] value, out string text)
    {
        try
        {
            text = new UTF8Encoding(false, throwOnInvalidBytes: true).GetString(value);
            return !text.Any(c => char.IsControl(c) && c is not ('\n' or '\r' or '\t'));
        }
        catch (DecoderFallbackException)
        {
            text = "";
            return false;
        }
    }

    public static void DeleteKeyValue(BLiteEngine engine, string key) => engine.KvStore.Delete(key);

    private static T ParseEnum<T>(string text) where T : struct, Enum
        => Enum.TryParse<T>(text, out var value) && Enum.IsDefined(value)
            ? value
            : throw new HostException(HostException.BadRequest, $"'{text}' is not a valid {typeof(T).Name}.");
}
