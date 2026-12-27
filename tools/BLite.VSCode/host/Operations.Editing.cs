using System.Text.Json;
using BLite.Bson;
using BLite.Core;
using Change = BLite.VSCode.Host.UndoLog.Change;

namespace BLite.VSCode.Host;

// Changes to documents. Each one is recorded in the undo log.
public static partial class Operations
{
    public static async Task<StoredDocument> InsertAsync(BLiteEngine engine, UndoLog undo, string collectionName, string json, CancellationToken ct)
    {
        var collection = Open(engine, collectionName);
        using var parsed = ParseJson(json);
        var document = ReadNewDocument(collection, parsed.RootElement, await GetExampleAsync(collection, ct));
        var id = await collection.InsertAsync(document, ct);
        var stored = ToStored((await collection.FindByIdAsync(id, ct))!);
        undo.Add(collectionName, [new Change(stored.Id, null, stored.Version)]);
        undo.RememberKeyKinds(collection);
        return stored;
    }

    /// <param name="version">
    /// The version the edit started from; if the document has changed since, the edit is refused.
    /// <c>null</c> overwrites whatever is there.
    /// </param>
    public static async Task<StoredDocument> ReplaceAsync(
        BLiteEngine engine, UndoLog undo, string collectionName, string key, string json, string? version, CancellationToken ct)
    {
        var collection = Open(engine, collectionName);
        var stored = await FindAsync(collection, key, ct);
        EnsureVersion(stored, version);
        stored.TryGetId(out var id);

        using var parsed = ParseJson(json);
        if (parsed.RootElement.ValueKind == JsonValueKind.Object
            && parsed.RootElement.TryGetProperty("_id", out var newId) && BsonJson.ToId(newId, id.Type) != id)
            throw new HostException(HostException.Invalid, "_id: the id of a document cannot be changed. Duplicate the document instead.");

        var document = BsonJson.ToDocument(parsed.RootElement, stored, strict: true, id, collection.CreateDocument);
        return ToStored(await UpdateAsync(collection, undo, stored, document, ct));
    }

    /// <summary>Changes one field, given by its name or its path (<c>address.city</c>).</summary>
    /// <param name="text">The new value as typed, or <c>null</c> for a null.</param>
    /// <param name="expand">The fields shown as columns of their own; see <see cref="QueryAsync"/>.</param>
    public static async Task<Row> SetFieldAsync(
        BLiteEngine engine, UndoLog undo, string collectionName, string key, string field, string? text, string? version,
        IReadOnlyCollection<string> expand, CancellationToken ct)
    {
        var collection = Open(engine, collectionName);
        var stored = await FindAsync(collection, key, ct);
        EnsureVersion(stored, version);
        var document = WithField(collection, stored, field, text, await SampleTypeAsync(collection, field, ct));
        return ToRow(await UpdateAsync(collection, undo, stored, document, ct), expand);
    }

    /// <summary>Changes a field in the given documents, or in all that match a filter.</summary>
    public static async Task<EditResult> SetFieldInManyAsync(
        BLiteEngine engine, UndoLog undo, string collectionName, IReadOnlyList<string>? keys, string? filter, string field, string? text,
        Action<long> report, CancellationToken ct)
    {
        var collection = Open(engine, collectionName);
        var example = await SampleTypeAsync(collection, field, ct);
        // Compute every change once before writing any, so that a value that does not fit the
        // field of some document changes nothing.
        var affected = new List<string>();
        await foreach (var document in FindManyAsync(collection, keys, filter, ct))
            if (GetVersion(WithField(collection, document, field, text, example)) != GetVersion(document))
                affected.Add(GetKey(document));

        return await ChangeInBatchesAsync(undo, collectionName, affected, report, async batch =>
        {
            var changes = new List<Change>(batch.Length);
            var updates = new List<(BsonId, BsonDocument)>(batch.Length);
            foreach (var key in batch)
            {
                if (await collection.FindByIdAsync(DocumentKey.Parse(key), ct) is not { } stored) continue;
                var updated = WithField(collection, stored, field, text, example);
                updates.Add((DocumentKey.Parse(key), updated));
                changes.Add(new Change(key, stored, GetVersion(updated)));
            }
            await collection.UpdateBulkAsync(updates, CancellationToken.None);
            return changes;
        }, ct);
    }

    /// <summary>Deletes the given documents, or all that match a filter.</summary>
    public static async Task<EditResult> DeleteAsync(
        BLiteEngine engine, UndoLog undo, string collectionName, IReadOnlyList<string>? keys, string? filter, Action<long> report, CancellationToken ct)
    {
        var collection = Open(engine, collectionName);
        var affected = new List<string>();
        await foreach (var document in FindManyAsync(collection, keys, filter, ct)) affected.Add(GetKey(document));
        undo.RememberKeyKinds(collection);
        var canRestore = CanRestore(collection);

        return await ChangeInBatchesAsync(undo, collectionName, affected, report, async batch =>
        {
            var changes = new List<Change>(batch.Length);
            foreach (var key in batch)
                if (await collection.FindByIdAsync(DocumentKey.Parse(key), ct) is { } stored) changes.Add(new Change(key, stored, null));
            await collection.DeleteBulkAsync(changes.Select(change => DocumentKey.Parse(change.Key)).ToList(), CancellationToken.None);
            return changes;
        }, ct, canRestore);
    }

    /// <summary>How many documents match a filter, and whether a change to all of them could be undone.</summary>
    public static async Task<Measure> MeasureAsync(BLiteEngine engine, string collectionName, IReadOnlyList<string>? keys, string? filter, CancellationToken ct)
    {
        var collection = Open(engine, collectionName);
        long count = 0, size = 0;
        await foreach (var document in FindManyAsync(collection, keys, filter, ct))
        {
            count++;
            size += document.Size;
        }
        return new Measure(count, size <= UndoLog.MaxChangeSize, CanRestore(collection));
    }

    /// <summary>
    /// Whether deleted documents could be put back. Not if the keys of one of the application's
    /// indexes, a compound one for example, cannot be made without its classes.
    /// </summary>
    private static bool CanRestore(DynamicCollection collection) => collection.GetTypedKeyKinds() != null;

    /// <summary>
    /// Undoes or redoes a change. Documents that someone changed since are left alone. Returns
    /// <c>null</c> if there is nothing to revert.
    /// </summary>
    public static async Task<RevertResult?> RevertAsync(
        BLiteEngine engine, UndoLog undo, string collectionName, int? id, bool redo, CancellationToken ct)
    {
        if (undo.Find(collectionName, id, redo) is not { } entry) return null;
        var collection = Open(engine, collectionName);
        undo.RecallKeyKinds(collection);
        var inverse = new List<Change>(entry.Changes.Count);
        foreach (var batch in entry.Changes.Chunk(BatchSize))
        {
            var inserts = new List<BsonDocument>();
            var updates = new List<(BsonId, BsonDocument)>();
            var deletes = new List<BsonId>();
            var done = new List<Change>(batch.Length);
            foreach (var change in batch)
            {
                var key = DocumentKey.Parse(change.Key);
                var current = await collection.FindByIdAsync(key, ct);
                if ((current == null ? null : GetVersion(current)) != change.After) continue;

                var restored = change.Before == null ? null : Rebuild(change.Before, collection);
                if (restored == null) deletes.Add(key);
                else if (current == null) inserts.Add(restored);
                else updates.Add((key, restored));
                done.Add(new Change(change.Key, current, restored == null ? null : GetVersion(restored)));
            }
            if (deletes.Count > 0) await collection.DeleteBulkAsync(deletes, CancellationToken.None);
            if (updates.Count > 0) await collection.UpdateBulkAsync(updates, CancellationToken.None);
            if (inserts.Count > 0) await collection.InsertBulkAsync(inserts, CancellationToken.None);
            inverse.AddRange(done);
        }
        undo.Reverted(entry, inverse, redo);
        return new RevertResult(inverse.Count, entry.Changes.Count - inverse.Count,
            inverse.All(change => change.Before == null) ? "inserted" : inverse.All(change => change.After == null) ? "deleted" : "changed");
    }

    private static async Task<EditResult> ChangeInBatchesAsync(
        UndoLog undo, string collectionName, List<string> keys, Action<long> report, Func<string[], Task<List<Change>>> change, CancellationToken ct, bool canUndo = true)
    {
        List<Change>? changes = canUndo ? [] : null;
        long count = 0, size = 0;
        try
        {
            foreach (var batch in keys.Chunk(BatchSize))
            {
                // A cancellation keeps the batches already written, which can be undone.
                if (ct.IsCancellationRequested) break;
                var done = await change(batch);
                count += done.Count;
                size += done.Sum(item => (long)item.Before!.Size);
                if (size > UndoLog.MaxChangeSize) changes = null;
                changes?.AddRange(done);
                report(count);
            }
        }
        catch when (count > 0)
        {
            undo.Add(collectionName, changes ?? []);
            throw;
        }
        return new EditResult(count, undo.Add(collectionName, changes ?? []), ct.IsCancellationRequested && count < keys.Count);
    }

    private static async IAsyncEnumerable<BsonDocument> FindManyAsync(
        DynamicCollection collection, IReadOnlyList<string>? keys, string? filter,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
    {
        if (keys != null)
        {
            foreach (var key in keys)
                if (await collection.FindByIdAsync(DocumentKey.Parse(key), ct) is { } document) yield return document;
            yield break;
        }
        await foreach (var document in (await BuildQueryAsync(collection, filter, null, ct)).ReadAsync(ct: ct)) yield return document;
    }

    private static async Task<BsonDocument> UpdateAsync(DynamicCollection collection, UndoLog undo, BsonDocument stored, BsonDocument document, CancellationToken ct)
    {
        stored.TryGetId(out var id);
        if (!await collection.UpdateAsync(id, document, ct))
            throw new HostException(HostException.NotFound, "The document does not exist any more.");
        var saved = (await collection.FindByIdAsync(id, ct))!;
        if (GetVersion(saved) != GetVersion(stored))
            undo.Add(collection.Name, [new Change(GetKey(stored), stored, GetVersion(saved))]);
        return saved;
    }

    private static async Task<BsonValue?> SampleTypeAsync(DynamicCollection collection, string field, CancellationToken ct)
        => (await SampleFieldsAsync(collection, ct)).TryGetValue(field, out var sample) && !sample.Value.IsNull ? sample.Value : default(BsonValue?);

    /// <summary>A copy of a document with one field changed or added.</summary>
    /// <param name="example">A value the field has in another document: the type for a field that is missing or null here.</param>
    private static BsonDocument WithField(DynamicCollection collection, BsonDocument stored, string field, string? text, BsonValue? example)
    {
        if (field == "_id") throw new HostException(HostException.Invalid, "_id: the id of a document cannot be changed.");
        stored.TryGetId(out var id);
        // A field of the document may have a dot in its own name.
        string[] path = stored.TryGetValue(field, out _) ? [field] : field.Split('.');
        return Set(stored, 0);

        BsonDocument Set(BsonDocument? parent, int depth)
        {
            var name = path[depth];
            var fields = parent?.EnumerateFields().ToList() ?? [];
            var index = fields.FindIndex(item => item.Name == name);
            var current = index < 0 ? BsonValue.Null : fields[index].Value;

            BsonValue updated;
            if (depth < path.Length - 1)
            {
                if (!current.IsNull && !current.IsDocument)
                    throw new HostException(HostException.Invalid, $"{string.Join('.', path[..(depth + 1)])} is not an object in every document.");
                updated = BsonValue.FromDocument(Set(current.IsNull ? null : current.AsDocument, depth + 1));
            }
            else if (text == null)
            {
                updated = BsonValue.Null;
            }
            else
            {
                var reference = !current.IsNull ? current : example;
                using var parsed = ParseTyped(text, reference);
                updated = BsonJson.ToValue(parsed.RootElement, reference, field, collection.CreateDocument);
            }

            if (index < 0) fields.Add((name, updated));
            else fields[index] = (name, updated);
            return collection.CreateDocument([.. fields.Select(item => item.Name), "_id"], builder =>
            {
                if (depth == 0) builder.AddId(id);
                foreach (var (key, value) in fields)
                    if (depth > 0 || key != "_id") builder.Add(key, value);
            });
        }
    }

    /// <summary>
    /// Writes a document anew. Its bytes refer to field names by number, and the numbers are only
    /// certain while the engine that read it is open.
    /// </summary>
    private static BsonDocument Rebuild(BsonDocument document, DynamicCollection collection)
    {
        var hasId = document.TryGetId(out var id);
        var fields = document.EnumerateFields().Select(field => (field.Name, Value: Copy(field.Value))).ToList();
        return collection.CreateDocument([.. fields.Select(field => field.Name), "_id"], builder =>
        {
            foreach (var (name, value) in fields)
                if (name == "_id" && hasId) builder.AddId(id);
                else builder.Add(name, value);
        });

        BsonValue Copy(BsonValue value)
            => value.IsDocument ? BsonValue.FromDocument(Rebuild(value.AsDocument, collection))
                : value.IsArray && !value.IsCoordinates ? BsonValue.FromArray(value.AsArray.Select(Copy).ToList())
                : value;
    }
}
