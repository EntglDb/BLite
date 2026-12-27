using System;
using System.Collections.Generic;
using System.Linq;
using BLite.Bson;
using BLite.Core.Indexing;
using BLite.Core.Query;
using BLite.Core.Storage;

namespace BLite.Core;

// The B-tree indexes of a typed collection, when it is opened through the schema-less API (#362).
//
// Their entries are [key of the property][document id], and the key depends on the .NET type of the
// property, which the document does not tell: an Int32 can be an int, an enum or a DateOnly. The type
// is read from the index's key format, recorded by the typed collection, or deduced from the entries
// already there. A write whose key cannot be derived is refused before anything is written.
public sealed partial class DynamicCollection
{
    /// <summary>How the typed keys of an index derive from a stored document.</summary>
    private sealed class TypedKeySource
    {
        public TypedKeyKind Kind { get; init; }

        /// <summary>
        /// The property is not nullable, so a document without the field is indexed under the default
        /// of its type, as long as it has the document that would hold the field.
        /// </summary>
        public bool MissingIsDefault { get; init; }

        /// <summary>The document that holds the field, for a nested path.</summary>
        public FieldPath? Parent { get; init; }
    }

    // Entries looked at to deduce the type of the keys, and how many may not fit: an entry an
    // earlier release left behind after changing the document (#362) must not hide the others.
    private const int TypedKeySamples = 32;
    private const int MinTypedKeyMatchPercent = 75;

    /// <summary>How to derive the keys of a typed index, or null if that is not possible (yet).</summary>
    private TypedKeySource? ResolveTypedKeys(DynamicSecondaryIndex idx, ulong txnId)
    {
        if (idx.TypedKeys != null) return idx.TypedKeys;
        if (idx.Options.Fields.Length != 1) return null; // a compound key: the types of its values are not recorded

        var recorded = TypedIndexKey.KindOf(idx.KeyFormat);
        if (recorded == TypedKeyKind.Unknown) return null;

        var candidates = recorded is { } only ? new[] { only } : TypedIndexKey.KnownKinds;
        var matches    = new int[candidates.Length];
        var samples    = 0;
        foreach (var entry in idx.BTree!.Range(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, txnId))
        {
            var document = ReadDocumentAt(entry.Location, txnId);
            if (document == null || !document.TryGetId(out var id)) continue;
            var idKey = new IndexKey(id.ToBytes());
            if (!TypedIndexKey.EndsWithId(entry.Key, idKey)) continue; // written by this API up to 5.4

            samples++;
            if (idx.Path.TryGetNestedValue(document, out var value))
            {
                var userKey = entry.Key.Data[..^idKey.Data.Length];
                for (int i = 0; i < candidates.Length; i++)
                    if (TypedIndexKey.FromBsonValue(candidates[i], value) is { } key && key.Data.SequenceEqual(userKey))
                        matches[i]++;
            }
            if (samples == TypedKeySamples) break;
        }

        TypedKeyKind kind;
        if (samples == 0)
        {
            // Nothing to compare with: only a recorded type, or one known from before, is certain.
            if ((recorded ?? idx.AssumedKind) is not { } known) return null;
            kind = known;
        }
        else
        {
            var best = matches.Max();
            if (best * 100 < samples * MinTypedKeyMatchPercent) return null;
            if (matches.Count(m => m == best) == 1)
                kind = candidates[Array.IndexOf(matches, best)];
            else if (idx.AssumedKind is { } assumed && Array.IndexOf(candidates, assumed) is >= 0 and var i && matches[i] == best)
                kind = assumed;
            else
                return null;
        }

        var dot = idx.FieldPath.LastIndexOf('.');
        return idx.TypedKeys = new TypedKeySource
        {
            Kind = kind,
            MissingIsDefault = IsNotNullable(idx.FieldPath),
            Parent = dot < 0 ? null : new FieldPath(idx.FieldPath[..dot])
        };
    }

    /// <summary>
    /// The type of the keys of each typed index, by index name. <c>null</c> if one cannot be told:
    /// then this API cannot insert documents, not even one it has just deleted.
    /// </summary>
    internal IReadOnlyDictionary<string, TypedKeyKind>? GetTypedKeyKinds()
    {
        var kinds = new Dictionary<string, TypedKeyKind>(StringComparer.OrdinalIgnoreCase);
        foreach (var (name, idx) in _secondaryIndexes)
        {
            if (!idx.HasTypedKeys) continue;
            if (ResolveTypedKeys(idx, 0) is not { } source) return null;
            kinds[name] = source.Kind;
        }
        return kinds;
    }

    /// <summary>
    /// Passes on what <see cref="GetTypedKeyKinds"/> told earlier. In a file of 5.4 or earlier only
    /// the entries tell the type, so once the last document is deleted nothing does.
    /// </summary>
    internal void AssumeTypedKeyKinds(IReadOnlyDictionary<string, TypedKeyKind> kinds)
    {
        foreach (var (name, kind) in kinds)
            if (_secondaryIndexes.TryGetValue(name, out var idx) && idx.HasTypedKeys) idx.AssumedKind = kind;
    }

    /// <summary>Whether the schema the typed collection stored says that a field is never null.</summary>
    private bool IsNotNullable(string fieldPath)
    {
        var root = _storage.GetCollectionMetadata(_collectionName)?.SchemaRootPageId ?? 0;
        var schema = _storage.GetSchemas(root).LastOrDefault();
        BsonField? field = null;
        foreach (var name in fieldPath.Split('.'))
        {
            field = schema?.Fields.FirstOrDefault(f => f.Name.Equals(name, StringComparison.OrdinalIgnoreCase));
            schema = field?.NestedSchema;
        }
        return field is { IsNullable: false };
    }

    /// <summary>
    /// Derives the key of <paramref name="document"/>, without its id: null if the document has no
    /// entry. Returns false if the property cannot hold the value of the document.
    /// </summary>
    private static bool TryGetTypedKey(DynamicSecondaryIndex idx, TypedKeySource source, BsonDocument document, out IndexKey? userKey)
    {
        userKey = null;
        if (idx.Path.TryGetNestedValue(document, out var value))
        {
            if (value.Type == BsonType.Null) return true;
            userKey = TypedIndexKey.FromBsonValue(source.Kind, value);
            return userKey != null;
        }

        if (source.MissingIsDefault
            && (source.Parent is not { } parent || (parent.TryGetNestedValue(document, out var holder) && holder.Type == BsonType.Document)))
            userKey = TypedIndexKey.OfDefault(source.Kind);
        return true;
    }

    /// <summary>
    /// The typed counterpart of the B-tree checks in <see cref="ValidateWrite"/>. Also refuses a
    /// write whose key cannot be derived, unless no indexed field changes.
    /// </summary>
    private void ValidateTypedKey(string name, DynamicSecondaryIndex idx, BsonId id, IndexKey idKey, BsonDocument document, BsonDocument? oldDocument, ulong txnId)
    {
        if (ResolveTypedKeys(idx, txnId) is not { } source)
        {
            if (oldDocument != null && IndexedFieldsAreUnchanged(idx, oldDocument, document)) return;
            throw new BLiteValidationException(
                $"The schema-less API cannot write this document to collection '{_collectionName}': index '{name}' on " +
                $"[{string.Join(", ", idx.Options.Fields)}] belongs to a typed collection, and its keys cannot be derived from the stored document. " +
                "Write the document through the typed collection, or drop the index. For an empty index on a single field, " +
                "opening the typed collection once with BLite 5.5 or later is enough.");
        }

        if (!TryGetTypedKey(idx, source, document, out var userKey))
            throw new BLiteValidationException(
                $"The value of field '{idx.FieldPath}' does not have the type that index '{name}' of the typed collection '{_collectionName}' holds ({source.Kind}).");
        if (userKey is not { } key) return;

        // An unchanged key keeps its entry, so it is neither size-checked nor checked for uniqueness.
        if (oldDocument != null && TryGetTypedKey(idx, source, oldDocument, out var oldKey)
            && oldKey is { } old && old.Data.SequenceEqual(key.Data))
            return;

        var size = key.Data.Length + idKey.Data.Length;
        if (size > idx.BTree!.MaxKeySize)
            throw new BLiteValidationException(
                $"Key of {size} bytes is too large for index '{name}' (maximum {idx.BTree.MaxKeySize} bytes).");

        if (idx.Options.Unique && TypedIndexKey.HeldByAnotherDocument(idx.BTree, key, idKey, fixedSizeId: id.Type != BsonIdType.String, txnId))
            throw new BLiteValidationException($"Duplicate key violation for unique index '{name}'");
    }

    /// <summary>Whether both documents have every indexed field, with the same value.</summary>
    private static bool IndexedFieldsAreUnchanged(DynamicSecondaryIndex idx, BsonDocument oldDocument, BsonDocument newDocument)
        => idx.Options.Fields.Select(field => new FieldPath(field)).All(path =>
            path.TryGetNestedValue(oldDocument, out var oldValue)
            && path.TryGetNestedValue(newDocument, out var newValue)
            && oldValue.Equals(newValue));

    private void TypedIndexInsert(DynamicSecondaryIndex idx, BsonDocument document, DocumentLocation location, ulong txnId)
    {
        // Both hold after ValidateTypedKey; a rebuild can meet a document written before the check.
        if (ResolveTypedKeys(idx, txnId) is not { } source || !TryGetTypedKey(idx, source, document, out var userKey))
            throw new InvalidOperationException(
                $"The key of index on '{idx.FieldPath}' of the typed collection '{_collectionName}' cannot be derived from a document.");

        if (userKey is { } key)
            idx.BTree!.Insert(TypedIndexKey.Compose(key, IdKeyOf(document)), location, txnId);
    }

    private void TypedIndexDelete(DynamicSecondaryIndex idx, BsonDocument document, DocumentLocation location, ulong txnId)
    {
        if (ResolveTypedKeys(idx, txnId) is { } source && TryGetTypedKey(idx, source, document, out var userKey))
        {
            if (userKey is not { } key) return;
            if (idx.BTree!.Delete(TypedIndexKey.Compose(key, IdKeyOf(document)), location, txnId)) return;
        }

        // The key cannot be derived, or an earlier release wrote another one.
        foreach (var entry in EntriesAt(idx, location, txnId))
            idx.BTree!.Delete(entry, location, txnId);
    }

    private void TypedIndexUpdate(DynamicSecondaryIndex idx, BsonDocument? oldDocument, BsonDocument newDocument, DocumentLocation oldLocation, DocumentLocation newLocation, ulong txnId)
    {
        var moved = !oldLocation.Equals(newLocation);
        if (ResolveTypedKeys(idx, txnId) is not { } source)
        {
            // ValidateTypedKey let the write through because no indexed field changes.
            if (moved)
                foreach (var entry in EntriesAt(idx, oldLocation, txnId))
                    idx.BTree!.Relocate(entry, oldLocation, newLocation, txnId);
            return;
        }

        // An unchanged key keeps its entry, re-pointed if the document moved (see IndexUpdate).
        if (oldDocument != null
            && TryGetTypedKey(idx, source, oldDocument, out var oldKey)
            && TryGetTypedKey(idx, source, newDocument, out var newKey)
            && (oldKey is { } a && newKey is { } b ? a.Data.SequenceEqual(b.Data) : oldKey == null && newKey == null))
        {
            if (!moved || oldKey is not { } key
                || idx.BTree!.Relocate(TypedIndexKey.Compose(key, IdKeyOf(oldDocument)), oldLocation, newLocation, txnId))
                return;
        }

        if (oldDocument != null) TypedIndexDelete(idx, oldDocument, oldLocation, txnId);
        TypedIndexInsert(idx, newDocument, newLocation, txnId);
    }

    /// <summary>The keys of the entries that point to a location. Reads the whole index.</summary>
    private static List<IndexKey> EntriesAt(DynamicSecondaryIndex idx, DocumentLocation location, ulong txnId)
        => idx.BTree!.Range(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, txnId)
            .Where(entry => entry.Location.Equals(location))
            .Select(entry => entry.Key)
            .ToList();

    private static IndexKey IdKeyOf(BsonDocument document)
        => document.TryGetId(out var id) ? new IndexKey(id.ToBytes())
            : throw new InvalidOperationException("The document has no _id.");

    /// <summary>An empty index with the keys of <paramref name="idx"/>, or null if they cannot be derived.</summary>
    private DynamicSecondaryIndex? CreateTypedCopy(DynamicSecondaryIndex idx)
        => ResolveTypedKeys(idx, 0UL) is { } source
            ? new DynamicSecondaryIndex(new BTreeIndex(_storage, idx.Options), idx.FieldPath, idx.Options) { KeyFormat = idx.KeyFormat, TypedKeys = source }
            : null;

    /// <summary>
    /// Adds an index on several properties, left empty: only the typed collection knows its keys.
    /// Its key format makes the typed collection fill it when it opens. Until then, this API does
    /// not write to the collection (see <see cref="ValidateTypedKey"/>).
    /// </summary>
    internal void AddCompoundIndex(string name, string[] fieldPaths, bool unique)
    {
        var options = unique ? IndexOptions.CreateUnique(fieldPaths) : IndexOptions.CreateBTree(fieldPaths);
        _secondaryIndexes.Add(name, new DynamicSecondaryIndex(new BTreeIndex(_storage, options), fieldPaths[0], options)
        {
            KeyFormat = TypedIndexKey.FormatOf(TypedKeyKind.Unknown)
        });
        PersistIndexMetadata();
    }

    /// <summary>
    /// What a range over a schema-less index would return, for a typed one: the documents whose
    /// value is between two keys of <see cref="DynamicIndexKey"/>, in their order. Reads every
    /// document, since the order of typed keys depends on the .NET type.
    /// </summary>
    private List<DocumentLocation> ScanInIndexOrder(DynamicSecondaryIndex idx, IndexKey minKey, IndexKey maxKey, bool ascending, ulong txnId)
    {
        var found = new List<(IndexKey Key, DocumentLocation Location)>();
        foreach (var entry in _primaryIndex.Range(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, txnId))
        {
            var document = ReadDocumentAt(entry.Location, txnId);
            if (document != null && idx.Path.TryGetNestedValue(document, out var value)
                && DynamicIndexKey.FromBsonValue(value) is { } key && key >= minKey && key <= maxKey)
                found.Add((key, entry.Location));
        }

        var ordered = ascending ? found.OrderBy(item => item.Key) : found.OrderByDescending(item => item.Key);
        return ordered.Select(item => item.Location).ToList();
    }
}
