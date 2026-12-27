using BLite.Bson;
using BLite.Core;
using BLite.Core.Indexing;

namespace BLite.VSCode.Host;

/// <summary>
/// The latest changes made to the documents of a database, to undo and redo them. It holds the
/// stored documents rather than JSON, so undoing restores every type. It lives in memory only.
/// </summary>
public sealed class UndoLog
{
    /// <summary>The largest change that can be undone, in bytes of the documents it replaced.</summary>
    public const long MaxChangeSize = 64L * 1024 * 1024;

    private const int MaxEntries = 100;

    private readonly object _lock = new();
    // The latest last.
    private readonly List<Entry> _undo = [];
    private readonly List<Entry> _redo = [];
    private readonly Dictionary<string, IReadOnlyDictionary<string, TypedKeyKind>> _keyKinds = [];
    private int _nextId = 1;

    /// <param name="Before">The document before the change; <c>null</c> if the change inserted it.</param>
    /// <param name="After">Its version after the change; <c>null</c> if the change deleted it.</param>
    public sealed record Change(string Key, BsonDocument? Before, string? After);

    public sealed record Entry(int Id, string Collection, IReadOnlyList<Change> Changes)
    {
        public long Size { get; } = Changes.Sum(change => (long)(change.Before?.Size ?? 0));
    }

    /// <summary>Records a change and returns the id to undo it by, or <c>null</c> if it is too large.</summary>
    public int? Add(string collection, IReadOnlyList<Change> changes)
    {
        lock (_lock)
        {
            // Redoing would now put back something that no longer follows from what is stored.
            _redo.RemoveAll(entry => entry.Collection == collection);
            return changes.Count == 0 ? null : Push(_undo, collection, changes);
        }
    }

    /// <summary>The change to undo or redo: the given one, or the latest of the collection.</summary>
    public Entry? Find(string collection, int? id, bool redo)
    {
        lock (_lock)
            return (redo ? _redo : _undo).FindLast(entry => entry.Collection == collection && (id == null || entry.Id == id));
    }

    /// <summary>Replaces an entry that was undone (or redone) with the one that reverts that.</summary>
    public void Reverted(Entry entry, IReadOnlyList<Change> inverse, bool redo)
    {
        lock (_lock)
        {
            (redo ? _redo : _undo).Remove(entry);
            if (inverse.Count > 0) Push(redo ? _undo : _redo, entry.Collection, inverse);
        }
    }

    /// <summary>
    /// Keeps the types of an application's indexes, which putting deleted documents back needs and
    /// an emptied index may not tell any more.
    /// </summary>
    public void RememberKeyKinds(DynamicCollection collection)
    {
        if (collection.GetTypedKeyKinds() is not { Count: > 0 } kinds) return;
        lock (_lock) _keyKinds[collection.Name] = kinds;
    }

    public void RecallKeyKinds(DynamicCollection collection)
    {
        lock (_lock)
            if (_keyKinds.TryGetValue(collection.Name, out var kinds)) collection.AssumeTypedKeyKinds(kinds);
    }

    /// <summary>Drops the changes of a collection that was deleted or emptied.</summary>
    public void Forget(string collection)
    {
        lock (_lock)
        {
            _undo.RemoveAll(entry => entry.Collection == collection);
            _redo.RemoveAll(entry => entry.Collection == collection);
        }
    }

    private int? Push(List<Entry> entries, string collection, IReadOnlyList<Change> changes)
    {
        var entry = new Entry(_nextId++, collection, changes);
        if (entry.Size > MaxChangeSize) return null;
        entries.Add(entry);
        while (entries.Count > MaxEntries || entries.Sum(e => e.Size) > 2 * MaxChangeSize) entries.RemoveAt(0);
        return entry.Id;
    }
}
