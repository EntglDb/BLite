using System.Runtime.CompilerServices;
using BLite.Bson;
using BLite.Core;
using BLite.Core.Query.Blql;

namespace BLite.VSCode.Host;

/// <summary>
/// A filter and a sort over a collection: a BLQL query or, since BLQL has no full-text operator, a
/// search in a full-text index whose results are filtered.
/// </summary>
/// <param name="search">The index to search and the words to look for; the best match comes first unless there is a sort.</param>
public sealed class DocumentQuery(DynamicCollection collection, BlqlFilter filter, BlqlSort? sort, (string Index, string Text)? search)
{
    public async IAsyncEnumerable<BsonDocument> ReadAsync(int skip = 0, int take = int.MaxValue, [EnumeratorCancellation] CancellationToken ct = default)
    {
        if (search == null)
        {
            var query = collection.Query(filter).Skip(skip).Take(take);
            if (sort != null) query = query.Sort(sort);
            await foreach (var document in query.AsAsyncEnumerable(ct)) yield return document;
            yield break;
        }

        var found = SearchAsync(ct);
        if (sort != null)
        {
            var all = new List<BsonDocument>();
            await foreach (var document in found) all.Add(document);
            foreach (var document in all.Order(Comparer<BsonDocument>.Create(sort.ToComparison())).Skip(skip).Take(take)) yield return document;
            yield break;
        }
        await foreach (var document in found)
        {
            if (skip-- > 0) continue;
            if (take-- == 0) yield break;
            yield return document;
        }
    }

    public async Task<int> CountAsync(CancellationToken ct)
    {
        if (search == null) return await collection.Query(filter).CountAsync(ct);
        var count = 0;
        await foreach (var _ in SearchAsync(ct)) count++;
        return count;
    }

    private async IAsyncEnumerable<BsonDocument> SearchAsync([EnumeratorCancellation] CancellationToken ct)
    {
        await foreach (var result in collection.FullTextSearchAsync(search!.Value.Index, search.Value.Text, int.MaxValue, ct: ct))
            if (filter.Matches(result.Document)) yield return result.Document;
    }
}
