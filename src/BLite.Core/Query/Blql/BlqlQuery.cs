using System;
using System.Collections.Generic;
using System.Threading;
using BLite.Bson;

namespace BLite.Core.Query.Blql;

/// <summary>
/// Fluent query builder for BLQL — the BLite Query Language.
/// Operates on <see cref="DynamicCollection"/> and returns <see cref="BsonDocument"/> results.
/// 
/// Inspired by MQL (MongoDB Query Language) semantics, supporting:
/// filtering, sorting, field projection, skip and limit.
///
/// Usage:
/// <code>
/// // Simple query
/// var docs = collection.Query()
///     .Filter(BlqlFilter.And(
///         BlqlFilter.Eq("status", "active"),
///         BlqlFilter.Gt("age", 18)))
///     .OrderBy("name")
///     .Skip(0).Take(20)
///     .ToList();
///
/// // One-liner with shorthand
/// var docs = collection.Query(BlqlFilter.Eq("email", "alice@example.com"))
///     .First();
///
/// // With projection
/// var docs = collection.Query()
///     .Filter(BlqlFilter.Exists("email"))
///     .Project(BlqlProjection.Include("name", "email"))
///     .OrderByDescending("createdAt")
///     .ToList();
/// </code>
/// </summary>
public sealed class BlqlQuery
{
    private readonly DynamicCollection _collection;
    private BlqlFilter _filter = BlqlFilter.Empty;
    private BlqlSort? _sort;
    private BlqlProjection _projection = BlqlProjection.All;
    private int _skip = 0;
    private int? _take;

    internal BlqlQuery(DynamicCollection collection)
    {
        _collection = collection ?? throw new ArgumentNullException(nameof(collection));
    }

    // ── Filter ─────────────────────────────────────────────────────────────

    /// <summary>Sets the filter for this query, replacing any previously set filter.</summary>
    public BlqlQuery Filter(BlqlFilter filter)
    {
        _filter = filter ?? BlqlFilter.Empty;
        return this;
    }

    /// <summary>Adds an additional AND condition to the existing filter.</summary>
    public BlqlQuery And(BlqlFilter filter)
    {
        _filter = _filter == BlqlFilter.Empty ? filter : BlqlFilter.And(_filter, filter);
        return this;
    }

    /// <summary>Adds an additional OR condition to the existing filter.</summary>
    public BlqlQuery Or(BlqlFilter filter)
    {
        _filter = _filter == BlqlFilter.Empty ? filter : BlqlFilter.Or(_filter, filter);
        return this;
    }

    // ── Sort ───────────────────────────────────────────────────────────────

    /// <summary>Sorts results by the given field ascending.</summary>
    public BlqlQuery OrderBy(string field)
    {
        _sort = BlqlSort.Ascending(field);
        return this;
    }

    /// <summary>Sorts results by the given field descending.</summary>
    public BlqlQuery OrderByDescending(string field)
    {
        _sort = BlqlSort.Descending(field);
        return this;
    }

    /// <summary>Sorts results using the given sort specification.</summary>
    public BlqlQuery Sort(BlqlSort sort)
    {
        _sort = sort;
        return this;
    }

    /// <summary>
    /// Sorts results using a JSON sort string (MQL-style).
    /// Example: <c>"{ \"name\": 1, \"age\": -1 }"</c>
    /// </summary>
    public BlqlQuery Sort(string sortJson)
    {
        _sort = BlqlSortParser.Parse(sortJson);
        return this;
    }

    // ── Paging ─────────────────────────────────────────────────────────────

    /// <summary>Skips the first N matching documents.</summary>
    public BlqlQuery Skip(int count)
    {
        if (count < 0) throw new ArgumentOutOfRangeException(nameof(count), "Skip must be >= 0");
        _skip = count;
        return this;
    }

    /// <summary>Returns at most N matching documents.</summary>
    public BlqlQuery Take(int count)
    {
        if (count < 0) throw new ArgumentOutOfRangeException(nameof(count), "Take must be >= 0");
        _take = count;
        return this;
    }

    /// <summary>Equivalent to <see cref="Take(int)"/> — alias for familiarity with SQL/MQL.</summary>
    public BlqlQuery Limit(int count) => Take(count);

    // ── Projection ─────────────────────────────────────────────────────────

    /// <summary>Projects results using the given projection specification.</summary>
    public BlqlQuery Project(BlqlProjection projection)
    {
        _projection = projection ?? BlqlProjection.All;
        return this;
    }

    // ── Execution ──────────────────────────────────────────────────────────

    /// <summary>
    /// Executes the query and returns a lazy enumerable of matching <see cref="BsonDocument"/> instances.
    /// Sorting, if specified, materializes all results into a list first.
    /// </summary>
    public IEnumerable<BsonDocument> AsEnumerable()
    {
        return Task.Run(async () =>
        {
            var result = new List<BsonDocument>();
            await foreach(var item in AsAsyncEnumerable())
            {
                result.Add(item);
            }
            return result;
        }).GetAwaiter().GetResult();
    }

    /// <summary>Executes the query and returns all results as a <see cref="List{T}"/>.</summary>
    public List<BsonDocument> ToList()
    {
        var result = new List<BsonDocument>();
        foreach (var doc in AsEnumerable()) result.Add(doc);
        return result;
    }

    /// <summary>Returns the count of documents matching the filter (ignores skip/take).</summary>
    public int Count()
    {
        return CountAsync().GetAwaiter().GetResult();
    }

    public async Task<int> CountAsync(CancellationToken cancellationToken = default)
    {
        int count = 0;
        var filter = BlqlFilter.SplitNearVector(_filter, out var vector);
        if (vector != null)
        {
            await foreach (var _ in VectorSearchSource(vector, filter, cancellationToken).WithCancellation(cancellationToken).ConfigureAwait(false))
                count++;
            return count;
        }
        await foreach (var doc in GetScanSource(filter, cancellationToken).WithCancellation(cancellationToken))
            if (filter.Matches(doc)) count++;
        return count;
    }

    /// <summary>
    /// Returns the first document of the query, as <see cref="ToList"/> would return it (sort, skip
    /// and take applied), or <c>null</c> if there is none.
    /// </summary>
    public BsonDocument? FirstOrDefault()
    {
        return FirstOrDefaultAsync().GetAwaiter().GetResult();
    }

    public async Task<BsonDocument?> FirstOrDefaultAsync(CancellationToken cancellationToken = default)
    {
        // The first item of the query itself, so Sort/OrderBy and Skip are honoured (#266); with a
        // single-key sort on an indexed field this stops after the first index entry that matches.
        await foreach (var doc in AsAsyncEnumerable(cancellationToken).WithCancellation(cancellationToken).ConfigureAwait(false))
            return doc;
        return null;
    }

    /// <summary>Returns the first document of the query (see <see cref="FirstOrDefault"/>) or throws <see cref="InvalidOperationException"/>.</summary>
    public BsonDocument First()
    {
        return FirstOrDefault()
            ?? throw new InvalidOperationException("Sequence contains no matching documents.");
    }

    public async Task<BsonDocument> FirstAsync(CancellationToken cancellationToken = default)
    {
        return (await FirstOrDefaultAsync(cancellationToken))
            ?? throw new InvalidOperationException("Sequence contains no matching documents.");
    }

    /// <summary>
    /// Returns true if the query returns at least one document, as <see cref="ToList"/> would return
    /// them (skip and take applied).
    /// </summary>
    public bool Any()
    {
        return AnyAsync().GetAwaiter().GetResult();
    }

    public async Task<bool> AnyAsync(CancellationToken cancellationToken = default)
    {
        // Skip and Take narrow the result (#266); the sort cannot change whether one is left.
        var filter = BlqlFilter.SplitNearVector(_filter, out var vector);
        if (_take == 0) return false;
        int toSkip = _skip;
        var source = vector != null ? VectorSearchSource(vector, filter, cancellationToken) : GetScanSource(filter, cancellationToken);
        await foreach (var doc in source.WithCancellation(cancellationToken))
        {
            if (vector == null && !filter.Matches(doc)) continue;
            if (toSkip == 0) return true;
            toSkip--;
        }
        return false;
    }

    /// <summary>Returns true if the query returns no document (see <see cref="Any"/>).</summary>
    public bool None() => !Any();

    public async Task<bool> NoneAsync(CancellationToken cancellationToken = default) => !await AnyAsync(cancellationToken);

    /// <summary>Executes the query asynchronously and yields documents via async enumerable.</summary>
    public async IAsyncEnumerable<BsonDocument> AsAsyncEnumerable(
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        var filterRef = BlqlFilter.SplitNearVector(_filter, out var vector);

        if (vector != null)
        {
            // $nearVector (#346): the k nearest documents from the vector index, nearest first,
            // then the other conditions. A sort reorders them (ties keep distance order).
            var hits = new List<BsonDocument>();
            await foreach (var doc in VectorSearchSource(vector, filterRef, ct).WithCancellation(ct).ConfigureAwait(false))
                hits.Add(doc);
            IEnumerable<BsonDocument> nearest = _sort != null
                ? System.Linq.Enumerable.OrderBy(hits, d => d, new ComparisonComparer<BsonDocument>(_sort.ToComparison()))
                : hits;

            int vs = 0, vt = 0;
            foreach (var doc in nearest)
            {
                ct.ThrowIfCancellationRequested();
                if (vs < _skip) { vs++; continue; }
                if (_take.HasValue && vt >= _take.Value) yield break;
                yield return _projection.IsIdentity ? doc : _collection.ProjectDocument(doc, _projection);
                vt++;
            }
            yield break;
        }

        if (_sort != null)
        {
            // Optimization: single-key sort on an indexed field — use the B-tree for ordering
            // instead of materializing all documents ("top-N via index" pattern).
            // Only when the filter's index candidate is on the sort field (#339): the index has no
            // entry for a document that lacks the field or holds an un-keyed type, and it orders
            // keys of different type classes by their bytes, not by BsonValueComparer's type
            // order. A range or equality operator matches only keyed values of its bound's type
            // class (#267), which the index holds in comparer order.
            if (_sort.Keys.Count == 1
                && filterRef.TryGetIndexCandidate(out var fc)
                && string.Equals(fc.Field, _sort.Keys[0].Field, StringComparison.OrdinalIgnoreCase))
            {
                var sortKey = _sort.Keys[0];
                var sortIndexName = _collection.FindBTreeIndexForField(sortKey.Field);
                if (sortIndexName != null)
                {
                    bool ascending = !sortKey.Descending;
                    // Narrow the index scan by the filter's bounds, unless they are an ObjectId range.
                    object? min = null, max = null;
                    if (!IsObjectIdRange(fc))
                        (min, max) = (fc.Min, fc.Max);

                    // Index order is not ObjectId order (see IsObjectIdRange): from the first
                    // ObjectId sort value on, collect the matches and sort them in memory.
                    List<BsonDocument>? sortInMemory = null;
                    int sk = 0, tk = 0;
                    await foreach (var doc in _collection.QueryIndexAsync(sortIndexName, min, max, ascending, asBlqlCompares: true).WithCancellation(ct).ConfigureAwait(false))
                    {
                        ct.ThrowIfCancellationRequested();
                        if (!filterRef.Matches(doc)) continue;
                        if (sortInMemory != null
                            || (doc.TryGetValue(sortKey.Field, out var sortValue) && sortValue.Type == BsonType.ObjectId))
                        {
                            (sortInMemory ??= new List<BsonDocument>()).Add(doc);
                            continue;
                        }
                        if (sk < _skip) { sk++; continue; }
                        if (_take.HasValue && tk >= _take.Value) yield break;
                        yield return _projection.IsIdentity ? doc : _collection.ProjectDocument(doc, _projection);
                        tk++;
                    }
                    if (sortInMemory != null)
                    {
                        sortInMemory.Sort(new ComparisonComparer<BsonDocument>(_sort.ToComparison()));
                        foreach (var doc in sortInMemory)
                        {
                            ct.ThrowIfCancellationRequested();
                            if (sk < _skip) { sk++; continue; }
                            if (_take.HasValue && tk >= _take.Value) yield break;
                            yield return _projection.IsIdentity ? doc : _collection.ProjectDocument(doc, _projection);
                            tk++;
                        }
                    }
                    yield break;
                }
            }

            // Fallback: full scan + in-memory sort (index narrowing still applies for the filter)
            var all = new List<BsonDocument>();
            await foreach (var doc in GetScanSource(filterRef, ct).WithCancellation(ct).ConfigureAwait(false))
                if (filterRef.Matches(doc)) all.Add(doc);

            all.Sort(new ComparisonComparer<BsonDocument>(_sort.ToComparison()));

            int s = 0, t = 0;
            foreach (var doc in all)
            {
                ct.ThrowIfCancellationRequested();
                if (s < _skip) { s++; continue; }
                if (_take.HasValue && t >= _take.Value) yield break;
                yield return _projection.IsIdentity ? doc : _collection.ProjectDocument(doc, _projection);
                t++;
            }
            yield break;
        }

        int skipped = 0;
        int taken = 0;

        await foreach (var doc in GetScanSource(filterRef, ct).WithCancellation(ct).ConfigureAwait(false))
        {
            if (!filterRef.Matches(doc)) continue;
            if (skipped < _skip) { skipped++; continue; }
            if (_take.HasValue && taken >= _take.Value) yield break;
            yield return _projection.IsIdentity ? doc : _collection.ProjectDocument(doc, _projection);
            taken++;
        }
    }

    // ── Helpers ────────────────────────────────────────────────────────────

    // The k nearest documents of a $nearVector, nearest first, that match the rest of the filter.
    // Throws if the field has no vector index or the index cannot serve the request.
    private async IAsyncEnumerable<BsonDocument> VectorSearchSource(
        VectorSearchCandidate vector,
        BlqlFilter residual,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
    {
        var indexName = _collection.FindVectorIndexForBlql(vector.Field, vector.Vector.Length, vector.Metric);
        await foreach (var doc in _collection.VectorSearchAsync(indexName, vector.Vector, vector.K).WithCancellation(ct).ConfigureAwait(false))
        {
            ct.ThrowIfCancellationRequested();
            if (residual.Matches(doc)) yield return doc;
        }
    }

    // Returns the narrowest possible document source for the given filter:
    // uses a B-tree secondary index range scan when one exists for the filter field,
    // otherwise falls back to a full collection scan. Callers must apply the filter
    // as a residual predicate because the index scan uses conservative (inclusive) bounds.
    private IAsyncEnumerable<BsonDocument> GetScanSource(BlqlFilter filter, CancellationToken ct)
    {
        if (filter.TryGetIndexCandidate(out var candidate) && !IsObjectIdRange(candidate))
        {
            var indexName = _collection.FindBTreeIndexForField(candidate.Field);
            if (indexName != null)
                return _collection.QueryIndexAsync(indexName, candidate.Min, candidate.Max, ascending: true, asBlqlCompares: true);
        }
        return _collection.FindAllAsync(ct);
    }

    // Index keys hold an ObjectId as its WriteTo bytes (IndexKey(ObjectId)), whose timestamp is
    // little-endian, so a key range is not an ObjectId.CompareTo range (#265): a range scan would
    // skip matches. Only an exact match can use the index.
    private static bool IsObjectIdRange(IndexScanCandidate candidate) =>
        (candidate.Min is ObjectId || candidate.Max is ObjectId)
        && !(candidate.Min is ObjectId min && candidate.Max is ObjectId max && min == max);

    private sealed class ComparisonComparer<T> : IComparer<T>
    {
        private readonly Comparison<T> _comparison;
        public ComparisonComparer(Comparison<T> comparison) { _comparison = comparison; }
        public int Compare(T? x, T? y) => _comparison(x!, y!);
    }
}
