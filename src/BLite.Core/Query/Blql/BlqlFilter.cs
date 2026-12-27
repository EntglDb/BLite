using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using BLite.Bson;
using BLite.Core.Indexing;

namespace BLite.Core.Query.Blql;

/// <summary>
/// Represents a BLQL filter condition — the "where clause" of a query.
/// Inspired by MQL (MongoDB Query Language) semantics.
/// 
/// Usage examples:
/// <code>
/// // Equality: { "name": "Alice" }
/// var f = BlqlFilter.Eq("name", "Alice");
///
/// // Comparison: { "age": { "$gt": 25 } }
/// var f = BlqlFilter.Gt("age", 25);
///
/// // Compound AND: { "$and": [ { "age": { "$gt": 25 } }, { "status": "active" } ] }
/// var f = BlqlFilter.And(BlqlFilter.Gt("age", 25), BlqlFilter.Eq("status", "active"));
///
/// // IN operator: { "role": { "$in": ["admin", "moderator"] } }
/// var f = BlqlFilter.In("role", "admin", "moderator");
/// </code>
/// </summary>
public abstract class BlqlFilter
{
    /// <summary>A filter that matches every document (no-op).</summary>
    public static readonly BlqlFilter Empty = new EmptyFilter();

    // ── Factory: comparison ─────────────────────────────────────────────────

    /// <summary>Field equals value. { field: value }</summary>
    public static BlqlFilter Eq(string field, BsonValue value)
        => new CompareFilter(field, CompareOp.Eq, value);

    /// <summary>Field equals value (implicit conversion from primitives).</summary>
    public static BlqlFilter Eq(string field, int value) => Eq(field, BsonValue.FromInt32(value));
    public static BlqlFilter Eq(string field, long value) => Eq(field, BsonValue.FromInt64(value));
    public static BlqlFilter Eq(string field, double value) => Eq(field, BsonValue.FromDouble(value));
    public static BlqlFilter Eq(string field, string value) => Eq(field, BsonValue.FromString(value));
    public static BlqlFilter Eq(string field, bool value) => Eq(field, BsonValue.FromBoolean(value));
    public static BlqlFilter Eq(string field, ObjectId value) => Eq(field, BsonValue.FromObjectId(value));
    public static BlqlFilter Eq(string field, DateTime value) => Eq(field, BsonValue.FromDateTime(value));

    /// <summary>Field not equals value. { field: { "$ne": value } }</summary>
    public static BlqlFilter Ne(string field, BsonValue value)
        => new CompareFilter(field, CompareOp.Ne, value);

    /// <summary>Field greater than value. { field: { "$gt": value } }</summary>
    public static BlqlFilter Gt(string field, BsonValue value)
        => new CompareFilter(field, CompareOp.Gt, value);

    public static BlqlFilter Gt(string field, int value) => Gt(field, BsonValue.FromInt32(value));
    public static BlqlFilter Gt(string field, long value) => Gt(field, BsonValue.FromInt64(value));
    public static BlqlFilter Gt(string field, double value) => Gt(field, BsonValue.FromDouble(value));
    public static BlqlFilter Gt(string field, DateTime value) => Gt(field, BsonValue.FromDateTime(value));

    /// <summary>Field greater than or equal. { field: { "$gte": value } }</summary>
    public static BlqlFilter Gte(string field, BsonValue value)
        => new CompareFilter(field, CompareOp.Gte, value);

    public static BlqlFilter Gte(string field, int value) => Gte(field, BsonValue.FromInt32(value));
    public static BlqlFilter Gte(string field, long value) => Gte(field, BsonValue.FromInt64(value));
    public static BlqlFilter Gte(string field, double value) => Gte(field, BsonValue.FromDouble(value));
    public static BlqlFilter Gte(string field, DateTime value) => Gte(field, BsonValue.FromDateTime(value));

    /// <summary>Field less than value. { field: { "$lt": value } }</summary>
    public static BlqlFilter Lt(string field, BsonValue value)
        => new CompareFilter(field, CompareOp.Lt, value);

    public static BlqlFilter Lt(string field, int value) => Lt(field, BsonValue.FromInt32(value));
    public static BlqlFilter Lt(string field, long value) => Lt(field, BsonValue.FromInt64(value));
    public static BlqlFilter Lt(string field, double value) => Lt(field, BsonValue.FromDouble(value));
    public static BlqlFilter Lt(string field, DateTime value) => Lt(field, BsonValue.FromDateTime(value));

    /// <summary>Field less than or equal. { field: { "$lte": value } }</summary>
    public static BlqlFilter Lte(string field, BsonValue value)
        => new CompareFilter(field, CompareOp.Lte, value);

    public static BlqlFilter Lte(string field, int value) => Lte(field, BsonValue.FromInt32(value));
    public static BlqlFilter Lte(string field, long value) => Lte(field, BsonValue.FromInt64(value));
    public static BlqlFilter Lte(string field, double value) => Lte(field, BsonValue.FromDouble(value));
    public static BlqlFilter Lte(string field, DateTime value) => Lte(field, BsonValue.FromDateTime(value));

    // ── Factory: set operators ──────────────────────────────────────────────

    /// <summary>Field value is in the given set. { field: { "$in": [values] } }</summary>
    public static BlqlFilter In(string field, IEnumerable<BsonValue> values)
        => new InFilter(field, values.ToArray(), negate: false);

    /// <inheritdoc cref="In(string, IEnumerable{BsonValue})"/>
    public static BlqlFilter In(string field, params BsonValue[] values)
        => new InFilter(field, values, negate: false);

    public static BlqlFilter In(string field, params string[] values)
        => In(field, values.Select(BsonValue.FromString));

    public static BlqlFilter In(string field, params int[] values)
        => In(field, values.Select(BsonValue.FromInt32));

    /// <summary>Field value is NOT in the given set. { field: { "$nin": [values] } }</summary>
    public static BlqlFilter Nin(string field, IEnumerable<BsonValue> values)
        => new InFilter(field, values.ToArray(), negate: true);

    /// <inheritdoc cref="Nin(string, IEnumerable{BsonValue})"/>
    public static BlqlFilter Nin(string field, params BsonValue[] values)
        => new InFilter(field, values, negate: true);

    public static BlqlFilter Nin(string field, params string[] values)
        => Nin(field, values.Select(BsonValue.FromString));

    // ── Factory: logical operators ─────────────────────────────────────────

    /// <summary>All filters must match. { "$and": [...] }</summary>
    public static BlqlFilter And(params BlqlFilter[] filters)
        => new LogicalFilter(LogicalOp.And, filters);

    /// <inheritdoc cref="And(BlqlFilter[])"/>
    public static BlqlFilter And(IEnumerable<BlqlFilter> filters)
        => new LogicalFilter(LogicalOp.And, filters.ToArray());

    /// <summary>At least one filter must match. { "$or": [...] }</summary>
    public static BlqlFilter Or(params BlqlFilter[] filters)
        => new LogicalFilter(LogicalOp.Or, filters);

    /// <inheritdoc cref="Or(BlqlFilter[])"/>
    public static BlqlFilter Or(IEnumerable<BlqlFilter> filters)
        => new LogicalFilter(LogicalOp.Or, filters.ToArray());

    /// <summary>Negates a filter. { "$nor": [filter] }</summary>
    public static BlqlFilter Nor(params BlqlFilter[] filters)
        => new LogicalFilter(LogicalOp.Nor, filters);

    /// <summary>Inverts the result of any filter. { field: { "$not": {...} } }</summary>
    public static BlqlFilter Not(BlqlFilter inner)
        => new NotFilter(inner);

    // ── Factory: field tests ───────────────────────────────────────────────

    /// <summary>Field exists (or doesn't). { field: { "$exists": true/false } }</summary>
    public static BlqlFilter Exists(string field, bool shouldExist = true)
        => new ExistsFilter(field, shouldExist);

    /// <summary>Field type equals the given BsonType. { field: { "$type": type } }</summary>
    public static BlqlFilter Type(string field, BsonType bsonType)
        => new TypeFilter(field, bsonType);

    /// <summary>Field is null. { field: { "$eq": null } }</summary>
    public static BlqlFilter IsNull(string field)
        => new ExistsFilter(field, exists: false);

    // ── Factory: string operators ──────────────────────────────────────────

    /// <summary>Field matches a regular expression. { field: { "$regex": pattern } }</summary>
    public static BlqlFilter Regex(string field, string pattern, RegexOptions options = RegexOptions.None)
    {
        // NonBacktracking and Compiled are mutually exclusive in .NET
#if NET7_0_OR_GREATER
        var finalOptions = options.HasFlag(RegexOptions.NonBacktracking)
            ? options
            : options | RegexOptions.Compiled;
#else
        var finalOptions = options | RegexOptions.Compiled;
#endif
        return new RegexFilter(field, new Regex(pattern, finalOptions));
    }

    /// <inheritdoc cref="Regex(string, string, RegexOptions)"/>
    public static BlqlFilter Regex(string field, Regex regex)
        => new RegexFilter(field, regex);

    /// <summary>Field starts with the given prefix. { field: { "$startsWith": "prefix" } }</summary>
    public static BlqlFilter StartsWith(string field, string prefix)
        => new StartsWithFilter(field, prefix);

    /// <summary>Field ends with the given suffix. { field: { "$endsWith": "suffix" } }</summary>
    public static BlqlFilter EndsWith(string field, string suffix)
        => new EndsWithFilter(field, suffix);

    /// <summary>Field contains the given substring. { field: { "$contains": "sub" } }</summary>
    public static BlqlFilter Contains(string field, string substring)
        => new ContainsFilter(field, substring);

    // ── Factory: array operators ────────────────────────────────────────────

    /// <summary>At least one array element satisfies all conditions. { field: { "$elemMatch": { ... } } }</summary>
    public static BlqlFilter ElemMatch(string field, BlqlFilter condition)
        => new ElemMatchFilter(field, condition);

    /// <summary>Array field has the given length. { field: { "$size": n } }</summary>
    public static BlqlFilter Size(string field, int size)
        => new SizeFilter(field, size);

    /// <summary>Array field contains all specified values. { field: { "$all": [values] } }</summary>
    public static BlqlFilter All(string field, IEnumerable<BsonValue> values)
        => new AllFilter(field, values.ToArray());

    /// <inheritdoc cref="All(string, IEnumerable{BsonValue})"/>
    public static BlqlFilter All(string field, params BsonValue[] values)
        => new AllFilter(field, values);

    public static BlqlFilter All(string field, params string[] values)
        => All(field, values.Select(BsonValue.FromString));

    public static BlqlFilter All(string field, params int[] values)
        => All(field, values.Select(BsonValue.FromInt32));

    // ── Factory: arithmetic operator ───────────────────────────────────────

    /// <summary>Field value modulo divisor equals remainder. { field: { "$mod": [divisor, remainder] } }</summary>
    public static BlqlFilter Mod(string field, long divisor, long remainder)
        => new ModFilter(field, divisor, remainder);

    // ── Factory: geospatial operators ──────────────────────────────────────

    /// <summary>Geospatial bounding-box search. { field: { "$geoWithin": { "$box": [[minLon, minLat], [maxLon, maxLat]] } } }</summary>
    public static BlqlFilter GeoWithin(string field, double minLon, double minLat, double maxLon, double maxLat)
        => new GeoWithinFilter(field, minLon, minLat, maxLon, maxLat);

    /// <summary>Geospatial proximity search. { field: { "$geoNear": { "$center": [lon, lat], "$maxDistance": radiusKm } } }</summary>
    public static BlqlFilter GeoNear(string field, double lon, double lat, double maxDistanceKm)
        => new GeoNearFilter(field, lon, lat, maxDistanceKm);

    // ── Factory: vector search ─────────────────────────────────────────────

    /// <summary>
    /// Vector similarity search. { field: { "$nearVector": { "$vector": [...], "$k": 10 } } }
    /// A <see cref="BlqlQuery"/> runs it on the field's vector index (see
    /// <see cref="DynamicCollection.CreateVectorIndexAsync"/>) and returns the <paramref name="k"/>
    /// nearest documents, nearest first; the other conditions of an <c>$and</c> filter those k
    /// documents, so fewer than k may remain. The query throws if the field has no vector index,
    /// if <paramref name="metric"/> differs from the index's metric, or if <c>$nearVector</c> sits
    /// inside <c>$or</c>, <c>$nor</c>, <c>$not</c> or <c>$elemMatch</c>.
    /// </summary>
    /// <param name="field">The vector field; it needs a vector index.</param>
    /// <param name="vector">The query vector, as long as the index's dimensions.</param>
    /// <param name="k">Number of nearest documents to take from the index (at least 1).</param>
    /// <param name="metric">
    /// <c>"cosine"</c>, <c>"l2"</c> (or <c>"euclidean"</c>) or <c>"dotproduct"</c> (or <c>"dot"</c>);
    /// <c>null</c> (the default) uses the index's metric.
    /// </param>
    public static BlqlFilter NearVector(string field, float[] vector, int k, string? metric = null)
    {
        if (field == null) throw new ArgumentNullException(nameof(field));
        if (vector == null) throw new ArgumentNullException(nameof(vector));
        if (vector.Length == 0) throw new ArgumentException("$nearVector requires a non-empty vector.", nameof(vector));
        if (k < 1) throw new ArgumentOutOfRangeException(nameof(k), "$nearVector $k must be at least 1.");
        VectorMetric? parsed = null;
        if (metric != null)
            parsed = TryParseVectorMetric(metric, out var m)
                ? m
                : throw new ArgumentException($"Unknown $nearVector metric '{metric}': use cosine, l2 (euclidean) or dotproduct (dot).", nameof(metric));
        return new NearVectorFilter(field, vector, k, metric, parsed);
    }

    /// <summary>Maps a BLQL <c>$metric</c> name to a <see cref="VectorMetric"/> (case-insensitive).</summary>
    internal static bool TryParseVectorMetric(string name, out VectorMetric metric)
    {
        switch (name.ToLowerInvariant())
        {
            case "cosine": metric = VectorMetric.Cosine; return true;
            case "l2":
            case "euclidean": metric = VectorMetric.L2; return true;
            case "dotproduct":
            case "dot": metric = VectorMetric.DotProduct; return true;
            default: metric = default; return false;
        }
    }

    // ── Factory: range helpers ─────────────────────────────────────────────

    /// <summary>Combines Gte + Lte into a closed range.</summary>
    public static BlqlFilter Between(string field, BsonValue min, BsonValue max)
        => And(Gte(field, min), Lte(field, max));

    public static BlqlFilter Between(string field, int min, int max)
        => Between(field, BsonValue.FromInt32(min), BsonValue.FromInt32(max));

    public static BlqlFilter Between(string field, long min, long max)
        => Between(field, BsonValue.FromInt64(min), BsonValue.FromInt64(max));

    public static BlqlFilter Between(string field, double min, double max)
        => Between(field, BsonValue.FromDouble(min), BsonValue.FromDouble(max));

    public static BlqlFilter Between(string field, DateTime min, DateTime max)
        => Between(field, BsonValue.FromDateTime(min), BsonValue.FromDateTime(max));

    // ── Fluent AND/OR shortcuts on instances ───────────────────────────────

    /// <summary>Returns a new filter that is the logical AND of this and <paramref name="other"/>.</summary>
    public BlqlFilter AndAlso(BlqlFilter other) => And(this, other);

    /// <summary>Returns a new filter that is the logical OR of this and <paramref name="other"/>.</summary>
    public BlqlFilter OrElse(BlqlFilter other) => Or(this, other);

    // ── Evaluation ─────────────────────────────────────────────────────────

    /// <summary>
    /// Returns true if the given document satisfies this filter.
    /// </summary>
    public abstract bool Matches(BsonDocument document);

    /// <summary>
    /// Tests whether a bare <see cref="BsonValue"/> satisfies this filter
    /// when applied to an element of an array field named <paramref name="field"/>.
    /// Used internally by <c>$elemMatch</c> for scalar-array evaluation.
    /// </summary>
    internal virtual bool MatchesValue(string field, BsonValue value) => false;

    /// <summary>
    /// Attempts to extract a single-field B-tree range/equality scan candidate.
    /// Returns true when this filter can be narrowed to a B-tree range scan on one field.
    /// The caller must still apply the original predicate as a residual for correctness.
    /// </summary>
    internal virtual bool TryGetIndexCandidate(out IndexScanCandidate candidate)
    {
        candidate = default;
        return false;
    }

    /// <summary>True if this filter or one nested in it is a <c>$nearVector</c>.</summary>
    internal virtual bool ContainsNearVector => false;

    /// <summary>
    /// Splits the <c>$nearVector</c> off <paramref name="filter"/>: returns the other conditions,
    /// which the query applies to the documents the vector index returns. A <c>$nearVector</c> is
    /// served only as the filter itself or as a term of an <c>$and</c> (at any depth of <c>$and</c>).
    /// </summary>
    /// <exception cref="NotSupportedException">
    /// More than one <c>$nearVector</c>, or one inside <c>$or</c>, <c>$nor</c>, <c>$not</c> or <c>$elemMatch</c>.
    /// </exception>
    internal static BlqlFilter SplitNearVector(BlqlFilter filter, out VectorSearchCandidate? candidate)
    {
        candidate = null;
        if (!filter.ContainsNearVector) return filter;
        var rest = new List<BlqlFilter>();
        CollectAndTerms(filter, rest, ref candidate);
        return rest.Count switch
        {
            0 => Empty,
            1 => rest[0],
            _ => new LogicalFilter(LogicalOp.And, rest.ToArray())
        };
    }

    private static void CollectAndTerms(BlqlFilter filter, List<BlqlFilter> rest, ref VectorSearchCandidate? candidate)
    {
        switch (filter)
        {
            case NearVectorFilter nv:
                if (candidate != null)
                    throw new NotSupportedException("A BLQL query can hold only one $nearVector.");
                candidate = new VectorSearchCandidate(nv.Field, nv.Vector, nv.K, nv.ParsedMetric);
                return;
            case LogicalFilter { Op: LogicalOp.And } andFilter when andFilter.ContainsNearVector:
                foreach (var term in andFilter.Filters) CollectAndTerms(term, rest, ref candidate);
                return;
            default:
                if (filter.ContainsNearVector)
                    throw new NotSupportedException(
                        "$nearVector runs on a vector index and can only be the whole filter or a term of $and, "
                        + "not inside $or, $nor, $not or $elemMatch.");
                rest.Add(filter);
                return;
        }
    }

    // ── Internal node types ────────────────────────────────────────────────

    private enum CompareOp { Eq, Ne, Gt, Gte, Lt, Lte }
    private enum LogicalOp { And, Or, Nor }

    private sealed class EmptyFilter : BlqlFilter
    {
        public override bool Matches(BsonDocument document) => true;
        public override string ToString() => "{}";
    }

    private sealed class CompareFilter : BlqlFilter
    {
        private readonly FieldPath _field;
        private readonly CompareOp _op;
        private readonly BsonValue _value;

        public CompareFilter(string field, CompareOp op, BsonValue value)
        {
            _field = new FieldPath(field);
            _op = op;
            _value = value;
        }

        public override bool Matches(BsonDocument document)
        {
            if (!_field.TryGetValue(document, out var docValue))
            {
                // Field not present: only $ne matches (null != anything)
                return _op == CompareOp.Ne;
            }

            return CompareValues(docValue);
        }

        internal override bool MatchesValue(string field, BsonValue value)
        {
            if (_field.Name != field) return false;
            return CompareValues(value);
        }

        private bool CompareValues(BsonValue docValue)
        {
            // Range operators compare within a type class, as MongoDB does (#267): a numeric bound
            // matches numbers of any numeric type, a string bound strings, a date bound dates; null
            // and values of another type never match. The total order of BsonValueComparer (null
            // first, then by type) is kept for $eq, $ne and sorting. An index scan returns the same:
            // it holds the bound's type class in key order, and this filter drops anything else.
            if (_op is CompareOp.Gt or CompareOp.Gte or CompareOp.Lt or CompareOp.Lte
                && !SameTypeClass(docValue, _value))
                return false;

            var cmp = BsonValueComparer.Compare(docValue, _value);
            return _op switch
            {
                CompareOp.Eq  => cmp == 0,
                CompareOp.Ne  => cmp != 0,
                CompareOp.Gt  => cmp > 0,
                CompareOp.Gte => cmp >= 0,
                CompareOp.Lt  => cmp < 0,
                CompareOp.Lte => cmp <= 0,
                _ => false
            };
        }

        private static bool SameTypeClass(BsonValue a, BsonValue b)
        {
            if (a.IsNull || b.IsNull) return false;
            if (IsNumeric(a.Type)) return IsNumeric(b.Type);
            if (IsDate(a.Type)) return IsDate(b.Type);
            return a.Type == b.Type;
        }

        private static bool IsNumeric(BsonType t) =>
            t is BsonType.Int32 or BsonType.Int64 or BsonType.Double or BsonType.Decimal128;

        private static bool IsDate(BsonType t) => t is BsonType.DateTime or BsonType.DateTimeOffset;

        public override string ToString()
        {
            var opStr = _op switch
            {
                CompareOp.Eq  => "$eq",
                CompareOp.Ne  => "$ne",
                CompareOp.Gt  => "$gt",
                CompareOp.Gte => "$gte",
                CompareOp.Lt  => "$lt",
                CompareOp.Lte => "$lte",
                _ => "?"
            };
            return _op == CompareOp.Eq
                ? $"{{ \"{_field}\": {_value} }}"
                : $"{{ \"{_field}\": {{ \"{opStr}\": {_value} }} }}";
        }

        internal override bool TryGetIndexCandidate(out IndexScanCandidate candidate)
        {
            var v = ToIndexObject(_value);
            if (v is null) { candidate = default; return false; }
            candidate = _op switch
            {
                CompareOp.Eq  => new IndexScanCandidate(_field.Name, v, v),
                CompareOp.Gt  => new IndexScanCandidate(_field.Name, v, null),
                CompareOp.Gte => new IndexScanCandidate(_field.Name, v, null),
                CompareOp.Lt  => new IndexScanCandidate(_field.Name, null, v),
                CompareOp.Lte => new IndexScanCandidate(_field.Name, null, v),
                _             => default
            };
            return _op is CompareOp.Eq or CompareOp.Gt or CompareOp.Gte or CompareOp.Lt or CompareOp.Lte;
        }

        private static object? ToIndexObject(BsonValue v) => v.Type switch
        {
            BsonType.Int32      => (object)v.AsInt32,
            BsonType.Int64      => v.AsInt64,
            BsonType.Double     => v.AsDouble,
            BsonType.Decimal128 => v.AsDecimal,
            BsonType.Boolean    => v.AsBoolean,
            BsonType.String     => v.AsString,
            BsonType.ObjectId   => v.AsObjectId,
            // Passed as a DateTimeOffset, not as its Unix milliseconds: a long is a numeric bound.
            // The index keys a date by instant for DateTime and DateTimeOffset alike.
            BsonType.DateTime or BsonType.DateTimeOffset => v.AsDateTimeOffset,
            _                 => null
        };
    }

    private sealed class InFilter : BlqlFilter
    {
        private readonly FieldPath _field;
        private readonly BsonValue[] _values;
        private readonly bool _negate;

        public InFilter(string field, BsonValue[] values, bool negate)
        {
            _field = new FieldPath(field);
            _values = values;
            _negate = negate;
        }

        public override bool Matches(BsonDocument document)
        {
            if (!_field.TryGetValue(document, out var docValue))
                return _negate; // field absent: $in=false, $nin=true

            var found = _values.Any(v => BsonValueComparer.Compare(docValue, v) == 0);
            return _negate ? !found : found;
        }

        internal override bool MatchesValue(string field, BsonValue value)
        {
            if (_field.Name != field) return false;
            var found = _values.Any(v => BsonValueComparer.Compare(value, v) == 0);
            return _negate ? !found : found;
        }

        public override string ToString()
        {
            var op = _negate ? "$nin" : "$in";
            var vals = string.Join(", ", _values.Select(v => v.ToString()));
            return $"{{ \"{_field}\": {{ \"{op}\": [{vals}] }} }}";
        }
    }

    private sealed class LogicalFilter : BlqlFilter
    {
        private readonly LogicalOp _op;
        private readonly BlqlFilter[] _filters;

        public LogicalFilter(LogicalOp op, BlqlFilter[] filters)
        {
            _op = op;
            _filters = filters;
        }

        public LogicalOp Op => _op;
        public BlqlFilter[] Filters => _filters;

        internal override bool ContainsNearVector => _filters.Any(f => f.ContainsNearVector);

        public override bool Matches(BsonDocument document)
        {
            return _op switch
            {
                LogicalOp.And => _filters.All(f => f.Matches(document)),
                LogicalOp.Or  => _filters.Any(f => f.Matches(document)),
                LogicalOp.Nor => _filters.All(f => !f.Matches(document)),
                _ => false
            };
        }

        internal override bool MatchesValue(string field, BsonValue value)
        {
            return _op switch
            {
                LogicalOp.And => _filters.All(f => f.MatchesValue(field, value)),
                LogicalOp.Or  => _filters.Any(f => f.MatchesValue(field, value)),
                LogicalOp.Nor => _filters.All(f => !f.MatchesValue(field, value)),
                _ => false
            };
        }

        public override string ToString()
        {
            var op = _op switch { LogicalOp.And => "$and", LogicalOp.Or => "$or", LogicalOp.Nor => "$nor", _ => "?" };
            var parts = string.Join(", ", _filters.Select(f => f.ToString()));
            return $"{{ \"{op}\": [{parts}] }}";
        }

        // Merge AND of two single-sided range candidates on the same field
        // e.g. Gte(field, a) AND Lte(field, b) → range [a, b]
        internal override bool TryGetIndexCandidate(out IndexScanCandidate candidate)
        {
            if (_op == LogicalOp.And && _filters.Length == 2
                && _filters[0].TryGetIndexCandidate(out var a)
                && _filters[1].TryGetIndexCandidate(out var b)
                && a.Field == b.Field)
            {
                candidate = new IndexScanCandidate(a.Field, a.Min ?? b.Min, a.Max ?? b.Max);
                return true;
            }
            candidate = default;
            return false;
        }
    }

    private sealed class NotFilter : BlqlFilter
    {
        private readonly BlqlFilter _inner;

        public NotFilter(BlqlFilter inner) { _inner = inner; }

        public override bool Matches(BsonDocument document) => !_inner.Matches(document);

        internal override bool MatchesValue(string field, BsonValue value) => !_inner.MatchesValue(field, value);

        internal override bool ContainsNearVector => _inner.ContainsNearVector;

        public override string ToString() => $"{{ \"$not\": {_inner} }}";
    }

    private sealed class ExistsFilter : BlqlFilter
    {
        private readonly FieldPath _field;
        private readonly bool _exists;

        public ExistsFilter(string field, bool exists)
        {
            _field = new FieldPath(field);
            _exists = exists;
        }

        public override bool Matches(BsonDocument document)
        {
            var hasField = _field.TryGetValue(document, out var val) && !val.IsNull;
            return _exists ? hasField : !hasField;
        }

        public override string ToString()
            => $"{{ \"{_field}\": {{ \"$exists\": {(_exists ? "true" : "false")} }} }}";
    }

    private sealed class TypeFilter : BlqlFilter
    {
        private readonly FieldPath _field;
        private readonly BsonType _bsonType;

        public TypeFilter(string field, BsonType bsonType)
        {
            _field = new FieldPath(field);
            _bsonType = bsonType;
        }

        public override bool Matches(BsonDocument document)
        {
            if (!_field.TryGetValue(document, out var val)) return false;
            return val.Type == _bsonType;
        }

        public override string ToString()
            => $"{{ \"{_field}\": {{ \"$type\": {(byte)_bsonType} }} }}";
    }

    private sealed class RegexFilter : BlqlFilter
    {
        private readonly FieldPath _field;
        private readonly Regex _regex;

        public RegexFilter(string field, Regex regex)
        {
            _field = new FieldPath(field);
            _regex = regex;
        }

        public override bool Matches(BsonDocument document)
        {
            if (!_field.TryGetValue(document, out var val)) return false;
            if (val.Type != BsonType.String) return false;
            return _regex.IsMatch(val.AsString);
        }

        public override string ToString()
            => $"{{ \"{_field}\": {{ \"$regex\": \"{_regex}\" }} }}";
    }

    // ── String: $startsWith, $endsWith, $contains ──────────────────────────

    private sealed class StartsWithFilter : BlqlFilter
    {
        private readonly FieldPath _field;
        private readonly string _prefix;

        public StartsWithFilter(string field, string prefix)
        {
            _field = new FieldPath(field);
            _prefix = prefix;
        }

        public override bool Matches(BsonDocument document)
        {
            if (!_field.TryGetValue(document, out var val)) return false;
            if (val.Type != BsonType.String) return false;
            return val.AsString.StartsWith(_prefix, StringComparison.Ordinal);
        }

        public override string ToString()
            => $"{{ \"{_field}\": {{ \"$startsWith\": \"{_prefix}\" }} }}";
    }

    private sealed class EndsWithFilter : BlqlFilter
    {
        private readonly FieldPath _field;
        private readonly string _suffix;

        public EndsWithFilter(string field, string suffix)
        {
            _field = new FieldPath(field);
            _suffix = suffix;
        }

        public override bool Matches(BsonDocument document)
        {
            if (!_field.TryGetValue(document, out var val)) return false;
            if (val.Type != BsonType.String) return false;
            return val.AsString.EndsWith(_suffix, StringComparison.Ordinal);
        }

        public override string ToString()
            => $"{{ \"{_field}\": {{ \"$endsWith\": \"{_suffix}\" }} }}";
    }

    private sealed class ContainsFilter : BlqlFilter
    {
        private readonly FieldPath _field;
        private readonly string _substring;

        public ContainsFilter(string field, string substring)
        {
            _field = new FieldPath(field);
            _substring = substring;
        }

        public override bool Matches(BsonDocument document)
        {
            if (!_field.TryGetValue(document, out var val)) return false;
            if (val.Type != BsonType.String) return false;
            return val.AsString.Contains(_substring, StringComparison.Ordinal);
        }

        public override string ToString()
            => $"{{ \"{_field}\": {{ \"$contains\": \"{_substring}\" }} }}";
    }

    // ── Array: $elemMatch, $size, $all ──────────────────────────────────────

    private sealed class ElemMatchFilter : BlqlFilter
    {
        private readonly FieldPath _field;
        private readonly BlqlFilter _condition;

        public ElemMatchFilter(string field, BlqlFilter condition)
        {
            _field = new FieldPath(field);
            _condition = condition;
        }

        internal override bool ContainsNearVector => _condition.ContainsNearVector;

        public override bool Matches(BsonDocument document)
        {
            if (!_field.TryGetValue(document, out var val)) return false;
            if (val.Type != BsonType.Array) return false;

            foreach (var item in val.AsArray)
            {
                if (item.Type == BsonType.Document)
                {
                    // Sub-document array: test condition against each sub-document
                    if (_condition.Matches(item.AsDocument))
                        return true;
                }
                else
                {
                    // Scalar array: use MatchesValue to evaluate the condition
                    // against the bare element value.
                    if (_condition.MatchesValue(_field.Name, item))
                        return true;
                }
            }
            return false;
        }

        public override string ToString()
            => $"{{ \"{_field}\": {{ \"$elemMatch\": {_condition} }} }}";
    }

    private sealed class SizeFilter : BlqlFilter
    {
        private readonly FieldPath _field;
        private readonly int _size;

        public SizeFilter(string field, int size)
        {
            _field = new FieldPath(field);
            _size = size;
        }

        public override bool Matches(BsonDocument document)
        {
            if (!_field.TryGetValue(document, out var val)) return false;
            if (val.Type != BsonType.Array) return false;
            return val.AsArray.Count == _size;
        }

        public override string ToString()
            => $"{{ \"{_field}\": {{ \"$size\": {_size} }} }}";
    }

    private sealed class AllFilter : BlqlFilter
    {
        private readonly FieldPath _field;
        private readonly BsonValue[] _values;

        public AllFilter(string field, BsonValue[] values)
        {
            _field = new FieldPath(field);
            _values = values;
        }

        public override bool Matches(BsonDocument document)
        {
            if (!_field.TryGetValue(document, out var val)) return false;
            if (val.Type != BsonType.Array) return false;
            var arr = val.AsArray;
            return _values.All(required =>
                arr.Any(elem => BsonValueComparer.Compare(elem, required) == 0));
        }

        public override string ToString()
        {
            var vals = string.Join(", ", _values.Select(v => v.ToString()));
            return $"{{ \"{_field}\": {{ \"$all\": [{vals}] }} }}";
        }
    }

    // ── Arithmetic: $mod ────────────────────────────────────────────────────

    private sealed class ModFilter : BlqlFilter
    {
        private readonly FieldPath _field;
        private readonly long _divisor;
        private readonly long _remainder;

        public ModFilter(string field, long divisor, long remainder)
        {
            _field = new FieldPath(field);
            _divisor = divisor;
            _remainder = remainder;
        }

        public override bool Matches(BsonDocument document)
        {
            if (!_field.TryGetValue(document, out var val)) return false;
            long numValue = val.Type switch
            {
                BsonType.Int32 => val.AsInt32,
                BsonType.Int64 => val.AsInt64,
                BsonType.Double => (long)val.AsDouble,
                _ => long.MinValue
            };
            if (numValue == long.MinValue) return false;
            return numValue % _divisor == _remainder;
        }

        public override string ToString()
            => $"{{ \"{_field}\": {{ \"$mod\": [{_divisor}, {_remainder}] }} }}";
    }

    // ── Geospatial: $geoWithin, $geoNear ───────────────────────────────────

    private sealed class GeoWithinFilter : BlqlFilter
    {
        private readonly FieldPath _field;
        private readonly double _minLon, _minLat, _maxLon, _maxLat;

        public GeoWithinFilter(string field, double minLon, double minLat, double maxLon, double maxLat)
        {
            _field = new FieldPath(field);
            _minLon = minLon;
            _minLat = minLat;
            _maxLon = maxLon;
            _maxLat = maxLat;
        }

        public override bool Matches(BsonDocument document)
        {
            if (!_field.TryGetValue(document, out var val)) return false;
            if (!val.IsCoordinates) return false;
            var (lat, lon) = val.AsCoordinates;
            return lat >= _minLat && lat <= _maxLat &&
                   lon >= _minLon && lon <= _maxLon;
        }

        public override string ToString()
            => $"{{ \"{_field}\": {{ \"$geoWithin\": {{ \"$box\": [[{_minLon.ToString(CultureInfo.InvariantCulture)}, {_minLat.ToString(CultureInfo.InvariantCulture)}], [{_maxLon.ToString(CultureInfo.InvariantCulture)}, {_maxLat.ToString(CultureInfo.InvariantCulture)}]] }} }} }}";
    }

    private sealed class GeoNearFilter : BlqlFilter
    {
        private readonly FieldPath _field;
        private readonly double _lon, _lat, _maxDistanceKm;

        public GeoNearFilter(string field, double lon, double lat, double maxDistanceKm)
        {
            _field = new FieldPath(field);
            _lon = lon;
            _lat = lat;
            _maxDistanceKm = maxDistanceKm;
        }

        public override bool Matches(BsonDocument document)
        {
            if (!_field.TryGetValue(document, out var val)) return false;
            if (!val.IsCoordinates) return false;
            var (docLat, docLon) = val.AsCoordinates;
            var distKm = Indexing.SpatialMath.DistanceKm(docLat, docLon, _lat, _lon);
            return distKm <= _maxDistanceKm;
        }

        public override string ToString()
            => $"{{ \"{_field}\": {{ \"$geoNear\": {{ \"$center\": [{_lon.ToString(CultureInfo.InvariantCulture)}, {_lat.ToString(CultureInfo.InvariantCulture)}], \"$maxDistance\": {_maxDistanceKm.ToString(CultureInfo.InvariantCulture)} }} }} }}";
    }

    // ── Vector: $nearVector ─────────────────────────────────────────────────

    private sealed class NearVectorFilter : BlqlFilter
    {
        private readonly FieldPath _field;
        private readonly float[] _vector;
        private readonly int _k;
        private readonly string? _metric;
        private readonly VectorMetric? _parsedMetric;

        public NearVectorFilter(string field, float[] vector, int k, string? metric, VectorMetric? parsedMetric)
        {
            _field = new FieldPath(field);
            _vector = vector;
            _k = k;
            _metric = metric;
            _parsedMetric = parsedMetric;
        }

        /// <summary>The field name for the vector index.</summary>
        public string Field => _field.Name;

        /// <summary>The query vector.</summary>
        public float[] Vector => _vector;

        /// <summary>The number of nearest neighbors to retrieve.</summary>
        public int K => _k;

        /// <summary>The distance metric as written, or <c>null</c> for the index's metric.</summary>
        public string? Metric => _metric;

        /// <summary>The requested metric, or <c>null</c> for the index's metric.</summary>
        public VectorMetric? ParsedMetric => _parsedMetric;

        internal override bool ContainsNearVector => true;

        public override bool Matches(BsonDocument document)
        {
            // Nearness is relative to the other documents: it is decided by the vector index, not
            // per document. BlqlQuery splits this filter off before evaluating the rest (#346).
            throw new NotSupportedException(
                $"$nearVector on '{_field}' cannot be evaluated on a single document: run it in a BLQL query "
                + "on a collection with a vector index on that field.");
        }

        public override string ToString()
        {
            var vecStr = string.Join(", ", _vector.Select(v => v.ToString(CultureInfo.InvariantCulture)));
            var metric = _metric == null ? "" : $", \"$metric\": \"{_metric}\"";
            return $"{{ \"{_field}\": {{ \"$nearVector\": {{ \"$vector\": [{vecStr}], \"$k\": {_k}{metric} }} }} }}";
        }
    }
}
