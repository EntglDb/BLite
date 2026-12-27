using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using System.Reflection;
using BLite.Bson;
using BLite.Core.Indexing;
using BLite.Core.Metadata;

namespace BLite.Core.Query;

internal static class IndexOptimizer
{
    public class OptimizationResult
    {
        public string IndexName { get; set; } = "";
        public object? MinValue { get; set; }
        public object? MaxValue { get; set; }
        public IReadOnlyList<object?>? InValues { get; set; }

        /// <summary>
        /// Describes how completely the index scan covers the WHERE expression.
        /// <see cref="FilterCompleteness.Exact"/> means the index result is the full WHERE result
        /// and no in-memory post-filter is needed.  Any other value means the caller must still
        /// apply the full compiled predicate after reading candidates from the index.
        /// </summary>
        public FilterCompleteness FilterCompleteness { get; set; } = FilterCompleteness.Exact;

        /// <summary>
        /// <c>true</c> when a compound <c>AND</c> predicate has at least one clause that
        /// targets a non-indexed field.  The index can be used to narrow the candidate set,
        /// but the full predicate must still be evaluated per document.  Operations that
        /// need an exact count (e.g. <c>CountAsync</c>) must fall through to a document
        /// scan instead of counting index entries directly.
        /// </summary>
        public bool HasResiduePredicate { get; set; }

        /// <summary>
        /// <c>true</c> when the lower bound is inclusive (<c>&gt;=</c>, <c>==</c>);
        /// <c>false</c> for a strict greater-than (<c>&gt;</c>).
        /// Meaningful only when <see cref="MinValue"/> is non-null.
        /// </summary>
        public bool StartInclusive { get; set; } = true;

        /// <summary>
        /// <c>true</c> when the upper bound is inclusive (<c>&lt;=</c>, <c>==</c>);
        /// <c>false</c> for a strict less-than (<c>&lt;</c>).
        /// Meaningful only when <see cref="MaxValue"/> is non-null.
        /// </summary>
        public bool EndInclusive { get; set; } = true;
        public bool IsRange { get; set; }
        public bool IsVectorSearch { get; set; }
        public float[]? VectorQuery { get; set; }
        public int K { get; set; }

        /// <summary>
        /// The <c>VectorSearch</c> call a vector plan serves from the index. It cannot be
        /// evaluated per document, so a post-filter must treat it as satisfied; see
        /// <see cref="WithoutCall"/>.
        /// </summary>
        public MethodCallExpression? VectorSearchCall { get; set; }

        public bool IsFullTextSearch { get; set; }
        public string? FullTextQuery { get; set; }

        public bool IsSpatialSearch { get; set; }
        public (double Latitude, double Longitude) SpatialPoint { get; set; }
        public double RadiusKm { get; set; }
        public (double Latitude, double Longitude) SpatialMin { get; set; }
        public (double Latitude, double Longitude) SpatialMax { get; set; }
        public SpatialQueryType SpatialType { get; set; }

        /// <summary>
        /// True when this result was produced by <see cref="TryOptimizeOrderBy"/> rather than
        /// <see cref="TryOptimize{T}"/>.  The caller should skip WHERE filtering and use the
        /// index scan as the ordered data source, applying Take(N) directly.
        /// </summary>
        public bool IsOrderByOptimization { get; set; }
    }

    public enum SpatialQueryType { Near, Within }

    /// <summary>
    /// Describes how completely an index scan covers a WHERE expression.
    /// </summary>
    public enum FilterCompleteness
    {
        /// <summary>
        /// The index scan fully covers the WHERE clause; no in-memory post-filter is needed.
        /// Applies to equality, inclusive-bound ranges (>= / <=), boolean members, and compound
        /// AND expressions where both branches map to the same index.
        /// </summary>
        Exact,

        /// <summary>
        /// The BTree scan uses inclusive bounds, but the original operator was strict (> or <).
        /// The boundary value(s) must be excluded by applying the compiled predicate as a post-filter.
        /// </summary>
        StrictBoundary,

        /// <summary>
        /// The index covers only one branch of a compound AND expression.
        /// The full WHERE predicate must be evaluated as a post-filter to satisfy the remaining condition.
        /// </summary>
        PartialAnd,
    }

    [RequiresDynamicCode("Index optimization may use Expression.Compile() to evaluate complex expressions.")]
    public static OptimizationResult? TryOptimize<T>(QueryModel model, IEnumerable<CollectionIndexInfo> indexes, ValueConverterRegistry? registry = null)
    {
        if (model.WhereClause == null) return null;

        return OptimizeExpression(model.WhereClause.Body, model.WhereClause.Parameters[0], indexes, registry);
    }

    /// <summary>
    /// Overload that works directly on a WHERE lambda, without a full <see cref="QueryModel"/>.
    /// Used by <c>DocumentCollection.FetchAsync</c> so the index-selection logic lives in one place.
    /// </summary>
    [RequiresDynamicCode("Index optimization may use Expression.Compile() to evaluate complex expressions.")]
    public static OptimizationResult? TryOptimize<T>(LambdaExpression whereClause, IEnumerable<CollectionIndexInfo> indexes, ValueConverterRegistry? registry = null)
        => OptimizeExpression(whereClause.Body, whereClause.Parameters[0], indexes, registry);

    /// <summary>
    /// Attempts to satisfy an <c>OrderBy[Descending](field).Skip(S).Take(N)</c> query entirely
    /// from a secondary BTree index, avoiding a full <c>FindAll()</c> + in-memory sort.
    /// <para>
    /// Prerequisites: no WHERE clause, a simple single-field OrderBy on an indexed field that
    /// cannot hold null (typed indexes skip null keys, #247), and a Take(N) limit.  An optional
    /// Skip(S) is supported; the caller passes the skip and take counts directly to <c>QueryIndexAsync</c>, which skips index entries before reading
    /// documents so that only the requested window is ever deserialised.
    /// </para>
    /// </summary>
    public static OptimizationResult? TryOptimizeOrderBy(QueryModel model, IEnumerable<CollectionIndexInfo> indexes)
    {
        // Only applicable when there is no WHERE and a Take limit.
        if (model.WhereClause != null) return null;
        if (model.OrderByClause == null) return null;
        if (!model.Take.HasValue) return null;

        var body = model.OrderByClause.Body;
        var param = model.OrderByClause.Parameters[0];

        // The OrderBy key selector must be a simple property access on the entity parameter.
        MemberExpression? keyMember = body switch
        {
            MemberExpression me when me.Expression == param => me,
            // Handle Convert(property) — e.g. enum fields
            UnaryExpression { NodeType: ExpressionType.Convert } ue
                when ue.Operand is MemberExpression me2 && me2.Expression == param => me2,
            _ => null
        };

        if (keyMember is null) return null;

        // Typed indexes do not hold null keys (CollectionSecondaryIndex.Insert skips them), so a
        // window read from the index would leave out every document whose key is null, which LINQ
        // orders first ascending and last descending (#247). A key that can hold null is left to
        // the general path.
        if (CanHoldNull(keyMember)) return null;
        if (!KeysSortLikeValues(keyMember.Type)) return null;

        var propName = keyMember.Member.Name;

        CollectionIndexInfo? index = null;
        foreach (var idx in indexes) { if (idx.Type == IndexType.BTree && Matches(idx, propName)) { index = idx; break; } }
        if (index is null) return null;

        return new OptimizationResult
        {
            IndexName = index.Name,
            IsOrderByOptimization = true
        };
    }

    /// <summary>
    /// True for the property types whose index keys are in the order of the values. The others are
    /// keyed as text (short, uint, TimeSpan, DateOnly, ...) or, for Guid, as bytes in another order.
    /// </summary>
    private static bool KeysSortLikeValues(Type type)
        => type.IsEnum || type == typeof(int) || type == typeof(long) || type == typeof(double) || type == typeof(float)
           || type == typeof(decimal) || type == typeof(string) || type == typeof(bool) || type == typeof(DateTime)
           || type == typeof(DateTimeOffset) || type == typeof(ObjectId);

    private static readonly System.Collections.Concurrent.ConcurrentDictionary<MemberInfo, bool> _annotatedNotNull = new();

    /// <summary>
    /// True when the property can hold null: a <see cref="Nullable{T}"/>, or a reference type that
    /// is not annotated non-nullable (<c>string?</c>, or declared outside a nullable context).
    /// </summary>
    private static bool CanHoldNull(MemberExpression member)
    {
        if (member.Type.IsValueType) return Nullable.GetUnderlyingType(member.Type) != null;
        return !_annotatedNotNull.GetOrAdd(member.Member, IsAnnotatedNotNull);
    }

    /// <summary>
    /// Reads the compiler's nullable metadata for a property or field: its own
    /// <c>NullableAttribute</c>, else the <c>NullableContextAttribute</c> of the declaring type or
    /// an enclosing type. Only the value 1 (not annotated) means non-nullable; missing metadata,
    /// for instance when a trimmer removed it, counts as nullable.
    /// </summary>
    private static bool IsAnnotatedNotNull(MemberInfo member)
    {
        if (member is not (PropertyInfo or FieldInfo)) return false;
        // On a generic type the annotation may describe a type parameter, not the closed type.
        if (member.DeclaringType is { IsGenericType: true }) return false;

        byte? flag = NullableFlag(member, "System.Runtime.CompilerServices.NullableAttribute");
        for (var type = member.DeclaringType; flag is null && type != null; type = type.DeclaringType)
            flag = NullableFlag(type, "System.Runtime.CompilerServices.NullableContextAttribute");
        return flag == 1;
    }

    private static byte? NullableFlag(MemberInfo member, string attributeName)
    {
        foreach (var attribute in member.CustomAttributes)
        {
            if (attribute.AttributeType.FullName != attributeName || attribute.ConstructorArguments.Count != 1)
                continue;
            var argument = attribute.ConstructorArguments[0].Value;
            if (argument is byte single) return single;
            // byte[]: the first element describes the top-level type.
            if (argument is IList<CustomAttributeTypedArgument> { Count: > 0 } flags && flags[0].Value is byte first)
                return first;
        }
        return null;
    }

    [RequiresDynamicCode("Index optimization may use Expression.Compile() to evaluate complex expressions.")]
    private static OptimizationResult? OptimizeExpression(Expression expression, ParameterExpression parameter, IEnumerable<CollectionIndexInfo> indexes, ValueConverterRegistry? registry = null)
    {
        // ... (Existing AndAlso logic remains the same) ...
        if (expression is BinaryExpression binary && binary.NodeType == ExpressionType.AndAlso)
        {
            var left = OptimizeExpression(binary.Left, parameter, indexes, registry);
            var right = OptimizeExpression(binary.Right, parameter, indexes, registry);

            // A vector term must drive the plan: the post-filter cannot evaluate it per document.
            if (left?.IsVectorSearch == true || right?.IsVectorSearch == true)
            {
                var vector = left?.IsVectorSearch == true ? left : right!;
                vector.FilterCompleteness = FilterCompleteness.PartialAnd;
                vector.HasResiduePredicate = true;
                return vector;
            }

            if (left != null && right != null && left.IndexName == right.IndexName
                && !left.IsSpatialSearch && !right.IsSpatialSearch
                && !left.IsFullTextSearch && !right.IsFullTextSearch
                && left.InValues == null && right.InValues == null
                && TryTighterBound(left.MinValue, left.StartInclusive, right.MinValue, right.StartInclusive, lower: true,
                                   out var minValue, out var startInclusive)
                && TryTighterBound(left.MaxValue, left.EndInclusive, right.MaxValue, right.EndInclusive, lower: false,
                                   out var maxValue, out var endInclusive))
            {
                // Both sides are covered by the same index — combine into a single range, keeping
                // the tighter bound where both sides bound the same end (#223).
                // Propagate the stricter completeness: if either branch required a post-filter
                // (StrictBoundary), the merged range still needs one.
                var mergedCompleteness = (left.FilterCompleteness == FilterCompleteness.Exact &&
                                          right.FilterCompleteness == FilterCompleteness.Exact)
                    ? FilterCompleteness.Exact
                    : FilterCompleteness.StrictBoundary;
                return new OptimizationResult
                {
                    IndexName = left.IndexName,
                    MinValue = minValue,
                    MaxValue = maxValue,
                    IsRange = true,
                    FilterCompleteness = mergedCompleteness,
                    StartInclusive = startInclusive,
                    EndInclusive = endInclusive
                };
            }
            // Only one side of the AND is indexable — the index narrows candidates but
            // does not fully satisfy the WHERE; caller must post-filter.
            if (left != null)  { left.FilterCompleteness  = FilterCompleteness.PartialAnd; left.HasResiduePredicate  = true; return left; }
            if (right != null) { right.FilterCompleteness = FilterCompleteness.PartialAnd; right.HasResiduePredicate = true; return right; }
            return null;
        }

        // Handle OR over exact matches on the same indexed field:
        // x => x.Prop == a || x.Prop == b  → multi-point index probes.
        if (expression is BinaryExpression orBinary && orBinary.NodeType == ExpressionType.OrElse)
        {
            var left = OptimizeExpression(orBinary.Left, parameter, indexes, registry);
            var right = OptimizeExpression(orBinary.Right, parameter, indexes, registry);

            if (left != null && right != null &&
                left.IndexName == right.IndexName &&
                !left.IsSpatialSearch && !right.IsSpatialSearch &&
                !left.IsVectorSearch && !right.IsVectorSearch &&
                left.FilterCompleteness == FilterCompleteness.Exact &&
                right.FilterCompleteness == FilterCompleteness.Exact &&
                TryGetPointValues(left, out var leftValues) &&
                TryGetPointValues(right, out var rightValues))
            {
                var merged = new List<object?>(leftValues.Count + rightValues.Count);
                var seen = new HashSet<object?>(s_inValueComparer);
                foreach (var v in leftValues)
                {
                    if (seen.Add(v)) merged.Add(v);
                }
                foreach (var v in rightValues)
                {
                    if (seen.Add(v)) merged.Add(v);
                }

                return new OptimizationResult
                {
                    IndexName = left.IndexName,
                    InValues = merged,
                    IsRange = false,
                    FilterCompleteness = FilterCompleteness.Exact,
                    StartInclusive = true,
                    EndInclusive = true
                };
            }
            return null;
        }

        // Handle bare bool member: e => e.IsActive  (equivalent to e.IsActive == true)
        // Handle logical NOT over bool member: e => !e.IsActive  (equivalent to e.IsActive == false)
        if (expression is MemberExpression bareMember &&
            bareMember.Expression == parameter &&
            bareMember.Type == typeof(bool))
        {
            CollectionIndexInfo? ix = null;
            foreach (var idx in indexes) { if (SupportsKeyLookup(idx) && Matches(idx, bareMember.Member.Name)) { ix = idx; break; } }
            if (ix != null)
                return new OptimizationResult { IndexName = ix.Name, MinValue = true, MaxValue = true, IsRange = false, FilterCompleteness = FilterCompleteness.Exact };
        }

        if (expression is UnaryExpression { NodeType: ExpressionType.Not } notExpr &&
            notExpr.Operand is MemberExpression notMember &&
            notMember.Expression == parameter &&
            notMember.Type == typeof(bool))
        {
            CollectionIndexInfo? ix = null;
            foreach (var idx in indexes) { if (SupportsKeyLookup(idx) && Matches(idx, notMember.Member.Name)) { ix = idx; break; } }
            if (ix != null)
                return new OptimizationResult { IndexName = ix.Name, MinValue = false, MaxValue = false, IsRange = false, FilterCompleteness = FilterCompleteness.Exact };
        }

        // Handle Simple Binary Predicates
        var (propertyName, value, op) = ParseSimplePredicate(expression, parameter, registry);
        if (propertyName != null)
        {
            CollectionIndexInfo? index = null;
            foreach (var idx in indexes) { if (SupportsKeyLookup(idx) && Matches(idx, propertyName)) { index = idx; break; } }
            if (index != null)
            {
                // A null operand: typed indexes do not hold null keys
                // (CollectionSecondaryIndex.Insert skips them), so `== null` has no entry to
                // find, and a null range bound would read as an open bound, turning
                // `x.Prop >= null` (always false) into a scan of every non-null key. Return null
                // so the predicate is evaluated per document, where a null and an absent field
                // both match `== null` (#247).
                if (value == null)
                    return null;

                var result = new OptimizationResult { IndexName = index.Name };
                switch (op)
                {
                    case ExpressionType.Equal:
                        result.MinValue = value;
                        result.MaxValue = value;
                        result.IsRange = false;
                        result.FilterCompleteness = FilterCompleteness.Exact;   // equality on indexed field: scan is exact
                        result.StartInclusive = true;
                        result.EndInclusive   = true;
                        break;
                    case ExpressionType.GreaterThanOrEqual:
                        result.MinValue = value;
                        result.MaxValue = null;
                        result.IsRange = true;
                        result.FilterCompleteness = FilterCompleteness.Exact;   // BTree Range includes lower bound => exact
                        result.StartInclusive = true;
                        result.EndInclusive   = true;  // upper bound is unbounded
                        break;
                    case ExpressionType.GreaterThan:
                        result.MinValue = value;
                        result.MaxValue = null;
                        result.IsRange = true;
                        result.FilterCompleteness = FilterCompleteness.StrictBoundary;  // BTree Range includes lower bound; need post-filter to exclude it
                        result.StartInclusive = false; // strict: boundary value itself is excluded
                        result.EndInclusive   = true;  // upper bound is unbounded
                        break;
                    case ExpressionType.LessThanOrEqual:
                        result.MinValue = null;
                        result.MaxValue = value;
                        result.IsRange = true;
                        result.FilterCompleteness = FilterCompleteness.Exact;   // BTree Range includes upper bound => exact
                        result.StartInclusive = true;  // lower bound is unbounded
                        result.EndInclusive   = true;
                        break;
                    case ExpressionType.LessThan:
                        result.MinValue = null;
                        result.MaxValue = value;
                        result.IsRange = true;
                        result.FilterCompleteness = FilterCompleteness.StrictBoundary;  // BTree Range includes upper bound; need post-filter to exclude it
                        result.StartInclusive = true;  // lower bound is unbounded
                        result.EndInclusive   = false; // strict: boundary value itself is excluded
                        break;
                    default:
                        // NotEqual and any future operators cannot be satisfied by a single
                        // contiguous B-tree range scan.  Return null so the caller falls through
                        // to BsonExpressionEvaluator (Strategy 2) or full-scan (Strategy 3),
                        // both of which evaluate the predicate correctly in-memory.
                        return null;
                }
                return result;
            }
        }

        if (TryParseContainsInPredicate(expression, parameter, registry, out var inPropertyPath, out var inValues))
        {
            CollectionIndexInfo? index = null;
            foreach (var idx in indexes) { if (SupportsKeyLookup(idx) && Matches(idx, inPropertyPath)) { index = idx; break; } }
            if (index != null)
            {
                return new OptimizationResult
                {
                    IndexName = index.Name,
                    InValues = inValues,
                    IsRange = false,
                    FilterCompleteness = FilterCompleteness.Exact,
                    StartInclusive = true,
                    EndInclusive = true
                };
            }
        }

        // Handle StartsWith
        if (expression is MethodCallExpression call && call.Method.Name == "StartsWith" && call.Object is MemberExpression member)
        {
             if (member.Expression == parameter && call.Arguments[0] is ConstantExpression constant && constant.Value is string prefix)
             {
                 CollectionIndexInfo? index = null;
                 foreach (var idx in indexes) { if (Matches(idx, member.Member.Name) && idx.Type == IndexType.BTree) { index = idx; break; } }
                 if (index != null && index.Type == IndexType.BTree)
                 {
                     // [prefix, upper bound): the scan also returns entries equal to the exclusive
                     // upper bound (a string such as "p8" for "p7"), so the post-filter must run.
                     return new OptimizationResult
                     {
                         IndexName = index.Name,
                         MinValue = prefix,
                         MaxValue = PrefixUpperBound(prefix),
                         IsRange = true,
                         FilterCompleteness = FilterCompleteness.StrictBoundary,
                         StartInclusive = true,
                         EndInclusive = false
                     };
                 }
             }
        }

        // Handle Method Calls (VectorSearch, Near, Within)
        if (expression is MethodCallExpression mcall)
        {
            // FullTextMatch(this string text, string query)
            if (mcall.Method.Name == "FullTextMatch" && mcall.Method.DeclaringType == typeof(FullTextExtensions)
                && mcall.Arguments[0] is MemberExpression tMember && tMember.Expression == parameter)
            {
                CollectionIndexInfo? index = null;
                foreach (var idx in indexes) { if (idx.Type == IndexType.FullText && Matches(idx, tMember.Member.Name)) { index = idx; break; } }
                if (index != null)
                {
                    return new OptimizationResult
                    {
                        IndexName = index.Name,
                        IsFullTextSearch = true,
                        FullTextQuery = EvaluateExpression<string>(mcall.Arguments[1])
                    };
                }
            }

            // VectorSearch(this float[] vector, float[] query, int k)
            if (mcall.Method.Name == "VectorSearch" && mcall.Arguments[0] is MemberExpression vMember && vMember.Expression == parameter)
            {
                var query = EvaluateExpression<float[]>(mcall.Arguments[1]);
                var k = EvaluateExpression<int>(mcall.Arguments[2]);
                
                CollectionIndexInfo? index = null;
                foreach (var idx in indexes) { if (idx.Type == IndexType.Vector && Matches(idx, vMember.Member.Name)) { index = idx; break; } }
                if (index != null)
                {
                    return new OptimizationResult
                    {
                        IndexName = index.Name,
                        IsVectorSearch = true,
                        VectorQuery = query,
                        K = k,
                        VectorSearchCall = mcall
                    };
                }
            }
            
            // Near(this (double, double) point, (double, double) center, double radiusKm)
            if (mcall.Method.Name == "Near" && mcall.Arguments[0] is MemberExpression nMember && nMember.Expression == parameter)
            {
                var center = EvaluateExpression<(double, double)>(mcall.Arguments[1]);
                var radius = EvaluateExpression<double>(mcall.Arguments[2]);

                CollectionIndexInfo? index = null;
                foreach (var idx in indexes) { if (idx.Type == IndexType.Spatial && Matches(idx, nMember.Member.Name)) { index = idx; break; } }
                if (index != null)
                {
                    return new OptimizationResult
                    {
                        IndexName = index.Name,
                        IsSpatialSearch = true,
                        SpatialType = SpatialQueryType.Near,
                        SpatialPoint = center,
                        RadiusKm = radius
                    };
                }
            }

            // Within(this (double, double) point, (double, double) min, (double, double) max)
            if (mcall.Method.Name == "Within" && mcall.Arguments[0] is MemberExpression wMember && wMember.Expression == parameter)
            {
                var min = EvaluateExpression<(double, double)>(mcall.Arguments[1]);
                var max = EvaluateExpression<(double, double)>(mcall.Arguments[2]);

                CollectionIndexInfo? index = null;
                foreach (var idx in indexes) { if (idx.Type == IndexType.Spatial && Matches(idx, wMember.Member.Name)) { index = idx; break; } }
                if (index != null)
                {
                    return new OptimizationResult
                    {
                        IndexName = index.Name,
                        IsSpatialSearch = true,
                        SpatialType = SpatialQueryType.Within,
                        SpatialMin = min,
                        SpatialMax = max
                    };
                }
            }
        }

        return null;
    }

    /// <summary>
    /// Returns <paramref name="predicate"/> with <paramref name="call"/> replaced by <c>true</c>,
    /// for post-filtering the candidates of an index that already satisfied that call.
    /// </summary>
    public static LambdaExpression WithoutCall(LambdaExpression predicate, Expression call)
        => Expression.Lambda(predicate.Type, new ReplaceNodeVisitor(call, Expression.Constant(true)).Visit(predicate.Body)!, predicate.Parameters);

    private sealed class ReplaceNodeVisitor : ExpressionVisitor
    {
        private readonly Expression _target;
        private readonly Expression _replacement;

        public ReplaceNodeVisitor(Expression target, Expression replacement)
        {
            _target = target;
            _replacement = replacement;
        }

        public override Expression? Visit(Expression? node)
            => ReferenceEquals(node, _target) ? _replacement : base.Visit(node);
    }

    private static bool TryGetPointValues(OptimizationResult result, out IReadOnlyList<object?> values)
    {
        if (result.InValues != null)
        {
            values = result.InValues;
            return true;
        }

        if (!result.IsRange && Equals(result.MinValue, result.MaxValue))
        {
            values = [result.MinValue];
            return true;
        }

        values = Array.Empty<object?>();
        return false;
    }

    /// <summary>
    /// Picks the tighter of two bounds on the same end of a range (the larger lower bound, the
    /// smaller upper bound; on equal values, the exclusive one). A missing bound (<c>null</c>)
    /// yields the other one. Returns <c>false</c> when the two values cannot be ordered the way
    /// the index orders them; the caller must then keep one side and post-filter the rest.
    /// </summary>
    private static bool TryTighterBound(object? a, bool aInclusive, object? b, bool bInclusive, bool lower,
        out object? value, out bool inclusive)
    {
        if (a == null) { value = b; inclusive = bInclusive; return true; }
        if (b == null) { value = a; inclusive = aInclusive; return true; }

        value = null;
        inclusive = true;
        if (!TryEncodeBound(a, b, out var aKey) || !TryEncodeBound(b, a, out var bKey))
            return false;

        var cmp = aKey.CompareTo(bKey);
        if (cmp == 0)
        {
            value = a;
            inclusive = aInclusive && bInclusive;
        }
        else if ((cmp > 0) == lower)
        {
            value = a;
            inclusive = aInclusive;
        }
        else
        {
            value = b;
            inclusive = bInclusive;
        }
        return true;
    }

    /// <summary>
    /// Encodes a range bound the way <see cref="CollectionSecondaryIndex"/> encodes it, so two bounds
    /// compare in index order. Only for a bound of the same type as <paramref name="other"/>, or a
    /// string next to a pre-encoded string key (a <c>StartsWith</c> upper bound): bounds of different
    /// types may be encoded differently by the index (#222), and sentinels such as <see cref="DBNull"/>
    /// or <c>bool</c> are not range keys.
    /// </summary>
    private static bool TryEncodeBound(object value, object other, out IndexKey key)
    {
        key = default;
        var sameType = value.GetType() == other.GetType();
        var stringAndKey = (value is string && other is IndexKey) || (value is IndexKey && other is string);
        if (!sameType && !stringAndKey)
            return false;

        switch (value)
        {
            case IndexKey ik: key = ik; return true;
            case string s: key = new IndexKey(s); return true;
            case int i: key = new IndexKey(i); return true;
            case long l: key = new IndexKey(l); return true;
            case double d: key = new IndexKey(d); return true;
            case float f: key = new IndexKey((double)f); return true;
            case decimal m: key = new IndexKey(m); return true;
            case ObjectId oid: key = new IndexKey(oid); return true;
            case DateTime dt: key = new IndexKey(new DateTimeOffset(dt.ToUniversalTime()).ToUnixTimeMilliseconds()); return true;
            case DateTimeOffset dto: key = new IndexKey(dto.ToUnixTimeMilliseconds()); return true;
            case byte[] bytes: key = new IndexKey(bytes); return true;
            case Guid g: key = new IndexKey(g.ToByteArray()); return true;
            default:
                if (value.GetType().IsEnum) { key = new IndexKey(Convert.ToInt64(value)); return true; }
                return false;
        }
    }

    /// <summary>
    /// Exclusive upper bound for the index keys of the strings starting with <paramref name="prefix"/>:
    /// its UTF-8 bytes with the last byte incremented (UTF-8 never contains 0xFF). Every key holding those
    /// bytes as a prefix sorts below it, every other key above the prefix sorts above it.
    /// <c>null</c> (unbounded) for an empty prefix, and for one ending in a high surrogate, whose UTF-8
    /// form is not a prefix of the strings that complete the surrogate pair.
    /// </summary>
    private static IndexKey? PrefixUpperBound(string prefix)
    {
        if (prefix.Length == 0 || char.IsHighSurrogate(prefix[prefix.Length - 1])) return null;
        var bytes = System.Text.Encoding.UTF8.GetBytes(prefix);
        bytes[bytes.Length - 1]++;
        return new IndexKey(bytes);
    }

    [RequiresDynamicCode("Fallback expression evaluation uses Expression.Compile() which requires dynamic code generation.")]
    private static T EvaluateExpression<T>(Expression expression)
    {
        if (expression is ConstantExpression constant)
            return (T)constant.Value!;

        // Fast path: closure capture chain — no Compile/DynamicInvoke needed.
        if (TryWalkMemberChain(expression, out var walked))
            return (T)walked!;

        // Rare fallback: arithmetic, ternary, method calls, etc.
        var lambda = Expression.Lambda(expression);
        return (T)lambda.Compile().DynamicInvoke()!;
    }

    /// <summary>
    /// Resolves a <see cref="MemberExpression"/> chain rooted in a <see cref="ConstantExpression"/>
    /// (compiler-generated closure) via <see cref="FieldInfo"/>/<see cref="PropertyInfo"/> only.
    /// </summary>
    private static bool TryWalkMemberChain(Expression expr, out object? value)
    {
        // Fast path: depth-1 closure capture (e.g. `x => x.Prop == capturedVar`).
        // The compiler generates a DisplayClass with a field; the RHS is:
        //   MemberExpression { Member = capturedVar_field, Expression = ConstantExpression(displayClass) }
        // This is by far the most common case — avoid Stack<MemberInfo> allocation entirely.
        if (expr is MemberExpression me1 && me1.Expression is ConstantExpression root1)
        {
            value = me1.Member is FieldInfo fi1
                ? fi1.GetValue(root1.Value)
                : ((PropertyInfo)me1.Member).GetValue(root1.Value);
            return true;
        }

        // General path: arbitrarily deep chain of member accesses on a closure root.
        var chain = new Stack<MemberInfo>();
        Expression? current = expr;

        while (current is MemberExpression me)
        {
            chain.Push(me.Member);
            current = me.Expression;
        }

        if (current is not ConstantExpression root)
        {
            value = null;
            return false;
        }

        object? obj = root.Value;
        foreach (var member in chain)
        {
            if (obj is null) { value = null; return true; }
            obj = member is FieldInfo fi
                ? fi.GetValue(obj)
                : ((PropertyInfo)member).GetValue(obj);
        }

        value = obj;
        return true;
    }

    /// <summary>
    /// Whether equality, range and IN lookups can use the index. Vector, spatial and full-text
    /// indexes do not store property values in key order.
    /// </summary>
    private static bool SupportsKeyLookup(CollectionIndexInfo index)
        => index.Type is not (IndexType.Vector or IndexType.Spatial or IndexType.FullText);

    private static bool Matches(CollectionIndexInfo index, string propertyName)
    {
        // The keys of a compound index are made of all its values: one alone does not find them.
        if (index.PropertyPaths is not { Length: 1 }) return false;
        var indexPath = index.PropertyPaths[0];
        if (indexPath.Equals(propertyName, StringComparison.OrdinalIgnoreCase)) return true;

        // Treat "_id" (BSON primary-key name) and "Id" (C# property name) as equivalent so that
        // an index created with either name can be found when the expression visitor extracts the
        // other.  The serializer writes the field as "_id" for root documents and "id" for nested
        // documents, but both refer to the same primary-key property.
        static string Normalize(string s) =>
            s.Equals("_id", StringComparison.OrdinalIgnoreCase) ? "Id" : s;

        return Normalize(indexPath).Equals(Normalize(propertyName), StringComparison.OrdinalIgnoreCase);
    }

    [RequiresDynamicCode("Index optimization may use Expression.Compile() to evaluate complex expressions.")]
    private static (string? propertyName, object? value, ExpressionType op) ParseSimplePredicate(Expression expression, ParameterExpression parameter, ValueConverterRegistry? registry = null)
    {
        if (expression is BinaryExpression binary)
        {
            var left = binary.Left;
            var right = binary.Right;
            var nodeType = binary.NodeType;

            if (right is MemberExpression && left is ConstantExpression)
            {
                (left, right) = (right, left);
                nodeType = Flip(nodeType);
            }

            if (left is MemberExpression member && right is ConstantExpression constant)
            {
                // Extract full property path (supports nested properties like Address.City.Name)
                var propertyPath = ExtractMemberPath(member, parameter);
                if (propertyPath != null)
                {
                    // Keys of other types are text, not in the order of the values. A float is keyed as a double.
                    if (!HasConverter(propertyPath, registry) && !IsIndexableValue(constant.Value) && constant.Value is not float && !constant.Value!.GetType().IsEnum)
                        return (null, null, ExpressionType.Default);
                    return (propertyPath, constant.Value, nodeType);
                }
            }
            
            // Handle Convert (e.g. enum property compared to int constant)
            if (left is UnaryExpression { NodeType: ExpressionType.Convert or ExpressionType.ConvertChecked } unary
                && unary.Operand is MemberExpression member2 && right is ConstantExpression constant2)
            {
                var propertyPath = ExtractMemberPath(member2, parameter);
                if (propertyPath != null)
                {
                    // If the property is an enum but the constant is the underlying numeric type,
                    // convert back to the enum so ConvertToIndexKey uses the enum branch (same as Insert).
                    var propType = unary.Operand.Type;
                    var val2 = constant2.Value;
                    if (propType.IsEnum && val2 != null && !val2.GetType().IsEnum)
                        val2 = Enum.ToObject(propType, val2);
                    if (!HasConverter(propertyPath, registry) && !TryConvertBound(propType, unary.Type, ref val2, ref nodeType))
                        return (null, null, ExpressionType.Default);
                    return (propertyPath, val2, nodeType);
                }
            }

            // Handle closure captures on the right side (e.g. e.Prop == closureVar.Field)
            if (left is MemberExpression memberLeft)
            {
                var propertyPath = ExtractMemberPath(memberLeft, parameter);
                if (propertyPath != null)
                {
                    try
                    {
                        var val = EvaluateExpression<object>(right);
                        val = TryApplyConverter(propertyPath, val, registry);
                        if (IsIndexableValue(val))
                            return (propertyPath, val, nodeType);
                    }
                    catch { }
                }
            }

            // Handle Convert on left with closure on right
            if (left is UnaryExpression { NodeType: ExpressionType.Convert or ExpressionType.ConvertChecked } unaryLeft
                && unaryLeft.Operand is MemberExpression memberLeft2)
            {
                var propertyPath = ExtractMemberPath(memberLeft2, parameter);
                if (propertyPath != null)
                {
                    try
                    {
                        var val = EvaluateExpression<object>(right);
                        // If the property is an enum, convert the value back to the enum type.
                        var propType = unaryLeft.Operand.Type;
                        if (propType.IsEnum && val != null && !val.GetType().IsEnum)
                            val = Enum.ToObject(propType, val);
                        if (!HasConverter(propertyPath, registry) && !TryConvertBound(propType, unaryLeft.Type, ref val, ref nodeType))
                            return (null, null, ExpressionType.Default);
                        val = TryApplyConverter(propertyPath, val, registry);
                        if (IsIndexableValue(val) || (val != null && val.GetType().IsEnum))
                            return (propertyPath, val, nodeType);
                    }
                    catch { }
                }
            }
        }

        // Handle .Equals() method call: e.Id.Equals(item.Id) or e.Prop.Equals(constant)
        if (expression is MethodCallExpression equalsCall &&
            equalsCall.Method.Name == "Equals" &&
            equalsCall.Arguments.Count == 1 &&
            equalsCall.Object is MemberExpression equalsOnMember)
        {
            var propertyPath = ExtractMemberPath(equalsOnMember, parameter);
            if (propertyPath != null)
            {
                try
                {
                    var val = EvaluateExpression<object>(equalsCall.Arguments[0]);
                    // int.Equals(object) is false for a boxed long of the same value.
                    if (val != null && !HasConverter(propertyPath, registry)
                        && val.GetType() != (Nullable.GetUnderlyingType(equalsOnMember.Type) ?? equalsOnMember.Type))
                        return (null, null, ExpressionType.Default);
                    val = TryApplyConverter(propertyPath, val, registry);
                    if (IsIndexableValue(val))
                        return (propertyPath, val, ExpressionType.Equal);
                }
                catch { }
            }
        }

        return (null, null, ExpressionType.Default);
    }

    [RequiresDynamicCode("Index optimization may use Expression.Compile() to evaluate complex expressions.")]
    private static bool TryParseContainsInPredicate(
        Expression expression,
        ParameterExpression parameter,
        ValueConverterRegistry? registry,
        out string propertyPath,
        out IReadOnlyList<object?> values)
    {
        propertyPath = string.Empty;
        values = Array.Empty<object?>();

        if (expression is not MethodCallExpression call || call.Method.Name != "Contains")
            return false;

        static Expression UnwrapConvert(Expression e)
        {
            while (e is UnaryExpression { NodeType: ExpressionType.Convert or ExpressionType.ConvertChecked } u)
                e = u.Operand;
            return e;
        }

        Expression? collectionExpr = null;
        Expression? memberExpr = null;

        if (call.Object != null && call.Arguments.Count == 1)
        {
            // Instance Contains: list.Contains(x.Prop)
            collectionExpr = call.Object;
            memberExpr = call.Arguments[0];
        }
        else if (call.Object == null && (call.Arguments.Count == 2 || call.Arguments.Count == 3))
        {
            // Enumerable.Contains(list, x.Prop) or MemoryExtensions.Contains(span, x.Prop, comparer)
            // where the comparer argument is typically null.
            if (call.Arguments.Count == 3)
            {
                object? comparer;
                try
                {
                    comparer = EvaluateExpression<object>(call.Arguments[2]);
                }
                catch
                {
                    return false;
                }

                if (comparer != null)
                    return false;
            }

            collectionExpr = call.Arguments[0];
            memberExpr = call.Arguments[1];
        }
        else
        {
            return false;
        }

        var unwrappedMember = UnwrapConvert(memberExpr);
        if (unwrappedMember is not MemberExpression member)
            return false;

        var extractedPath = ExtractMemberPath(member, parameter);
        if (extractedPath == null)
            return false;
        propertyPath = extractedPath;

        if (collectionExpr is MethodCallExpression { Method.Name: "op_Implicit", Object: null } implicitCall &&
            implicitCall.Arguments.Count == 1)
        {
            collectionExpr = implicitCall.Arguments[0];
        }

        object? enumerableObj;
        try
        {
            enumerableObj = EvaluateExpression<object>(collectionExpr);
        }
        catch
        {
            return false;
        }

        if (enumerableObj is not System.Collections.IEnumerable enumerable || enumerableObj is string)
            return false;

        var list = new List<object?>();
        var seen = new HashSet<object?>(s_inValueComparer);
        foreach (var raw in enumerable)
        {
            var converted = TryApplyConverter(propertyPath, raw, registry);
            // A null element would be looked up in the index, which holds no null keys (#247):
            // leave the whole Contains to the per-document predicate.
            if (converted == null) return false;
            if (!HasConverter(propertyPath, registry))
            {
                // Look up the key of the property's own type (an int property among longs).
                var op = ExpressionType.Equal;
                if (!TryConvertBound(member.Type, memberExpr.Type, ref converted, ref op)) return false;
                if (op != ExpressionType.Equal) continue; // no value of the property equals it
            }
            if (!IsIndexableValue(converted)) return false;
            if (seen.Add(converted))
            {
                list.Add(converted);
            }
        }

        values = list;
        return true;
    }

    private static readonly IEqualityComparer<object?> s_inValueComparer = new InValueComparer();

    private sealed class InValueComparer : IEqualityComparer<object?>
    {
        bool IEqualityComparer<object?>.Equals(object? x, object? y)
        {
            if (ReferenceEquals(x, y)) return true;
            if (x is null || y is null) return false;
            if (x is byte[] xb && y is byte[] yb) return xb.AsSpan().SequenceEqual(yb);
            return x.Equals(y);
        }

        int IEqualityComparer<object?>.GetHashCode(object? obj)
        {
            if (obj is null) return 0;
            if (obj is byte[] bytes)
            {
                var hc = new HashCode();
                foreach (var b in bytes) hc.Add(b);
                return hc.ToHashCode();
            }
            return obj.GetHashCode();
        }
    }

    private static object? TryApplyConverter(string propertyPath, object? value, ValueConverterRegistry? registry)
    {
        if (registry == null || value == null) return value;
        // Use top-level property name (first segment) for registry lookup
        var topProp = propertyPath.Contains('.') ? propertyPath[..propertyPath.IndexOf('.')] : propertyPath;
        return registry.TryConvert(topProp, value, out var pv) ? pv : value;
    }

    private static bool HasConverter(string propertyPath, ValueConverterRegistry? registry)
    {
        if (registry == null) return false;
        var topProp = propertyPath.Contains('.') ? propertyPath[..propertyPath.IndexOf('.')] : propertyPath;
        return registry.HasConverter(topProp);
    }

    /// <summary>
    /// Expresses the bound of <c>(<paramref name="comparisonType"/>)property op value</c> in the
    /// property's own type, adjusting <paramref name="op"/> where needed (#222). Index keys carry no
    /// type tag and compare bytewise, so a bound of another type (<c>r.Count &lt; 9.5</c>,
    /// <c>r.Count &gt;= 5L</c> on an <c>int</c> index) would be encoded in another key layout and
    /// bound the wrong range.
    /// <list type="bullet">
    ///   <item>An <c>int</c>/<c>long</c> property gets the integer bound that selects the same values:
    ///         <c>Count &lt; 9.5</c> becomes <c>Count &lt;= 9</c>, <c>Count &gt;= 2.5</c> becomes
    ///         <c>Count &gt;= 3</c>. A bound beyond the property's range (or NaN) makes the comparison
    ///         always true, written <c>Count &gt;= int.MinValue</c> (which still leaves out nulls, as
    ///         the lifted comparison does), or always false, written <c>Count &gt; int.MaxValue</c>.</item>
    ///   <item>Bounds whose keys are already laid out like the property's are kept: <c>float</c> and
    ///         <c>double</c> (a float key is encoded as a double), <c>DateTime</c> and
    ///         <c>DateTimeOffset</c> (both as Unix milliseconds), and numeric bounds on a
    ///         <c>decimal</c> property, which the decimal-keyed index converts itself.</item>
    /// </list>
    /// Returns <c>false</c> when the bound has no exact equivalent in the property's type: a
    /// narrowing cast (<c>(int)r.Total == 5</c> also matches other values of <c>Total</c>), a
    /// floating-point bound beyond the range where the property converts exactly (2^53 for
    /// <c>long</c> to <c>double</c>, 2^24 to <c>float</c>), a NaN bound on a floating-point or
    /// <c>decimal</c> property, or a pair of types not listed above.
    /// The caller then plans no index for the comparison, and the query evaluates it per document.
    /// </summary>
    private static bool TryConvertBound(Type propertyType, Type comparisonType, ref object? value, ref ExpressionType op)
    {
        var target = Nullable.GetUnderlyingType(propertyType) ?? propertyType;
        if (value == null || value is DBNull || value.GetType() == target)
            return true;
        if (op is not (ExpressionType.Equal or ExpressionType.GreaterThan or ExpressionType.GreaterThanOrEqual
            or ExpressionType.LessThan or ExpressionType.LessThanOrEqual))
            return true; // not planned on an index anyway

        if (target.IsEnum)
        {
            // A nullable enum is compared through its underlying type: key it as the enum, like Insert.
            if (value is not (int or long or short or byte or sbyte or ushort or uint)) return false;
            value = Enum.ToObject(target, value);
            return true;
        }

        if (target != typeof(int) && target != typeof(long))
        {
            // NaN has no place in key order: no comparison with it is true.
            if (value is double dn && double.IsNaN(dn) || value is float fn && float.IsNaN(fn))
                return false;
            // (float)x.Double == f also matches other values of the property.
            if (target == typeof(double) && (Nullable.GetUnderlyingType(comparisonType) ?? comparisonType) == typeof(float))
                return false;
            if (target == typeof(double) || target == typeof(float))
                return value is double or float;
            if (target == typeof(decimal))
                return value is int or long or double or float;
            if (target == typeof(DateTime) || target == typeof(DateTimeOffset))
                return value is DateTime or DateTimeOffset;
            return false;
        }

        // Only a widening conversion of the property keeps a comparison equivalent to one bound on it;
        // beyond `exactLimit` distinct property values convert to the same number.
        var cmp = Nullable.GetUnderlyingType(comparisonType) ?? comparisonType;
        double exactLimit;
        if ((cmp == typeof(long) && target == typeof(int)) || cmp == typeof(decimal)) exactLimit = double.PositiveInfinity;
        else if (cmp == typeof(double)) exactLimit = target == typeof(int) ? double.PositiveInfinity : 9007199254740992d;
        else if (cmp == typeof(float)) exactLimit = 16777216d;
        else return false;

        long min = target == typeof(int) ? int.MinValue : long.MinValue;
        long max = target == typeof(int) ? int.MaxValue : long.MaxValue;
        long floor = 0, ceiling = 0;
        bool below = false, above = false, never = false;
        switch (value)
        {
            case int i:
                floor = ceiling = i;
                break;
            case long l:
                if (l < min) below = true;
                else if (l > max) above = true;
                else floor = ceiling = l;
                break;
            case decimal m:
                if (m < min) below = true;
                else if (m > max) above = true;
                else { floor = (long)decimal.Floor(m); ceiling = (long)decimal.Ceiling(m); }
                break;
            case double or float:
                var d = Convert.ToDouble(value);
                if (double.IsNaN(d)) { never = true; break; }
                if (!double.IsPositiveInfinity(exactLimit) && !(Math.Abs(d) < exactLimit)) return false;
                if (d < min) below = true;
                else if (d > max) above = true;
                else { floor = (long)Math.Floor(d); ceiling = (long)Math.Ceiling(d); }
                break;
            default:
                return false;
        }

        if (below || above || never)
        {
            bool always = !never && (op is ExpressionType.LessThan or ExpressionType.LessThanOrEqual ? above
                : op is ExpressionType.GreaterThan or ExpressionType.GreaterThanOrEqual && below);
            (floor, op) = always ? (min, ExpressionType.GreaterThanOrEqual) : (max, ExpressionType.GreaterThan);
        }
        else
        {
            bool integral = floor == ceiling;
            switch (op)
            {
                case ExpressionType.GreaterThanOrEqual: floor = ceiling; break;
                case ExpressionType.GreaterThan: if (!integral) { floor = ceiling; op = ExpressionType.GreaterThanOrEqual; } break;
                case ExpressionType.LessThan: if (!integral) op = ExpressionType.LessThanOrEqual; break;
                case ExpressionType.Equal: if (!integral) { floor = max; op = ExpressionType.GreaterThan; } break;
            }
        }

        value = target == typeof(int) ? (object)(int)floor : floor;
        return true;
    }

    private static readonly HashSet<Type> _knownBsonPrimitives =
    [
        typeof(int), typeof(long), typeof(double), typeof(decimal),
        typeof(bool), typeof(string), typeof(DateTime), typeof(DateTimeOffset),
        typeof(ObjectId), typeof(Guid), typeof(byte[])
    ];

    /// <summary>
    /// Returns <c>true</c> when <paramref name="value"/> can be used directly as an index
    /// key (i.e. it is a BSON-native type). Non-primitive values (e.g. ValueObjects) must be
    /// converted via <see cref="TryApplyConverter"/> before being accepted as index keys.
    /// </summary>
    private static bool IsIndexableValue(object? value)
    {
        if (value == null) return true; // null is valid for range bounds
        var type = Nullable.GetUnderlyingType(value.GetType()) ?? value.GetType();
        return _knownBsonPrimitives.Contains(type);
    }

    /// <summary>
    /// Extracts full dot-notation path from a MemberExpression chain.
    /// Returns null if the expression doesn't start from the expected parameter.
    /// Example: p.Address.City.Name -> "Address.City.Name"
    /// </summary>
    private static string? ExtractMemberPath(MemberExpression memberExpr, ParameterExpression expectedParameter)
    {
        var parts = new List<string>();
        Expression? current = memberExpr;

        while (current is MemberExpression member)
        {
            parts.Insert(0, member.Member.Name);
            current = member.Expression;
        }

        // Should terminate at the parameter (e.g., 'p' in p => p.Name)
        if (current != expectedParameter)
            return null;

        return string.Join(".", parts);
    }

    private static ExpressionType Flip(ExpressionType type) => type switch
    {
        ExpressionType.GreaterThan => ExpressionType.LessThan,
        ExpressionType.LessThan => ExpressionType.GreaterThan,
        ExpressionType.GreaterThanOrEqual => ExpressionType.LessThanOrEqual,
        ExpressionType.LessThanOrEqual => ExpressionType.GreaterThanOrEqual,
        _ => type
    };
}
