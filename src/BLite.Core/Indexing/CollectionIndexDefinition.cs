using System;
using System.Diagnostics.CodeAnalysis;
using System.Linq.Expressions;
using BLite.Bson;

namespace BLite.Core.Indexing;

/// <summary>
/// High-level metadata and configuration for a custom index on a document collection.
/// Wraps low-level IndexOptions and provides strongly-typed expression-based key extraction.
/// </summary>
/// <typeparam name="T">Document type</typeparam>
public sealed class CollectionIndexDefinition<T> where T : class
{
    /// <summary>
    /// Unique name for this index (auto-generated or user-specified)
    /// </summary>
    public string Name { get; }
    
    /// <summary>
    /// Property paths that make up this index key.
    /// Examples: ["Age"] for simple index, ["City", "Age"] for compound index
    /// </summary>
    public string[] PropertyPaths { get; }
    
    /// <summary>
    /// If true, enforces uniqueness constraint on the indexed values
    /// </summary>
    public bool IsUnique { get; }
    
    /// <summary>
    /// Type of index structure (from existing IndexType enum)
    /// </summary>
    public IndexType Type { get; }

    /// <summary>Vector dimensions (only for Vector index)</summary>
    public int Dimensions { get; }

    /// <summary>Distance metric (only for Vector index)</summary>
    public VectorMetric Metric { get; }
    
    /// <summary>
    /// Compiled function to extract the index key from a document.
    /// Compiled for maximum performance (10-100x faster than interpreting Expression).
    /// </summary>
    public Func<T, object> KeySelector { get; }
    
    /// <summary>
    /// Original expression for the key selector (for analysis and serialization)
    /// </summary>
    public Expression<Func<T, object>> KeySelectorExpression { get; }
    
    /// <summary>
    /// If true, this is the primary key index (_id)
    /// </summary>
    public bool IsPrimary { get; }

    /// <summary>
    /// Creates a new index definition
    /// </summary>
    /// <param name="name">Index name</param>
    /// <param name="propertyPaths">Property paths for the index</param>
    /// <param name="keySelectorExpression">Expression to extract key from document</param>
    /// <param name="isUnique">Enforce uniqueness</param>
    /// <param name="type">Index structure type (BTree or Hash)</param>
    /// <param name="isPrimary">Is this the primary key index</param>
    [RequiresDynamicCode("Index key selectors are compiled using Expression.Compile() which requires dynamic code generation.")]
    public CollectionIndexDefinition(
        string name,
        string[] propertyPaths,
        Expression<Func<T, object>> keySelectorExpression,
        bool isUnique = false,
        IndexType type = IndexType.BTree,
        bool isPrimary = false,
        int dimensions = 0,
        VectorMetric metric = VectorMetric.Cosine)
    {
        if (string.IsNullOrWhiteSpace(name))
            throw new ArgumentException("Index name cannot be empty", nameof(name));
        
        if (propertyPaths == null || propertyPaths.Length == 0)
            throw new ArgumentException("Property paths cannot be empty", nameof(propertyPaths));
        
        Name = name;
        PropertyPaths = propertyPaths;
        if (keySelectorExpression == null)
            throw new ArgumentNullException(nameof(keySelectorExpression));
        KeySelectorExpression = type == IndexType.BTree ? SelectValues(keySelectorExpression, propertyPaths) : keySelectorExpression;
        KeySelector = KeySelectorExpression.Compile(); // Compile for performance
        IsUnique = isUnique;
        Type = type;
        IsPrimary = isPrimary;
        Dimensions = dimensions;
        Metric = metric;
    }
    
    /// <summary>
    /// Makes a selector of several properties, <c>p => new { p.City, p.Age }</c>, return their values
    /// in an array, as the definition rebuilt from the stored paths does when the collection is
    /// opened again: the names in the anonymous type are not stored. One of a single property
    /// returns its value.
    /// </summary>
    [RequiresDynamicCode("Builds the array with Expression.NewArrayInit, which requires dynamic code generation.")]
    private static Expression<Func<T, object>> SelectValues(Expression<Func<T, object>> selector, string[] propertyPaths)
    {
        var body = selector.Body;
        while (body is UnaryExpression { NodeType: ExpressionType.Convert } convert && convert.Type == typeof(object))
            body = convert.Operand;
        if (body is not NewExpression { Arguments: var values } || values.Count != propertyPaths.Length)
            return selector;

        var boxed = new Expression[values.Count];
        for (int i = 0; i < boxed.Length; i++)
            boxed[i] = Expression.Convert(values[i], typeof(object));
        return Expression.Lambda<Func<T, object>>(
            boxed.Length == 1 ? boxed[0] : Expression.Convert(Expression.NewArrayInit(typeof(object), boxed), typeof(object)),
            selector.Parameters);
    }

    /// <summary>
    /// Converts this high-level definition to low-level IndexOptions for BTreeIndex
    /// </summary>
    public IndexOptions ToIndexOptions()
    {
        if (Type == IndexType.Vector)
            return IndexOptions.CreateVector(Dimensions, Metric, fields: PropertyPaths);

        return new IndexOptions
        {
            Type = Type,
            Unique = IsUnique,
            Fields = PropertyPaths,
            Dimensions = Dimensions,
            Metric = Metric
        };
    }
    
    /// <summary>
    /// Checks if this index can be used for a query on the specified property path
    /// </summary>
    public bool CanSupportQuery(string propertyPath)
    {
        // Simple index: exact match required
        if (PropertyPaths.Length == 1)
            return PropertyPaths[0].Equals(propertyPath, StringComparison.OrdinalIgnoreCase);
        
        // Compound index: can support if queried property is the first component
        // e.g., index on ["City", "Age"] can support query on "City" but not just "Age"
        return PropertyPaths[0].Equals(propertyPath, StringComparison.OrdinalIgnoreCase);
    }
    
    /// <summary>
    /// Checks if this index can support queries on multiple properties (compound queries)
    /// </summary>
    public bool CanSupportCompoundQuery(string[] propertyPaths)
    {
        if (propertyPaths == null || propertyPaths.Length == 0)
            return false;
        
        // Check if queried paths are a prefix of this index
        // e.g., index on ["City", "Age", "Name"] can support ["City"] or ["City", "Age"]
        if (propertyPaths.Length > PropertyPaths.Length)
            return false;
        
        for (int i = 0; i < propertyPaths.Length; i++)
        {
            if (!PropertyPaths[i].Equals(propertyPaths[i], StringComparison.OrdinalIgnoreCase))
                return false;
        }
        
        return true;
    }

    /// <summary>
    /// Tries to extract the index key from a document with null-safe traversal.
    /// Returns false if any intermediate property in a nested path is null.
    /// </summary>
    /// <param name="document">Document instance</param>
    /// <param name="key">Extracted key value (null if traversal failed)</param>
    /// <returns>True if key was successfully extracted, false if null encountered</returns>
    public bool TryGetKey(T document, out object? key)
    {
        try
        {
            key = KeySelector(document);
            
            // KeySelector succeeded, but we need to verify nested path wasn't interrupted by null
            // For simple properties, null is a valid value (nullable types)
            // For nested properties (e.g., Address.City), we treat null intermediate as missing key
            if (key == null && PropertyPaths.Length == 1 && PropertyPaths[0].Contains('.'))
            {
                // Nested property returned null - could be:
                // 1. Intermediate null (Address = null -> Address.City fails)
                // 2. Final property null (Address.City = null is valid)
                // Since KeySelector doesn't throw, we assume (2) and allow null keys
                return true;
            }
            
            return true;
        }
        catch (NullReferenceException)
        {
            // Null encountered during traversal (e.g., document.Address.City when Address is null)
            key = null;
            return false;
        }
    }

    public override string ToString()
    {
        var uniqueStr = IsUnique ? "Unique" : "Non-Unique";
        var paths = string.Join(", ", PropertyPaths);
        return $"{Name} ({uniqueStr} {Type} on [{paths}])";
    }
}

/// <summary>
/// Information about an existing index (for querying index metadata)
/// </summary>
public sealed class CollectionIndexInfo
{
    public string Name { get; init; } = string.Empty;
    public string[] PropertyPaths { get; init; } = Array.Empty<string>();
    public bool IsUnique { get; init; }
    public IndexType Type { get; init; }
    public bool IsPrimary { get; init; }
    public long EstimatedDocumentCount { get; init; }
    public long EstimatedSizeBytes { get; init; }

    public override string ToString()
    {
        return $"{Name}: {string.Join(", ", PropertyPaths)} ({EstimatedDocumentCount} docs, {EstimatedSizeBytes:N0} bytes)";
    }
}
