// BLite.Core — vector index search candidate for BLQL $nearVector
// Copyright (C) 2026 Luca Fabbri — AGPL-3.0

using BLite.Core.Indexing;

namespace BLite.Core.Query.Blql;

/// <summary>
/// The <c>$nearVector</c> condition of a BLQL filter, split off by
/// <see cref="BlqlFilter.SplitNearVector"/> so the query runs it on the field's vector index.
/// </summary>
internal sealed class VectorSearchCandidate
{
    /// <summary>Field path of the vector (lower-invariant).</summary>
    public string Field { get; }

    /// <summary>The query vector.</summary>
    public float[] Vector { get; }

    /// <summary>Number of nearest neighbours to take from the index.</summary>
    public int K { get; }

    /// <summary>Metric the query asks for, or <c>null</c> to use the index's own metric.</summary>
    public VectorMetric? Metric { get; }

    public VectorSearchCandidate(string field, float[] vector, int k, VectorMetric? metric)
    {
        Field = field;
        Vector = vector;
        K = k;
        Metric = metric;
    }
}
