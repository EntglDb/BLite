using BLite.Core;
using BLite.Core.Collections;
using BLite.Core.Metadata;

namespace BLite.Shared;

public class ConvertedNumbers
{
    public int Id { get; set; }
    public int IntValue { get; set; }
    public long LongValue { get; set; }
    public double DoubleValue { get; set; }
    public float FloatValue { get; set; }
    public Guid Token { get; set; }
    public TimeSpan Span { get; set; }
    public DayOfWeek Day { get; set; }
    public int? MaybeInt { get; set; }
    public List<int?> MaybeInts { get; set; } = [];
    public Dictionary<string, double?> MaybeMap { get; set; } = [];
}

/// <summary>Numbers compared after a conversion, without indexes.</summary>
public partial class ConvertedNumbersDbContext : DocumentDbContext
{
    public DocumentCollection<int, ConvertedNumbers> Items { get; set; } = null!;

    public ConvertedNumbersDbContext(string path) : base(path) => InitializeCollections();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
        => modelBuilder.Entity<ConvertedNumbers>().ToCollection("converted_numbers");
}

/// <summary>The same entity with an index on each number.</summary>
public partial class ConvertedNumbersIndexedDbContext : DocumentDbContext
{
    public DocumentCollection<int, ConvertedNumbers> Items { get; set; } = null!;

    public ConvertedNumbersIndexedDbContext(string path) : base(path) => InitializeCollections();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
        => modelBuilder.Entity<ConvertedNumbers>().ToCollection("converted_numbers")
            .HasIndex(x => x.IntValue)
            .HasIndex(x => x.LongValue)
            .HasIndex(x => x.DoubleValue)
            .HasIndex(x => x.FloatValue)
            .HasIndex(x => x.Token)
            .HasIndex(x => x.Span)
            .HasIndex(x => x.Day)
            .HasIndex(x => x.MaybeInt);
}
