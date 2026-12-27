using BLite.Bson;
using BLite.Core;
using BLite.Core.Collections;
using BLite.Core.Encryption;
using BLite.Core.Metadata;
using BLite.Core.Storage;

namespace BLite.Shared;

public enum FormatKind { Draft = 0, Published = 1, Archived = 7 }

public class FormatAddress
{
    public string Street { get; set; } = "";
    public int Number { get; set; }
}

/// <summary>One property for every type whose stored form the format specification describes.</summary>
public class FormatSample
{
    public int Id { get; set; }
    public string Name { get; set; } = "";
    public string? Nick { get; set; }
    public long Big { get; set; }
    public double Ratio { get; set; }
    public decimal Price { get; set; }
    public bool Flag { get; set; }
    public DateTime CreatedAt { get; set; }
    public DateTimeOffset SeenAt { get; set; }
    public Guid Token { get; set; }
    public ObjectId Owner { get; set; }
    public FormatKind Kind { get; set; }
    public int? MaybeCount { get; set; }
    public TimeSpan Span { get; set; }
    public DateOnly Day { get; set; }
    public TimeOnly Time { get; set; }
    public List<string> Tags { get; set; } = new();
    public FormatAddress Address { get; set; } = new();
}

public class FormatText
{
    public string Id { get; set; } = "";
    public string Text { get; set; } = "";
}

/// <summary>Writes the sample databases of tests/format-fixtures that need typed collections.</summary>
public partial class FormatFixtureDbContext : DocumentDbContext
{
    public DocumentCollection<int, FormatSample> Samples { get; set; } = null!;
    public DocumentCollection<string, FormatText> Texts { get; set; } = null!;

    public FormatFixtureDbContext(string path, PageFileConfig config) : base(path, config) => InitializeCollections();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<FormatSample>().ToCollection("samples").HasKey(x => x.Id)
            .HasIndex(x => x.Name, "by_name", unique: true)
            .HasIndex(x => x.Nick, "by_nick")
            .HasIndex(x => x.Big, "by_big")
            .HasIndex(x => x.Ratio, "by_ratio")
            .HasIndex(x => x.Price, "by_price")
            .HasIndex(x => x.CreatedAt, "by_created")
            .HasIndex(x => x.Token, "by_token")
            .HasIndex(x => x.Owner, "by_owner")
            .HasIndex(x => x.Kind, "by_kind")
            .HasIndex(x => x.MaybeCount, "by_maybe");
        modelBuilder.Entity<FormatText>().ToCollection("texts").HasKey(x => x.Id);
    }
}
