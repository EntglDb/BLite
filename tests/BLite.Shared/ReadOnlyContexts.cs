using BLite.Core;
using BLite.Core.Collections;
using BLite.Core.Metadata;
using BLite.Core.Retention;
using BLite.Core.Storage;

namespace BLite.Shared;

public class RoItem
{
    public int Id { get; set; }
    public string Name { get; set; } = "";
    public decimal Price { get; set; }
    public int Stock { get; set; }

    public static RoItem Make(int id) => new() { Id = id, Name = $"name {id % 10}", Price = id + 0.01m, Stock = id % 7 };
}

public class RoReading
{
    public int Id { get; set; }
    public DateTime Time { get; set; }
}

public partial class RoContext : DocumentDbContext
{
    public DocumentCollection<int, RoItem> Items { get; set; } = null!;
    public DocumentCollection<int, RoReading> Readings { get; set; } = null!;

    public RoContext(string path, PageFileConfig config) : base(path, config) => InitializeCollections();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<RoItem>().ToCollection("items")
            .HasIndex(x => x.Name, "by_name")
            .HasIndex(x => x.Price, "by_price")
            .HasRetentionPolicy(p => p.MaxDocumentCount(1_000_000).TriggerOn(RetentionTrigger.OnInsert | RetentionTrigger.Scheduled));
        modelBuilder.Entity<RoReading>().ToCollection("readings").HasTimeSeries(r => r.Time, TimeSpan.FromDays(100_000));
    }
}

/// <summary>The model of a later application version: an index more, and one with another definition.</summary>
public partial class RoLaterContext : DocumentDbContext
{
    public DocumentCollection<int, RoItem> Items { get; set; } = null!;

    public RoLaterContext(string path, PageFileConfig config) : base(path, config) => InitializeCollections();

    protected override void OnModelCreating(ModelBuilder modelBuilder) =>
        modelBuilder.Entity<RoItem>().ToCollection("items")
            .HasIndex(x => x.Stock, "by_name")
            .HasIndex(x => x.Price, "by_price")
            .HasIndex(x => x.Stock, "by_stock");
}
