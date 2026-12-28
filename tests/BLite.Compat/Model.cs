using System.ComponentModel.DataAnnotations;
using BLite.Core;
using BLite.Core.Collections;
using BLite.Core.Indexing;
using BLite.Core.Metadata;
using BLite.Core.Storage;

namespace BLite.Compat;

public enum OrderStatus { New, Paid, Shipped }

public class Address
{
    public string City { get; set; } = "";
    public int Number { get; set; }
}

public class OrderLine
{
    public string Product { get; set; } = "";
    public decimal Price { get; set; }
}

public class Order
{
    [Key] public int Id { get; set; }
    public string Code { get; set; } = "";
    public string Customer { get; set; } = "";
    public int Number { get; set; }
    public decimal Total { get; set; }
    public double Weight { get; set; }
    public long Ticks { get; set; }
    public DateTime Created { get; set; }
    public bool Urgent { get; set; }
    public int? Discount { get; set; }
    public string? Remark { get; set; }
    public OrderStatus Status { get; set; }
    public Guid Reference { get; set; }
    public Address Address { get; set; } = new();
    public List<string> Tags { get; set; } = [];
    public List<OrderLine> Lines { get; set; } = [];

    /// <summary>The order that every version writes for this id and revision.</summary>
    public static Order Make(int id, int revision)
    {
        var n = id % 1000; // ids that differ by 1000 share the unique values
        return new()
        {
            Id = id,
            Code = $"C{n:0000}" + (revision == 0 ? "" : "-r" + revision),
            Customer = "customer " + n % 20,
            Number = n,
            Total = n * 10.25m - 1000 + revision,
            Weight = n / 8.0 - 10,
            Ticks = 9_007_199_254_740_993L - n,
            Created = new DateTime(2020, 1, 1, 0, 0, 0, DateTimeKind.Utc).AddHours(n),
            Urgent = n % 3 == 0,
            Discount = n % 4 == 0 ? null : n % 7,
            Remark = n % 50 == 0 ? new string('x', 40_000) : n % 5 == 0 ? null : "perché 漢字 " + revision, // some need overflow pages
            Status = (OrderStatus)(n % 3),
            Reference = new Guid(n, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10),
            Address = new Address { City = "city " + n % 10, Number = n },
            Tags = [.. Enumerable.Range(0, n % 4).Select(i => "tag" + i)],
            Lines = [.. Enumerable.Range(0, n % 3).Select(i => new OrderLine { Product = "p" + i, Price = i + 0.5m })],
        };
    }
}

public class Note
{
    [Key] public string Id { get; set; } = "";
    public string Text { get; set; } = "";

    public static Note Make(string id) => new() { Id = id, Text = "text of " + id };
}

/// <summary>Under a unique index of two properties, which 5.3 and 5.4 refuse to fill (#365).</summary>
public class Booking
{
    [Key] public int Id { get; set; }
    public string Room { get; set; } = "";
    public int Day { get; set; }

    public static Booking Make(int id) => new() { Id = id, Room = "room " + id % 5, Day = id };
}

public class Place
{
    [Key] public int Id { get; set; }
    public (double Latitude, double Longitude) Location { get; set; }
    public float[] Embedding { get; set; } = [];

    public static Place Make(int id) => new()
    {
        Id = id,
        Location = (40 + id * 0.05, 10 + id * 0.05), // about 7 km from one to the next
        Embedding = [id, id * 2, 100 - id],
    };
}

public class Reading
{
    [Key] public int Id { get; set; }
    public DateTime Time { get; set; }
    public double Value { get; set; }

    public static Reading Make(int id) => new() { Id = id, Time = new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc).AddMinutes(id), Value = id / 4.0 };
}

public partial class CompatContext : DocumentDbContext
{
    public DocumentCollection<int, Order> Orders { get; set; } = null!;
    public DocumentCollection<string, Note> Notes { get; set; } = null!;

    public DocumentCollection<int, Booking> Bookings { get; set; } = null!;
    public DocumentCollection<int, Place> Places { get; set; } = null!;
    public DocumentCollection<int, Reading> Readings { get; set; } = null!;

    public CompatContext(string path, PageFileConfig config) : base(path, config) => InitializeCollections();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Order>().ToCollection("orders").HasKey(o => o.Id)
            .HasIndex(o => o.Code, unique: true)
            .HasIndex(o => o.Customer)
            .HasIndex(o => o.Total)
            .HasIndex(o => o.Weight)
            .HasIndex(o => o.Created)
            .HasIndex(o => o.Discount)
            .HasIndex(o => new { o.Customer, o.Created });
        modelBuilder.Entity<Note>().ToCollection("notes").HasKey(n => n.Id)
            .HasIndex(n => n.Text);
        modelBuilder.Entity<Booking>().ToCollection("bookings").HasKey(b => b.Id)
            .HasIndex(b => new { b.Room, b.Day }, unique: true);
        modelBuilder.Entity<Place>().ToCollection("places").HasKey(p => p.Id)
            .HasSpatialIndex(p => p.Location, name: "by_location")
            .HasVectorIndex(p => p.Embedding, dimensions: 3, metric: VectorMetric.L2, name: "by_embedding");
        modelBuilder.Entity<Reading>().ToCollection("readings").HasKey(r => r.Id)
            .HasTimeSeries(r => r.Time, TimeSpan.FromDays(100_000));
    }
}

#if FULLTEXT
public class Article
{
    [Key] public int Id { get; set; }
    public string Text { get; set; } = "";

    public static Article Make(int id) => new() { Id = id, Text = $"Common words, and number{id} at the università" };
}

public partial class SearchContext : DocumentDbContext
{
    public DocumentCollection<int, Article> Articles { get; set; } = null!;

    public SearchContext(string path, PageFileConfig config) : base(path, config) => InitializeCollections();

    protected override void OnModelCreating(ModelBuilder modelBuilder) =>
        modelBuilder.Entity<Article>().ToCollection("articles").HasKey(a => a.Id).HasFullTextIndex(a => a.Text, "by_words");
}
#endif
