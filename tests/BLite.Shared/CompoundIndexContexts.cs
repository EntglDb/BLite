using BLite.Core;
using BLite.Core.Collections;
using BLite.Core.Metadata;

namespace BLite.Shared;

// Contexts for CompoundIndexTests.

public sealed class CiPlace
{
    public string City { get; set; } = "";
}

public sealed class CiBooking
{
    public int Id { get; set; }
    public string Guest { get; set; } = "";
    public string? Note { get; set; }
    public int Room { get; set; }
    public decimal Price { get; set; }
    public DateTime Start { get; set; }
    public TimeOnly Hour { get; set; }
    public CiPlace? Place { get; set; }
}

/// <summary>Compound indexes declared in the model; one gives a property another name.</summary>
public partial class CiModelContext : DocumentDbContext
{
    public DocumentCollection<int, CiBooking> Bookings { get; set; } = null!;
    public CiModelContext(string path) : base(path) => InitializeCollections();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
        => modelBuilder.Entity<CiBooking>().ToCollection("ci_bookings")
            .HasIndex(x => new { x.Guest, x.Room }, "guest_room", unique: true)
            .HasIndex(x => new { When = x.Start, x.Hour, x.Price, x.Note, x.Place!.City }, "others");
}

/// <summary>The same collection without declared indexes.</summary>
public partial class CiPlainContext : DocumentDbContext
{
    public DocumentCollection<int, CiBooking> Bookings { get; set; } = null!;
    public CiPlainContext(string path) : base(path) => InitializeCollections();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
        => modelBuilder.Entity<CiBooking>().ToCollection("ci_bookings");
}
