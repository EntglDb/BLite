using System.ComponentModel.DataAnnotations.Schema;
using BLite.Bson;
using BLite.Core;
using BLite.Core.Collections;
using BLite.Core.Metadata;

namespace BLite.Shared;

// Contexts for TypedIndexDynamicWriteTests (#362).

public enum TiState { Open = 1, Closed = 2, Archived = 3 }

public sealed class TiPlace
{
    public string City { get; set; } = "";
    public int Floor { get; set; }
}

/// <summary>One property of every type a B-tree index can key.</summary>
public sealed class TiDoc
{
    public int Id { get; set; }
    public string Text { get; set; } = "";
    public string? OptionalText { get; set; }
    public int Number { get; set; }
    public int? OptionalNumber { get; set; }
    public long Big { get; set; }
    public double Real { get; set; }
    public float Single { get; set; }
    public decimal Price { get; set; }
    public decimal? OptionalPrice { get; set; }
    public bool Flag { get; set; }
    public DateTime When { get; set; }
    public DateTimeOffset Moment { get; set; }
    public ObjectId Reference { get; set; }
    public Guid Token { get; set; }
    public byte[] Blob { get; set; } = [];
    public TiState State { get; set; }
    public TiState? OptionalState { get; set; }
    public byte Small { get; set; }
    public TimeSpan Duration { get; set; }
    public DateOnly Day { get; set; }
    public TimeOnly Hour { get; set; }
    public TiPlace? Place { get; set; }
}

/// <summary>An index on every property, and the same documents' source without any.</summary>
public partial class TiContext : DocumentDbContext
{
    public DocumentCollection<int, TiDoc> Docs { get; set; } = null!;
    public TiContext(string path) : base(path) => InitializeCollections();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<TiDoc>().ToCollection("ti_docs")
            .HasIndex(x => x.Text)
            .HasIndex(x => x.OptionalText)
            .HasIndex(x => x.Number)
            .HasIndex(x => x.OptionalNumber)
            .HasIndex(x => x.Big)
            .HasIndex(x => x.Real)
            .HasIndex(x => x.Single)
            .HasIndex(x => x.Price)
            .HasIndex(x => x.OptionalPrice)
            .HasIndex(x => x.Flag)
            .HasIndex(x => x.When)
            .HasIndex(x => x.Moment)
            .HasIndex(x => x.Reference)
            .HasIndex(x => x.Token)
            .HasIndex(x => x.Blob)
            .HasIndex(x => x.State)
            .HasIndex(x => x.OptionalState)
            .HasIndex(x => x.Small)
            .HasIndex(x => x.Duration)
            .HasIndex(x => x.Day)
            .HasIndex(x => x.Hour)
            .HasIndex(x => x.Place!.City)
            .HasIndex(x => x.Place!.Floor);
    }
}

/// <summary>The same documents without indexes, in another database.</summary>
public partial class TiSourceContext : DocumentDbContext
{
    public DocumentCollection<int, TiDoc> Docs { get; set; } = null!;
    public TiSourceContext(string path) : base(path) => InitializeCollections();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
        => modelBuilder.Entity<TiDoc>().ToCollection("ti_docs");
}

public sealed class TiAccount
{
    public int Id { get; set; }
    public string Email { get; set; } = "";
    public int Age { get; set; }

    [Column("nick_name")]
    public string Nick { get; set; } = "";
    public string Notes { get; set; } = "";
}

public partial class TiAccountContext : DocumentDbContext
{
    public DocumentCollection<int, TiAccount> Accounts { get; set; } = null!;
    public TiAccountContext(string path) : base(path) => InitializeCollections();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<TiAccount>().ToCollection("ti_accounts")
            .HasIndex(x => x.Email, unique: true)
            .HasIndex(x => x.Age);
    }
}

/// <summary>An index whose keys cannot be derived from the stored documents: the field is renamed.</summary>
public partial class TiRenamedContext : DocumentDbContext
{
    public DocumentCollection<int, TiAccount> Accounts { get; set; } = null!;
    public TiRenamedContext(string path) : base(path) => InitializeCollections();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
        => modelBuilder.Entity<TiAccount>().ToCollection("ti_accounts").HasIndex(x => x.Nick);
}
