using BLite.Core;
using BLite.Core.Collections;
using BLite.Core.Metadata;

namespace BLite.Shared;

public class SmallIntegers
{
    public int Id { get; set; }
    public byte ByteValue { get; set; }
    public sbyte SByteValue { get; set; }
    public short ShortValue { get; set; }
    public ushort UShortValue { get; set; }
    public uint UIntValue { get; set; }
    public ulong ULongValue { get; set; }
    public byte? MaybeByte { get; set; }
    public sbyte? MaybeSByte { get; set; }
    public short? MaybeShort { get; set; }
    public ushort? MaybeUShort { get; set; }
    public uint? MaybeUInt { get; set; }
    public ulong? MaybeULong { get; set; }
    public List<short> Shorts { get; set; } = new();
    public uint[] UInts { get; set; } = [];
    public Dictionary<string, ushort> Map { get; set; } = new();
    public List<short?> MaybeShorts { get; set; } = [];
    public ulong?[] MaybeULongs { get; set; } = [];
    public Dictionary<string, ulong?> MaybeMap { get; set; } = [];
}

/// <summary>Integer properties smaller than int, and unsigned ones, without indexes.</summary>
public partial class SmallIntegerDbContext : DocumentDbContext
{
    public DocumentCollection<int, SmallIntegers> Items { get; set; } = null!;

    public SmallIntegerDbContext(string path) : base(path) => InitializeCollections();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
        => modelBuilder.Entity<SmallIntegers>().ToCollection("small_integers");
}

/// <summary>The same entity with an index on each property.</summary>
public partial class SmallIntegerIndexedDbContext : DocumentDbContext
{
    public DocumentCollection<int, SmallIntegers> Items { get; set; } = null!;

    public SmallIntegerIndexedDbContext(string path) : base(path) => InitializeCollections();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
        => modelBuilder.Entity<SmallIntegers>().ToCollection("small_integers")
            .HasIndex(x => x.ByteValue)
            .HasIndex(x => x.SByteValue)
            .HasIndex(x => x.ShortValue)
            .HasIndex(x => x.UShortValue)
            .HasIndex(x => x.UIntValue)
            .HasIndex(x => x.ULongValue)
            .HasIndex(x => x.MaybeShort);
}

public class SmallIntegerKeys
{
    public int Id { get; set; }
    public byte Level { get; set; }
    public short Delta { get; set; }
    public uint Size { get; set; }
    public ulong Total { get; set; }
    public short? Maybe { get; set; }
}

/// <summary>Used only with indexes, so that its generated filter class searches them.</summary>
public partial class SmallIntegerKeysDbContext : DocumentDbContext
{
    public DocumentCollection<int, SmallIntegerKeys> Items { get; set; } = null!;

    public SmallIntegerKeysDbContext(string path) : base(path) => InitializeCollections();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
        => modelBuilder.Entity<SmallIntegerKeys>().ToCollection("small_integer_keys")
            .HasIndex(x => x.Level)
            .HasIndex(x => x.Delta)
            .HasIndex(x => x.Size)
            .HasIndex(x => x.Total)
            .HasIndex(x => x.Maybe);
}
