using System.Linq.Expressions;
using BLite.Core.Collections;
using BLite.Core.Query;
using BLite.Shared.Filters;

namespace BLite.Tests;

/// <summary>
/// byte, sbyte, short, ushort, uint and ulong properties are stored, read back and queried like
/// int and long ones, with and without an index.
/// </summary>
public sealed class SmallIntegerPropertyTests : IDisposable
{
    private readonly string _path = Path.Combine(Path.GetTempPath(), $"small_int_{Guid.NewGuid():N}.db");

    public void Dispose()
    {
        File.Delete(_path);
        File.Delete(Path.ChangeExtension(_path, ".wal"));
    }

    // Values whose order as text differs from their order as numbers.
    private static readonly SmallIntegers[] Items = Enumerable.Range(1, 12).Select(i => new SmallIntegers
    {
        Id = i, ByteValue = (byte)(i * 20), SByteValue = (sbyte)(i * 15 - 100), ShortValue = (short)(i * 3 - 10), UShortValue = (ushort)(i * 5000),
        UIntValue = (uint)i * 300_000_000u, ULongValue = (ulong)i * 1_500_000_000_000_000_000ul,
        MaybeByte = i % 2 == 0 ? (byte)i : null, MaybeSByte = i % 2 == 0 ? (sbyte)-i : null, MaybeShort = i % 2 == 0 ? (short)(i - 6) : null,
        MaybeUShort = i % 2 == 0 ? (ushort)i : null, MaybeUInt = i % 2 == 0 ? uint.MaxValue - (uint)i : null, MaybeULong = i % 2 == 0 ? (ulong)i : null,
        Shorts = [short.MinValue, (short)i], UInts = [uint.MaxValue, (uint)i], Map = new() { ["a"] = ushort.MaxValue, ["b"] = (ushort)i },
        MaybeShorts = [null, short.MinValue, (short)i], MaybeULongs = [ulong.MaxValue, null], MaybeMap = new() { ["a"] = null, ["b"] = ulong.MaxValue },
    }).ToArray();

    public static TheoryData<string, Expression<Func<SmallIntegers, bool>>> Queries
    {
        get
        {
            byte b = 100; sbyte sb = -10; short s = 5; ushort us = 25_000; uint ui = 2_400_000_000; ulong ul = 4_500_000_000_000_000_000; short? ms = 0;
            return new()
            {
                { "byte ==", x => x.ByteValue == b }, { "byte >", x => x.ByteValue > b }, { "byte range", x => x.ByteValue >= 60 && x.ByteValue < 200 },
                { "sbyte ==", x => x.SByteValue == sb }, { "sbyte <", x => x.SByteValue < sb }, { "sbyte >", x => x.SByteValue > sb },
                { "short ==", x => x.ShortValue == s }, { "short >", x => x.ShortValue > s }, { "short <", x => x.ShortValue < s }, { "short constant", x => x.ShortValue >= -4 },
                { "ushort ==", x => x.UShortValue == us }, { "ushort >", x => x.UShortValue > us },
                { "uint ==", x => x.UIntValue == ui }, { "uint >", x => x.UIntValue > ui }, { "uint <=", x => x.UIntValue <= ui },
                { "ulong ==", x => x.ULongValue == ul }, { "ulong >", x => x.ULongValue > ul },
                { "short? ==", x => x.MaybeShort == ms }, { "short? >", x => x.MaybeShort > ms }, { "short? null", x => x.MaybeShort == null },
                { "ulong > double", x => x.ULongValue > 9.5e18 }, { "ulong < decimal", x => x.ULongValue < 10_000_000_000_000_000_000m },
                { "short == long", x => x.ShortValue == 5L }, { "uint > long", x => x.UIntValue > 2_400_000_000L }, { "short > double", x => x.ShortValue > 4.5 },
                { "ulong constant", x => x.ULongValue >= 10_500_000_000_000_000_000 }, { "short CompareTo", x => x.ShortValue.CompareTo(s) > 0 }, { "ulong CompareTo", x => x.ULongValue.CompareTo(ul) > 0 },
                { "byte Equals", x => x.ByteValue.Equals(b) }, { "ulong in", x => new[] { 10_500_000_000_000_000_000, 5ul }.Contains(x.ULongValue) }, { "uint? in", x => new uint?[] { uint.MaxValue - 2, 5 }.Contains(x.MaybeUInt) },
                { "uint constant", x => x.UIntValue > 2_400_000_000 }, { "long[] has short", x => new long[] { 5, 8, 100 }.Contains(x.ShortValue) }, { "int[] has short", x => new[] { 5, 8, 100 }.Contains(x.ShortValue) },
                { "int > ulong cast", x => (ulong)x.Id > 3ul }, { "narrowed ushort", x => (byte)x.UShortValue == 136 },
                { "ulong as long", x => (long)x.ULongValue < 0 },
                { "short in", x => new short[] { 5, 8, 100 }.Contains(x.ShortValue) },
            };
        }
    }

    [Fact]
    public async Task Values_survive_a_round_trip()
    {
        using (var db = new SmallIntegerDbContext(_path)) await Fill(db.Items, db);
        using var reopened = new SmallIntegerDbContext(_path);
        foreach (var expected in Items)
            Assert.Equivalent(expected, await reopened.Items.FindByIdAsync(expected.Id), strict: true);
    }

    [Theory, MemberData(nameof(Queries))]
    public async Task Query_without_index(string name, Expression<Func<SmallIntegers, bool>> query)
    {
        using var db = new SmallIntegerDbContext(_path);
        await Fill(db.Items, db);
        await Check(name, db.Items, query);
    }

    [Theory, MemberData(nameof(Queries))]
    public async Task Query_with_index(string name, Expression<Func<SmallIntegers, bool>> query)
    {
        using var db = new SmallIntegerIndexedDbContext(_path);
        await Fill(db.Items, db);
        await Check(name, db.Items, query);
    }

    [Theory, InlineData(false), InlineData(true)]
    public async Task Order_is_numeric(bool indexed)
    {
        async Task Run(DocumentCollection<int, SmallIntegers> items)
        {
            Assert.Equal(Items.Select(x => x.Id), (await items.AsQueryable().OrderBy(x => x.ByteValue).ToListAsync()).Select(x => x.Id));
            Assert.Equal(Items.Select(x => x.Id), (await items.AsQueryable().OrderBy(x => x.ShortValue).ToListAsync()).Select(x => x.Id));
            Assert.Equal(Items.Select(x => x.Id), (await items.AsQueryable().OrderBy(x => x.UIntValue).ToListAsync()).Select(x => x.Id));
            Assert.Equal(Items.Select(x => x.Id).Reverse(), (await items.AsQueryable().OrderByDescending(x => x.UShortValue).ToListAsync()).Select(x => x.Id));
            Assert.Equal([1, 2, 3, 4], (await items.AsQueryable().OrderBy(x => x.ByteValue).Take(4).ToListAsync()).Select(x => x.Id));
            Assert.Equal([12, 11, 10, 9], (await items.AsQueryable().OrderByDescending(x => x.ShortValue).Take(4).ToListAsync()).Select(x => x.Id));
            Assert.Equal([3, 4, 5, 6], (await items.AsQueryable().OrderBy(x => x.SByteValue).Skip(2).Take(4).ToListAsync()).Select(x => x.Id));
            Assert.Equal([1, 2, 3, 4], (await items.AsQueryable().OrderBy(x => x.ULongValue).Take(4).ToListAsync()).Select(x => x.Id));
            Assert.Equal(26, await items.AsQueryable().MaxAsync(x => x.ShortValue));
            Assert.Equal((byte)20, await items.AsQueryable().MinAsync(x => x.ByteValue));
        }
        if (indexed) { using var db = new SmallIntegerIndexedDbContext(_path); await Fill(db.Items, db); await Run(db.Items); }
        else { using var db = new SmallIntegerDbContext(_path); await Fill(db.Items, db); await Run(db.Items); }
    }

    [Theory, InlineData(false), InlineData(true)]
    public async Task Projections_return_the_values(bool indexed)
    {
        async Task Run(DocumentCollection<int, SmallIntegers> items)
        {
            var all = items.AsQueryable();
            Assert.Equal(Items.Select(x => x.ByteValue).Order(), (await all.Select(x => x.ByteValue).ToListAsync()).Order());
            Assert.Equal(Items.Select(x => x.ShortValue).Order(), (await all.Select(x => x.ShortValue).ToListAsync()).Order());
            Assert.Equal(Items.Select(x => x.ULongValue).Order(), (await all.Select(x => x.ULongValue).ToListAsync()).Order());
            Assert.Equal(Items.Select(x => x.MaybeUInt).Order(), (await all.Select(x => x.MaybeUInt).ToListAsync()).Order());
            Assert.Equal(Items.Select(x => (x.SByteValue, x.UShortValue, x.UIntValue, x.MaybeShort)).Order(),
                (await all.Select(x => new { x.SByteValue, x.UShortValue, x.UIntValue, x.MaybeShort }).ToListAsync()).Select(x => (x.SByteValue, x.UShortValue, x.UIntValue, x.MaybeShort)).Order());
            Assert.Equal(Items.Max(x => x.ULongValue), await all.MaxAsync(x => x.ULongValue));
            Assert.Equal(Items.Sum(x => x.ShortValue), await all.SumAsync(x => x.ShortValue));
        }
        if (indexed) { using var db = new SmallIntegerIndexedDbContext(_path); await Fill(db.Items, db); await Run(db.Items); }
        else { using var db = new SmallIntegerDbContext(_path); await Fill(db.Items, db); await Run(db.Items); }
    }

    [Theory, MemberData(nameof(Queries))]
    public async Task Query_with_projection(string name, Expression<Func<SmallIntegers, bool>> query)
    {
        using var db = new SmallIntegerDbContext(_path);
        await Fill(db.Items, db);
        var expected = Items.Where(query.Compile()).Select(x => x.UIntValue).ToArray();
        var actual = (await db.Items.AsQueryable().Where(query).Select(x => x.UIntValue).ToListAsync()).Order().ToArray();
        Assert.True(expected.SequenceEqual(actual), $"{name}: [{string.Join(", ", expected)}] expected, got [{string.Join(", ", actual)}]");
    }

    [Fact]
    public async Task Generated_filters_without_an_index()
    {
        using var db = new SmallIntegerDbContext(_path);
        await Fill(db.Items, db);

        async Task Expect(int[] ids, BLite.Bson.BsonReaderPredicate filter) => Assert.Equal(ids, await Ids(db.Items.ScanAsync(filter)));
        await Expect([5], SmallIntegersFilter.ByteValueEq(100));
        await Expect([1, 2, 3], SmallIntegersFilter.ShortValueLt(2));
        await Expect([9, 10, 11, 12], SmallIntegersFilter.UIntValueGte(2_700_000_000));
        await Expect([8, 9, 10, 11, 12], SmallIntegersFilter.ULongValueGt(10_500_000_000_000_000_000));
        await Expect([8, 10, 12], SmallIntegersFilter.MaybeShortGt(0));
        await Expect([5, 7], SmallIntegersFilter.UShortValueIn([25_000, 35_000]));
        await Expect([5, 7], SmallIntegersFilter.ULongValueIn([7_500_000_000_000_000_000, 10_500_000_000_000_000_000]));
    }

    [Theory, InlineData(false), InlineData(true)]
    public async Task Generated_filters_with_an_index(bool knownIndex)
    {
        using var db = new SmallIntegerKeysDbContext(_path);
        for (int i = 1; i <= 12; i++)
            await db.Items.InsertAsync(new SmallIntegerKeys
            {
                Id = i, Level = (byte)(i * 20), Delta = (short)(i * 3 - 10), Size = (uint)i * 300_000_000u,
                Total = (ulong)i * 1_500_000_000_000_000_000ul, Maybe = i % 2 == 0 ? (short)(i - 6) : null,
            });
        await db.SaveChangesAsync();
        var indexes = knownIndex ? db.Items.GetIndexes().ToArray() : [];

        async Task Expect(int[] ids, IndexQueryPlan plan) => Assert.Equal(ids, await Ids(db.Items.ScanAsync(plan)));
        await Expect([5], SmallIntegerKeysFilter.LevelEq(100, indexes));
        await Expect([6, 7, 8, 9, 10, 11, 12], SmallIntegerKeysFilter.LevelGt(100, indexes));
        await Expect([1, 2, 3], SmallIntegerKeysFilter.DeltaLt(2, indexes));
        await Expect([4, 5, 6], SmallIntegerKeysFilter.DeltaBetween(0, 8, indexes));
        await Expect([4, 6], SmallIntegerKeysFilter.DeltaIn([2, 8], indexes));
        await Expect([9, 10, 11, 12], SmallIntegerKeysFilter.SizeGte(2_700_000_000, indexes));
        await Expect([8, 9, 10, 11, 12], SmallIntegerKeysFilter.TotalGt(10_500_000_000_000_000_000, indexes));
        await Expect([8, 10, 12], SmallIntegerKeysFilter.MaybeGt(0, indexes));
        Assert.Equal((byte)20, await db.Items.AsQueryable().MinAsync<byte>(SmallIntegerKeysFilter.LevelMin(indexes)));
        Assert.Equal((byte)240, await db.Items.AsQueryable().MaxAsync<byte>(SmallIntegerKeysFilter.LevelMax(indexes)));
        Assert.Equal((short)-4, await db.Items.AsQueryable().MinAsync<short>(SmallIntegerKeysFilter.MaybeMin(indexes)));
        Assert.Equal(18_000_000_000_000_000_000, await db.Items.AsQueryable().MaxAsync<ulong>(SmallIntegerKeysFilter.TotalMax(indexes)));
    }

    private static async Task<int[]> Ids<T>(IAsyncEnumerable<T> found) where T : class
    {
        var ids = new List<int>();
        await foreach (var item in found) ids.Add(item is SmallIntegers s ? s.Id : ((SmallIntegerKeys)(object)item).Id);
        return ids.Order().ToArray();
    }

    private static async Task Fill(DocumentCollection<int, SmallIntegers> items, BLite.Core.DocumentDbContext db)
    {
        foreach (var item in Items) await items.InsertAsync(item);
        await db.SaveChangesAsync();
    }

    private static async Task Check(string name, DocumentCollection<int, SmallIntegers> items, Expression<Func<SmallIntegers, bool>> query)
    {
        var expected = Items.Where(query.Compile()).Select(x => x.Id).ToArray();
        Assert.True(expected.Length is > 0 and < 12, $"{name}: the query must select some of the items");
        Assert.Equal(expected, (await items.AsQueryable().Where(query).ToListAsync()).Select(x => x.Id).Order());
    }
}
