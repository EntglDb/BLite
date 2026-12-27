using System.Linq.Expressions;
using BLite.Core.Collections;
using BLite.Core.Query;

namespace BLite.Tests;

/// <summary>
/// A query that converts a numeric property (<c>(int)x.Price</c>, an int looked up among longs) selects
/// what the same expression selects in memory, with and without an index; and null list items, dictionary
/// values and fields are kept as nulls.
/// </summary>
public sealed class ConvertedNumberQueryTests : IDisposable
{
    private readonly string _path = Path.Combine(Path.GetTempPath(), $"converted_{Guid.NewGuid():N}.db");

    public void Dispose()
    {
        File.Delete(_path);
        File.Delete(Path.ChangeExtension(_path, ".wal"));
    }

    private static readonly ConvertedNumbers[] Items = Enumerable.Range(1, 12).Select(i => new ConvertedNumbers
    {
        Id = i, IntValue = i > 9 ? i + 250 : i, LongValue = i > 6 ? i + (1L << 32) : i, DoubleValue = i / 2.0 + 0.1, FloatValue = i / 2f,
        Token = new Guid($"{i % 4:x2}0000{i:x2}-0000-0000-0000-000000000000"), Span = TimeSpan.FromHours(i * 7 - 30), Day = (DayOfWeek)(i % 7),
        MaybeInt = i % 2 == 0 ? i + 3 : null, MaybeInts = [i, null], MaybeMap = new() { ["a"] = null, ["b"] = i / 2.0 },
    }).ToArray();

    public static TheoryData<string, Expression<Func<ConvertedNumbers, bool>>> Queries => new()
    {
        { "long[] has int", x => new long[] { 5, 8, 100 }.Contains(x.IntValue) },
        { "long[] beyond int", x => new long[] { 5, 1L << 40 }.Contains(x.IntValue) },
        { "decimal[] has int", x => new[] { 5m, 8m, 8.5m }.Contains(x.IntValue) },
        { "double[] has long", x => new[] { 5d, 6d }.Contains(x.LongValue) },
        { "int[] has enum", x => new[] { 1, 2 }.Contains((int)x.Day) },
        { "int[] has double", x => new[] { 2, 3 }.Contains((int)x.DoubleValue) },
        { "double to int", x => (int)x.DoubleValue == 2 },
        { "double to int >", x => (int)x.DoubleValue > 2 },
        { "long to int", x => (int)x.LongValue == 8 },
        { "int to byte", x => (byte)x.IntValue == 6 },
        { "enum ==", x => x.Day == DayOfWeek.Friday },
        { "int to double", x => x.IntValue > 7.5 },
        { "int to long", x => x.IntValue > 7L },
        { "double to float", x => (float)x.DoubleValue == 1.1f },
        { "float literal", x => x.FloatValue > 2.5f },
        { "Equals of another type", x => x.IntValue.Equals(5L) || x.Id == 1 },
        { "Equals", x => x.IntValue.Equals(5) },
    };

    [Theory, MemberData(nameof(Queries))]
    public async Task Query_without_index(string name, Expression<Func<ConvertedNumbers, bool>> query)
    {
        using var db = new ConvertedNumbersDbContext(_path);
        await Check(name, db.Items, db, query);
    }

    [Theory, MemberData(nameof(Queries))]
    public async Task Query_with_index(string name, Expression<Func<ConvertedNumbers, bool>> query)
    {
        using var db = new ConvertedNumbersIndexedDbContext(_path);
        await Check(name, db.Items, db, query);
    }

    [Fact]
    public async Task Equals_of_another_type_finds_nothing()
    {
        using var db = new ConvertedNumbersIndexedDbContext(_path);
        await Fill(db.Items, db);
        Assert.Empty(await db.Items.AsQueryable().Where(x => x.IntValue.Equals(5L)).ToListAsync());
    }

    /// <summary>An index whose keys are not in the order of the values must not serve OrderBy().Take().</summary>
    [Fact]
    public async Task First_rows_in_order_are_right_with_an_index()
    {
        using var db = new ConvertedNumbersIndexedDbContext(_path);
        await Fill(db.Items, db);
        var all = db.Items.AsQueryable();
        Assert.Equal(Items.OrderBy(x => x.Token).Skip(1).Take(4).Select(x => x.Id), (await all.OrderBy(x => x.Token).Skip(1).Take(4).ToListAsync()).Select(x => x.Id));
        Assert.Equal(Items.OrderBy(x => x.Span).Take(4).Select(x => x.Id), (await all.OrderBy(x => x.Span).Take(4).ToListAsync()).Select(x => x.Id));
        Assert.Equal(Items.OrderByDescending(x => x.LongValue).Take(4).Select(x => x.Id), (await all.OrderByDescending(x => x.LongValue).Take(4).ToListAsync()).Select(x => x.Id));
        Assert.Equal(Items.OrderBy(x => x.FloatValue).Take(4).Select(x => x.Id), (await all.OrderBy(x => x.FloatValue).Take(4).ToListAsync()).Select(x => x.Id));
    }

    [Fact]
    public async Task Null_items_and_values_survive_a_round_trip()
    {
        using (var db = new ConvertedNumbersDbContext(_path)) await Fill(db.Items, db);
        using var reopened = new ConvertedNumbersDbContext(_path);
        foreach (var expected in Items)
            Assert.Equivalent(expected, await reopened.Items.FindByIdAsync(expected.Id), strict: true);
    }

    [Fact]
    public async Task Minimum_and_maximum_from_documents_skip_nulls()
    {
        using var db = new ConvertedNumbersDbContext(_path);
        await Fill(db.Items, db);
        Assert.Equal(5, await db.Items.AsQueryable().MinAsync<int>(IndexMinMax.Scan(BsonAggregator.Min("maybeint"))));
        Assert.Equal(15, await db.Items.AsQueryable().MaxAsync<int>(IndexMinMax.Scan(BsonAggregator.Max("maybeint"))));
    }

    private static async Task Fill(DocumentCollection<int, ConvertedNumbers> items, BLite.Core.DocumentDbContext db)
    {
        foreach (var item in Items) await items.InsertAsync(item);
        await db.SaveChangesAsync();
    }

    private static async Task Check(string name, DocumentCollection<int, ConvertedNumbers> items, BLite.Core.DocumentDbContext db, Expression<Func<ConvertedNumbers, bool>> query)
    {
        await Fill(items, db);
        var expected = Items.Where(query.Compile()).Select(x => x.Id).ToArray();
        Assert.True(expected.Length is > 0 and < 12, $"{name}: the query must select some of the items");
        Assert.Equal(expected, (await items.AsQueryable().Where(query).ToListAsync()).Select(x => x.Id).Order());
    }
}
