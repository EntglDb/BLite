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
        Id = i, IntValue = i > 9 ? i + 250 : i, LongValue = i > 6 ? i + (1L << 32) : i, DoubleValue = i / 2.0, Day = (DayOfWeek)(i % 7),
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
