using BLite.Shared;
using BLite.Tests;

namespace BLite.VSCode.Host.Tests;

/// <summary>What the editor writes must be found by the indexes of the application (#362).</summary>
public sealed class TypedIndexTests : IAsyncLifetime
{
    private const string Collection = "people_collection";
    private readonly string _directory = Directory.CreateTempSubdirectory("blite-host-typed-").FullName;
    private readonly HostClient _client = new();

    private string DbPath => Path.Combine(_directory, "typed.db");

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync()
    {
        await _client.DisposeAsync();
        Directory.Delete(_directory, recursive: true);
    }

    [Fact]
    public async Task Edits_AreFoundByTheIndexesOfTheApplication()
    {
        using (var db = new TestDbContext(DbPath))
        {
            for (var i = 1; i <= 5; i++)
                await db.People.InsertAsync(new Person { Id = i, Name = "P" + i, Age = i * 10 });
            await db.SaveChangesAsync();
        }

        await _client.SendAsync("open", new { path = DbPath });
        await _client.SendAsync("setField", new { path = DbPath, collection = Collection, key = "int:1", field = "age", text = "77" });
        await _client.SendAsync("insert", new { path = DbPath, collection = Collection, json = """{"_id":99,"name":"new","age":30}""" });
        await _client.SendAsync("delete", new { path = DbPath, collection = Collection, keys = new[] { "int:2" } });
        await _client.SendAsync("delete", new { path = DbPath, collection = Collection, keys = new[] { "int:4" } });
        await _client.SendAsync("undo", new { path = DbPath, collection = Collection });
        await _client.SendAsync("vacuum", new { path = DbPath });
        await _client.SendAsync("close", new { path = DbPath });

        using var check = new TestDbContext(DbPath);
        int[] IdsOfAge(int age) => check.People.AsQueryable().Where(p => p.Age == age).ToList().Select(p => p.Id).Order().ToArray();
        Assert.Equal([1], IdsOfAge(77));
        Assert.Empty(IdsOfAge(10));
        Assert.Equal([3, 99], IdsOfAge(30));
        Assert.Empty(IdsOfAge(20));
        Assert.Equal([4], IdsOfAge(40));
    }
}
