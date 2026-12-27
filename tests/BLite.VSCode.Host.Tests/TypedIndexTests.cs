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

    // A database of 5.4, where only the entries of an index tell the type of its keys.
    [Fact]
    public async Task Undo_PutsBackEveryDocumentOfAnEarlierRelease()
    {
        File.Copy(Path.Combine(FixturesPath(), "data.db"), DbPath);
        await _client.SendAsync("open", new { path = DbPath });
        // The values: a document written again by this release may have other bytes, and so another version.
        async Task<List<string>> Contents()
            => (await _client.SendAsync("query", new { path = DbPath, collection = "samples", sort = """{"_id": 1}""", take = 100 }))["rows"]!
                .AsArray().Select(row => row!["id"] + row["cells"]!.ToJsonString()).ToList();
        var before = await Contents();
        Assert.True((bool)(await _client.SendAsync("measure", new { path = DbPath, collection = "samples", filter = "" }))["canRestore"]!);

        await _client.SendAsync("delete", new { path = DbPath, collection = "samples", filter = "" });
        Assert.Equal(0, (int)await _client.SendAsync("count", new { path = DbPath, collection = "samples" }));
        await Task.Delay(DatabaseConnection.IdleTime * 3); // the engine closes and forgets
        await _client.SendAsync("undo", new { path = DbPath, collection = "samples" });
        Assert.NotEmpty(before);
        Assert.Equal(before, await Contents());

        await _client.SendAsync("redo", new { path = DbPath, collection = "samples" });
        Assert.Empty(await Contents());
        await _client.SendAsync("undo", new { path = DbPath, collection = "samples" });
        Assert.Equal(before, await Contents());
    }

    [Fact]
    public async Task Delete_SaysWhenDocumentsCannotBePutBack()
    {
        using (var db = new TestDbContext(DbPath))
        {
            await db.People.InsertAsync(new Person { Id = 1, Name = "Ada", Age = 36 });
            await db.People.CreateIndexAsync(p => new { p.Name, p.Age });
            await db.SaveChangesAsync();
        }
        await _client.SendAsync("open", new { path = DbPath });
        var target = new { path = DbPath, collection = Collection, keys = new[] { "int:1" } };

        var measure = await _client.SendAsync("measure", target);
        Assert.Equal((1, false), ((int)measure["count"]!, (bool)measure["canRestore"]!));
        Assert.Null((await _client.SendAsync("delete", target))["undoId"]);
    }

    private static string FixturesPath([System.Runtime.CompilerServices.CallerFilePath] string file = "")
        => Path.Combine(Path.GetDirectoryName(file)!, "..", "format-fixtures", "v1", "typed");
}
