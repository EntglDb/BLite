using BLite.Bson;
using BLite.Core;

namespace BLite.Tests;

public sealed class DictionaryExhaustionTests : IDisposable
{
    private readonly string _path = Path.Combine(Path.GetTempPath(), $"dict_{Guid.NewGuid():N}.db");

    public void Dispose()
    {
        File.Delete(_path);
        File.Delete(Path.ChangeExtension(_path, ".wal"));
    }

    [Fact]
    public async Task A_new_field_name_after_the_last_id_is_refused_and_leaves_documents_readable()
    {
        using (var engine = new BLiteEngine(_path))
        {
            var docs = engine.GetOrCreateCollection("docs", BsonIdType.Int32);
            await docs.InsertAsync(docs.CreateDocument(["_id", "name"], b => b.AddId(new BsonId(1)).AddString("name", "first")));
            await engine.CommitAsync();

            engine.Storage.ImportDictionary(new Dictionary<ushort, string> { [ushort.MaxValue] = "last" });

            Assert.Throws<InvalidOperationException>(() => engine.RegisterKeys(["one_too_many"]));
            engine.RegisterKeys(["name", "last"]); // known names still work

            var read = await docs.FindByIdAsync(new BsonId(1));
            Assert.True(read!.TryGetValue("_id", out var id));
            Assert.Equal(1, id.AsInt32);
        }

        using var reopened = new BLiteEngine(_path);
        Assert.Throws<InvalidOperationException>(() => reopened.RegisterKeys(["one_too_many"]));
        var again = await reopened.GetOrCreateCollection("docs", BsonIdType.Int32).FindByIdAsync(new BsonId(1));
        Assert.True(again!.TryGetValue("name", out var name));
        Assert.Equal("first", name.AsString);
    }
}
