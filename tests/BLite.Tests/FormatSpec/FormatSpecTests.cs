using System.Runtime.CompilerServices;
using System.Text.Json.Nodes;
using BLite.Bson;
using BLite.Core;
using BLite.Core.Encryption;
using BLite.Core.Indexing;
using BLite.Core.Storage;

namespace BLite.Tests.FormatSpec;

/// <summary>
/// Keeps RFC.md, C-BSON.md, the sample databases of tests/format-fixtures and the engine in step.
/// A failure here means that the on-disk format changed: update the specification, then
/// <see cref="SpecReader"/>. Never regenerate the committed files to make a test pass: they stand
/// for the databases users already have.
/// </summary>
public sealed class FormatSpecTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("blite-format-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    public static TheoryData<string> Cases => new(FormatFixtures.Cases.Keys);

    private static string FixtureRoot([CallerFilePath] string source = "") =>
        Path.GetFullPath(Path.Combine(Path.GetDirectoryName(source)!, "..", "..", "format-fixtures", "v1"));

    /// <summary>The specification describes the committed files.</summary>
    [Theory, MemberData(nameof(Cases))]
    public void Reader_written_from_the_spec_reads_the_committed_file(string name) =>
        Check(Path.Combine(FixtureRoot(), name));

    /// <summary>The specification describes what the engine writes today.</summary>
    [Theory, MemberData(nameof(Cases))]
    public async Task Reader_written_from_the_spec_reads_a_new_file(string name)
    {
        await FormatFixtures.WriteAsync(name, _dir);
        Check(_dir);
    }

    /// <summary>The sample files have a single directory page.</summary>
    [Fact]
    public async Task Reader_written_from_the_spec_follows_a_key_value_directory_of_several_pages()
    {
        using (var engine = new BLiteEngine(Path.Combine(_dir, "data.db"), PageFileConfig.Small))
        {
            // One data page per value: a directory page of 8 KB lists about 400.
            for (var i = 0; i < 900; i++) engine.KvStore.Set($"k{i}", new byte[5000]);
            await engine.CheckpointAsync();
        }
        var db = new SpecReader(Path.Combine(_dir, "data.db"));
        Assert.Equal(Enumerable.Range(0, 900).Select(i => $"k{i}").Order(), db.KeyValues().Select(p => p.Key).Order());
    }

    /// <summary>The engine still reads the committed files.</summary>
    [Theory, MemberData(nameof(Cases))]
    public async Task Engine_reads_the_committed_file(string name)
    {
        CopyDirectory(Path.Combine(FixtureRoot(), name), _dir);
        var expected = Expected(_dir);
        var path = Path.Combine(_dir, "data.db");
        using var engine = expected["masterKey"] is { } key
            ? new BLiteEngine(path, CryptoOptions.FromMasterKey(Convert.FromHexString(key.GetValue<string>())), baseConfig: PageFileConfig.Small)
            : expected["passphrase"] is { } passphrase
                ? new BLiteEngine(path, PageFileConfig.Small with { CryptoProvider = new AesGcmCryptoProvider(new CryptoOptions(passphrase.GetValue<string>())) })
                : new BLiteEngine(path);

        var reader = Open(name);
        foreach (var collection in expected["collections"]!.AsArray())
        {
            var documents = collection!["documents"]!.AsArray();
            if (documents.Count == 0) continue;
            var ids = documents.Select(d => ToBsonId(d!["_id"]!.AsObject())).ToArray();
            var stored = engine.GetOrCreateCollection(collection["name"]!.GetValue<string>(), ids[0].Type);
            Assert.Equal(documents.Count, await stored.CountAsync());
            for (int i = 0; i < ids.Length; i++)
                AssertSame(documents[i]!, reader.ReadDocument((await stored.FindByIdAsync(ids[i]))!.RawData.Span));
        }
        foreach (var pair in expected["keyValues"]?.AsArray() ?? [])
            Assert.Equal(pair!["value"]!.GetValue<string>(), Convert.ToHexString(engine.KvStore.Get(pair["key"]!.GetValue<string>())!));
    }

    private static BsonId ToBsonId(JsonObject id)
    {
        var (type, value) = id.First();
        return type switch
        {
            "int32" => new BsonId(value!.GetValue<int>()),
            "int64" => new BsonId(long.Parse(value!.GetValue<string>())),
            "string" => new BsonId(value!.GetValue<string>()),
            _ => new BsonId(new ObjectId(Convert.FromHexString(value!.GetValue<string>()))),
        };
    }

    [Fact]
    public void Index_keys_match_the_reference_vectors()
    {
        var vectors = JsonNode.Parse(File.ReadAllText(Path.Combine(FixtureRoot(), "index-keys.json")))!;
        foreach (var format in new[] { "typed", "dynamic" })
            foreach (var vector in vectors[format]!.AsArray())
            {
                var expected = vector!["key"]!.GetValue<string>();
                Assert.Equal((vector.ToJsonString(), expected), (vector.ToJsonString(), Convert.ToHexString(SpecValue.IndexKey(vector["value"], format == "dynamic"))));
            }
    }

    /// <summary>A whole record that does not decrypt ends the log; what comes before it is valid.</summary>
    [Fact]
    public void Damaged_encrypted_record_ends_the_log()
    {
        CopyDirectory(Path.Combine(FixtureRoot(), "encrypted-wal"), _dir);
        var path = Path.Combine(_dir, "data.wal");
        var log = File.ReadAllBytes(path)[..^7]; // without the envelope cut short that ends the sample
        File.WriteAllBytes(path, [.. log, 17, 0, 0, 0, .. new byte[12 + 17 + 16]]);
        Check(_dir);
    }

    /// <summary>The cases must keep covering what they were made for.</summary>
    [Fact]
    public void Committed_files_contain_the_structures_they_document()
    {
        var overflow = Open("overflow");
        var chain = 0;
        for (uint id = 2; id < PageCount("overflow", overflow); id++) if (overflow.Page(id)[4] == 6) chain++;
        Assert.True(chain >= 4, $"{chain} overflow pages");

        var btree = Open("btree");
        btree.ReadTree(btree.Collections[0].PrimaryRoot, out var height);
        Assert.True(height >= 3, $"height {height}");
        Assert.NotEmpty(btree.FreePages());

        Assert.True(Open("dictionary").DictionaryPages > 1);
        Assert.True(Open("wal").WalPagesApplied > 0);
        Assert.True(Open("encrypted-wal").WalPagesApplied > 0);

        var typed = Open("typed");
        var samples = typed.Collections.Single(c => c.Name == "samples");
        var first = typed.ReadTree(samples.PrimaryRoot)[0];
        typed.ReadContainer(typed.DocumentBytes(first.Page, first.Slot), out var offsets);
        Assert.NotEmpty(offsets!);

        var special = Open("special-indexes");
        Assert.Equal(0, special.Page(special.Collections.Single(c => c.Name == "places").Indexes[0].Root)[32]); // an internal R-tree node
    }

    /// <summary>
    /// Writes the committed files. Only for a case that is not there yet, or a new format version:
    /// BLITE_WRITE_FORMAT_FIXTURES=1 dotnet test --filter Write_missing_fixtures
    /// </summary>
    [Fact]
    public async Task Write_missing_fixtures()
    {
        if (Environment.GetEnvironmentVariable("BLITE_WRITE_FORMAT_FIXTURES") != "1") return;
        foreach (var name in FormatFixtures.Cases.Keys)
        {
            var dir = Path.Combine(FixtureRoot(), name);
            if (Directory.Exists(dir)) continue;
            Directory.CreateDirectory(dir);
            await FormatFixtures.WriteAsync(name, dir);
        }
    }

    // ── Comparison ───────────────────────────────────────────────────────────

    private static JsonObject Expected(string dir) => JsonNode.Parse(File.ReadAllText(Path.Combine(dir, "expected.json")))!.AsObject();

    private static SpecReader Open(string name) => Read(Path.Combine(FixtureRoot(), name));

    private static uint PageCount(string name, SpecReader db) => (uint)(new FileInfo(Path.Combine(FixtureRoot(), name, "data.db")).Length / db.PageSize);

    private static SpecReader Read(string dir)
    {
        var expected = Expected(dir);
        return new SpecReader(Path.Combine(dir, "data.db"), expected["passphrase"]?.GetValue<string>(),
            expected["masterKey"] is { } key ? Convert.FromHexString(key.GetValue<string>()) : null);
    }

    private static void Check(string dir)
    {
        var expected = Expected(dir);
        var db = Read(dir);
        Assert.Equal(expected["pageSize"]!.GetValue<int>(), db.PageSize);
        db.FreePages();

        var collections = expected["collections"]!.AsArray();
        Assert.Equal(collections.Select(c => c!["name"]!.GetValue<string>()).Order(), db.Collections.Select(c => c.Name).Order());
        foreach (var expectedCollection in collections)
        {
            var collection = db.Collections.Single(c => c.Name == expectedCollection!["name"]!.GetValue<string>());
            CheckCollection(db, expectedCollection!, collection);
        }

        var pairs = expected["keyValues"]?.AsArray().Select(p => $"{p!["key"]} {p["value"]} {p["hasExpiry"]}").Order(StringComparer.Ordinal) ?? Enumerable.Empty<string>();
        Assert.Equal(pairs, db.KeyValues().Select(p => $"{p.Key} {Convert.ToHexString(p.Value)} {(p.ExpiresAtTicks is null ? "false" : "true")}").Order(StringComparer.Ordinal));
    }

    private static void CheckCollection(SpecReader db, JsonNode expected, SpecCollection collection)
    {
        var expectedDocuments = expected["documents"]!.AsArray().ToDictionary(d => d!["_id"]!.ToJsonString(), d => d!);
        var idAt = new Dictionary<(uint, ushort), JsonNode>();
        byte[]? previous = null;
        foreach (var entry in db.ReadTree(collection.PrimaryRoot))
        {
            Assert.True(previous is null || previous.AsSpan().SequenceCompareTo(entry.Key) < 0, "primary keys ascend");
            previous = entry.Key;
            var document = db.ReadDocument(db.DocumentBytes(entry.Page, entry.Slot));
            var id = document["_id"]!;
            Assert.Equal(Convert.ToHexString(SpecValue.IndexKey(id, dynamicFormat: false)), Convert.ToHexString(entry.Key));
            Assert.Equal(entry, db.Find(collection.PrimaryRoot, entry.Key)! with { Key = entry.Key });
            Assert.True(expectedDocuments.Remove(id.ToJsonString(), out var expectedDocument), $"unexpected document {id.ToJsonString()}");
            AssertSame(expectedDocument, document);
            idAt[(entry.Page, entry.Slot)] = id;
        }
        Assert.Empty(expectedDocuments);
        Assert.Equal(expected["timeSeriesField"]?.GetValue<string>(), collection.TimeSeriesField);

        if (collection.SchemaRoot != 0) Assert.NotEmpty(db.Schemas(collection.SchemaRoot));

        var indexes = expected["indexes"]!.AsArray();
        if (indexes.Count == 0) return;
        Assert.Equal(indexes.Select(i => i!["name"]!.GetValue<string>()).Order(), collection.Indexes.Select(i => i.Name).Order());
        foreach (var expectedIndex in indexes)
        {
            var index = collection.Indexes.Single(i => i.Name == expectedIndex!["name"]!.GetValue<string>());
            Assert.Equal(expectedIndex!["type"]!.GetValue<int>(), index.Type);
            CheckIndex(db, expectedIndex, index, idAt);
        }
    }

    private static void CheckIndex(SpecReader db, JsonNode expected, SpecIndex index, Dictionary<(uint, ushort), JsonNode> idAt)
    {
        string Id(uint page, ushort slot) => idAt[(page, slot)].ToJsonString();
        var entries = expected["entries"]!.AsArray();
        IEnumerable<string> expectedLines, lines;
        switch (index.Type)
        {
            case 1:
                Assert.Equal(expected["unique"]!.GetValue<bool>(), index.Unique);
                Assert.Equal(expected["keyFormat"]!.GetValue<int>(), index.KeyFormat);
                bool dynamicFormat = index.KeyFormat == 2;
                expectedLines = entries.Select(e =>
                {
                    var key = SpecValue.IndexKey(e!["value"], dynamicFormat);
                    // The keys of typed indexes end with the primary key of the document.
                    if (!dynamicFormat) key = [.. key, .. SpecValue.IndexKey(e["id"], false)];
                    return $"{Convert.ToHexString(key)} {e["id"]!.ToJsonString()}";
                });
                lines = db.ReadTree(index.Root).Select(e => $"{Convert.ToHexString(e.Key)} {Id(e.Page, e.Slot)}");
                if (expected["duplicateKeyOrder"] != null)
                {
                    var keys = db.ReadTree(index.Root).Select(e => Convert.ToHexString(e.Key)).ToArray();
                    Assert.Equal(keys.Order(StringComparer.Ordinal), keys);
                    (expectedLines, lines) = (expectedLines.Order(StringComparer.Ordinal), lines.Order(StringComparer.Ordinal));
                }
                break;
            case 4:
                Assert.Equal((expected["dimensions"]!.GetValue<int>(), expected["metric"]!.GetValue<int>()), (index.Dimensions, index.Metric));
                expectedLines = entries.Select(e => $"{string.Join(' ', e!["vector"]!.AsArray().Select(v => v!.GetValue<double>()))} {e["id"]!.ToJsonString()}").Order(StringComparer.Ordinal);
                lines = db.ReadVectors(index.Root).Select(n => $"{string.Join(' ', n.Vector.Select(v => (double)v))} {Id(n.Page, n.Slot)}").Order(StringComparer.Ordinal);
                break;
            case 5:
                expectedLines = entries.Select(e => $"{string.Join(' ', e!["box"]!.AsArray().Select(v => v!.GetValue<double>()))} {e["id"]!.ToJsonString()}").Order(StringComparer.Ordinal);
                lines = db.ReadSpatial(index.Root).Select(n => $"{string.Join(' ', n.Box)} {Id(n.Page, n.Slot)}").Order(StringComparer.Ordinal);
                break;
            default:
                var (postings, documents, terms) = db.ReadFullText(index.Root);
                Assert.Equal((expected["documents"]!.GetValue<ulong>(), expected["terms"]!.GetValue<ulong>()), (documents, terms));
                expectedLines = entries.Select(e => $"{e!["term"]} {e["id"]!.ToJsonString()} {e["count"]} {e["length"]}").Order(StringComparer.Ordinal);
                lines = postings.Select(p => $"{p.Term} {Id(p.Page, p.Slot)} {p.Count} {p.Length}").Order(StringComparer.Ordinal);
                break;
        }
        Assert.Equal(expectedLines, lines);
    }

    private static void AssertSame(JsonNode expected, JsonNode actual)
    {
        if (!JsonNode.DeepEquals(expected, actual))
            Assert.Fail($"Expected {expected.ToJsonString()}\nbut read {actual.ToJsonString()}");
    }

    private static void CopyDirectory(string from, string to)
    {
        foreach (var directory in Directory.GetDirectories(from, "*", SearchOption.AllDirectories))
            Directory.CreateDirectory(Path.Combine(to, Path.GetRelativePath(from, directory)));
        foreach (var file in Directory.GetFiles(from, "*", SearchOption.AllDirectories))
            File.Copy(file, Path.Combine(to, Path.GetRelativePath(from, file)));
    }
}
