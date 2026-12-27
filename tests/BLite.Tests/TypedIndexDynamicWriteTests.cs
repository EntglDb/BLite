using BLite.Bson;
using BLite.Core;
using BLite.Core.Collections;
using BLite.Core.Indexing;
using BLite.Core.Query;
using BLite.Core.Query.Blql;
using BLite.Core.Storage;
using BLite.Shared;

namespace BLite.Tests;

/// <summary>
/// The schema-less API on a typed collection (#362). Its B-tree indexes hold the key of the property,
/// whose encoding depends on the .NET type, followed by the document id. The schema-less API wrote
/// its own keys into them, so typed queries missed documents and returned others by a value they no
/// longer had.
/// </summary>
public sealed class TypedIndexDynamicWriteTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"blite_typedidx_{Guid.NewGuid():N}");

    public TypedIndexDynamicWriteTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best-effort */ }
    }

    private string DbPath => Path.Combine(_dir, "db.blite");
    private string SourcePath => Path.Combine(_dir, "source.blite");

    // ── Every property type ──────────────────────────────────────────────────

    private static TiDoc Doc(int id, int seed, bool nulls = false) => new()
    {
        Id = id,
        Text = $"text {seed}",
        OptionalText = nulls ? null : $"optional {seed}",
        Number = -seed,
        OptionalNumber = nulls ? null : seed * 7,
        Big = 5_000_000_000L * seed,
        Real = seed + 0.25,
        Single = seed + 0.1f,
        Price = seed + 0.10m,
        OptionalPrice = nulls ? null : -seed - 0.5m,
        Flag = seed % 2 == 0,
        When = new DateTime(2020, 1, 1, 10, 30, 0, DateTimeKind.Utc).AddDays(seed),
        Moment = new DateTimeOffset(2021, 5, 5, 12, 0, 0, TimeSpan.FromHours(2)).AddHours(seed),
        Reference = new ObjectId(Enumerable.Range(seed, 12).Select(b => (byte)b).ToArray()),
        Token = new Guid(seed, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11),
        Blob = [(byte)seed, 0, 255],
        State = (TiState)(seed % 3 + 1),
        OptionalState = nulls ? null : TiState.Closed,
        Small = (byte)(seed + 100),
        Duration = TimeSpan.FromSeconds(seed * 1000.5),
        Day = new DateOnly(2022, 3, 1).AddDays(seed),
        Hour = new TimeOnly(1, 2, 3).AddMinutes(seed),
        Place = nulls ? null : new TiPlace { City = $"city {seed}", Floor = seed }
    };

    /// <summary>
    /// Asserts that every B-tree index of the collection holds the entries a rebuild would write, and
    /// returns their root pages, which tell whether an index was rebuilt meanwhile.
    /// </summary>
    private static async Task<Dictionary<string, uint>> AssertIndexesExactAsync<T>(DocumentDbContext db, DocumentCollection<int, T> collection) where T : class
    {
        var documents = await collection.FindAllAsync().ToListAsync();
        var roots = new Dictionary<string, uint>();
        foreach (var index in collection.IndexManager.GetAllIndexes())
        {
            using var transaction = db.BeginTransaction();
            var fresh = collection.IndexManager.CreateUnregistered(index.Definition);
            foreach (var document in documents)
                fresh.Insert(document, default, transaction);

            var expected = fresh.BTreeIndex!.Range(IndexKey.MinKey, IndexKey.MaxKey, IndexDirection.Forward, transaction.TransactionId)
                .Select(e => Convert.ToHexString(e.Key.Data)).ToList();
            var actual = index.BTreeIndex!.Range(IndexKey.MinKey, IndexKey.MaxKey).ToList();
            Assert.True(expected.SequenceEqual(actual.Select(e => Convert.ToHexString(e.Key.Data))), $"{index.Name} does not match its documents");
            Assert.Equal(actual.Count, actual.Select(e => e.Location).Distinct().Count());
            roots[index.Name] = index.RootPageId;
            await transaction.RollbackAsync();
        }
        return roots;
    }

    /// <summary>Marks the B-tree indexes as releases up to 5.4 did, without the type of their keys.</summary>
    private void MarkAsEarlierRelease(string collection)
    {
        using var storage = new StorageEngine(DbPath, PageFileConfig.Default);
        var metadata = storage.GetCollectionMetadata(collection)!;
        foreach (var index in metadata.Indexes) index.KeyFormat = IndexMetadata.CurrentKeyFormat;
        storage.SaveCollectionMetadata(metadata);
    }

    private async Task<Dictionary<int, BsonDocument>> StoredDocumentsAsync(params TiDoc[] documents)
    {
        using (var source = new TiSourceContext(SourcePath))
            await source.Docs.InsertBulkAsync(documents);

        using var engine = new BLiteEngine(SourcePath);
        var stored = new Dictionary<int, BsonDocument>();
        await foreach (var document in engine.GetOrCreateCollection("ti_docs", BsonIdType.Int32).FindAllAsync())
            stored[IdOf(document)] = document;
        return stored;
    }

    /// <summary>
    /// Copies a document of another database field by field: the field names have other numbers there.
    /// </summary>
    private static BsonDocument Copy(DynamicCollection target, BsonDocument document, params string[] except)
    {
        var fields = document.EnumerateFields().Where(f => !except.Contains(f.Name)).ToList();
        return target.CreateDocument(fields.Select(f => f.Name).ToArray(), b =>
        {
            foreach (var (name, value) in fields) b.Add(name, value);
        });
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)] // the type of the keys is deduced from the entries
    public async Task Writes_KeepTheIndexesOfEveryType(bool earlierRelease)
    {
        var source = await StoredDocumentsAsync(
            Doc(1, 11), Doc(3, 13) is var longer && (longer.Text = new string('x', 300)) != null ? longer : longer,
            Doc(4, 14), Doc(5, 15, nulls: true), Doc(6, 1), Doc(7, 17, nulls: true));

        Dictionary<string, uint> before;
        using (var db = new TiContext(DbPath))
        {
            await db.Docs.InsertBulkAsync([Doc(1, 1), Doc(2, 2), Doc(3, 3), Doc(7, 7)]);
            before = await AssertIndexesExactAsync(db, db.Docs);
        }
        if (earlierRelease) MarkAsEarlierRelease("ti_docs");

        using (var engine = new BLiteEngine(DbPath))
        {
            var docs = engine.GetOrCreateCollection("ti_docs", BsonIdType.Int32);
            Assert.True(await docs.UpdateAsync((BsonId)1, Copy(docs, source[1])));
            Assert.True(await docs.UpdateAsync((BsonId)3, Copy(docs, source[3])));   // moves to another slot
            Assert.True(await docs.UpdateAsync((BsonId)7, Copy(docs, source[7])));   // values become null
            Assert.True(await docs.DeleteAsync((BsonId)2));
            await docs.InsertAsync(Copy(docs, source[4]));
            await docs.InsertAsync(Copy(docs, source[5]));
            await docs.InsertAsync(Copy(docs, source[6]));                   // shares old values of 1
        }

        using (var db = new TiContext(DbPath))
        {
            var after = await AssertIndexesExactAsync(db, db.Docs);
            Assert.Equal(before, after); // right as written, not repaired on open
            Assert.Equal([6], (await db.Docs.AsQueryable().Where(d => d.Number == -1).ToListAsync()).Select(d => d.Id));
            Assert.Equal([1], (await db.Docs.AsQueryable().Where(d => d.Number == -11).ToListAsync()).Select(d => d.Id));
            Assert.Equal([4], (await db.Docs.AsQueryable().Where(d => d.Price == 14.10m).ToListAsync()).Select(d => d.Id));
            Assert.Empty(await db.Docs.AsQueryable().Where(d => d.Text == "text 2").ToListAsync());
        }
    }

    [Fact]
    public async Task Insert_IntoAnEmptyCollection_UsesTheRecordedTypes()
    {
        var source = await StoredDocumentsAsync(Doc(4, 14), Doc(5, 15, nulls: true));
        using (new TiContext(DbPath)) { }

        using (var engine = new BLiteEngine(DbPath))
        {
            var docs = engine.GetOrCreateCollection("ti_docs", BsonIdType.Int32);
            await docs.InsertAsync(Copy(docs, source[4]));
            await docs.InsertAsync(Copy(docs, source[5]));
        }

        using var db = new TiContext(DbPath);
        await AssertIndexesExactAsync(db, db.Docs);
        Assert.All(db.Docs.IndexManager.GetAllIndexes(), index => Assert.False(index.NeedsEntryCheck || index.NeedsKeyFormatMigration));
    }

    [Fact]
    public async Task Insert_IntoAnEmptyIndexOfAnEarlierRelease_IsRefused()
    {
        var source = await StoredDocumentsAsync(Doc(4, 14));
        using (new TiContext(DbPath)) { }
        MarkAsEarlierRelease("ti_docs");

        using (var engine = new BLiteEngine(DbPath))
        {
            var docs = engine.GetOrCreateCollection("ti_docs", BsonIdType.Int32);
            var error = await Assert.ThrowsAsync<BLiteValidationException>(async () => await docs.InsertAsync(Copy(docs, source[4])));
            Assert.Contains("BLite 5.5", error.Message);
            Assert.Equal(0, await docs.CountAsync());
        }
    }

    [Fact]
    public async Task DeletedDocuments_CanBePutBackIntoAnEmptiedIndexOfAnEarlierRelease()
    {
        using (var db = new TiContext(DbPath))
            await db.Docs.InsertBulkAsync([Doc(1, 1), Doc(2, 2), Doc(3, 3, nulls: true)]);
        MarkAsEarlierRelease("ti_docs");

        List<BsonDocument> deleted = [];
        IReadOnlyDictionary<string, TypedKeyKind>? kinds;
        using (var engine = new BLiteEngine(DbPath))
        {
            var docs = engine.GetOrCreateCollection("ti_docs", BsonIdType.Int32);
            kinds = docs.GetTypedKeyKinds();
            Assert.NotNull(kinds);
            await foreach (var document in docs.FindAllAsync()) deleted.Add(document);
            foreach (var document in deleted) Assert.True(await docs.DeleteAsync((BsonId)IdOf(document)));
        }

        using (var engine = new BLiteEngine(DbPath))
        {
            var docs = engine.GetOrCreateCollection("ti_docs", BsonIdType.Int32);
            Assert.Null(docs.GetTypedKeyKinds());
            docs.AssumeTypedKeyKinds(kinds);
            foreach (var document in deleted) await docs.InsertAsync(Copy(docs, document));
        }

        using (var db = new TiContext(DbPath)) await AssertIndexesExactAsync(db, db.Docs);
    }

    [Fact]
    public async Task MissingField_IsIndexedAsTheMapperReadsIt()
    {
        var source = await StoredDocumentsAsync(Doc(4, 14));
        string[] missing = ["text", "number", "optionalnumber", "big", "real", "single", "price", "flag", "when", "moment",
                            "reference", "token", "state", "optionalstate", "small", "duration", "day", "hour"];
        using (var db = new TiContext(DbPath)) await db.Docs.InsertAsync(Doc(1, 1));

        using (var engine = new BLiteEngine(DbPath))
        {
            var docs = engine.GetOrCreateCollection("ti_docs", BsonIdType.Int32);
            await docs.InsertAsync(Copy(docs, source[4], missing));
        }

        using (var db = new TiContext(DbPath))
        {
            await AssertIndexesExactAsync(db, db.Docs);
            Assert.Equal([4], (await db.Docs.AsQueryable().Where(d => d.Number == 0).ToListAsync()).Select(d => d.Id));
        }
    }

    // ── Reads through the schema-less API ────────────────────────────────────

    private async Task SeedAccountsAsync()
    {
        using var db = new TiAccountContext(DbPath);
        await db.Accounts.InsertBulkAsync(Enumerable.Range(1, 5)
            .Select(i => new TiAccount { Id = i, Email = $"user{i}@example.org", Age = i * 10, Nick = $"nick{i}", Notes = "note" }).ToList());
    }

    private static List<int> Ids(IEnumerable<BsonDocument> documents) => documents.Select(IdOf).ToList();

    private static int IdOf(BsonDocument document) => document.TryGetId(out var id) ? id.AsInt32() : 0;

    private static BsonDocument Account(DynamicCollection accounts, int id, string email, BsonValue age, string nick = "nick", string notes = "note")
        => accounts.CreateDocument(["_id", "email", "age", "nick_name", "notes"], b =>
            b.AddId((BsonId)id).AddString("email", email).Add("age", age).AddString("nick_name", nick).AddString("notes", notes));

    [Fact]
    public async Task Queries_FindTheDocumentsOfATypedCollection()
    {
        await SeedAccountsAsync();
        using var engine = new BLiteEngine(DbPath);
        var accounts = engine.GetOrCreateCollection("ti_accounts", BsonIdType.Int32);
        var index = accounts.GetIndexDescriptors().Single(i => i.FieldPath == "age").Name;

        Assert.Equal([3], Ids(await accounts.Query(BlqlFilter.Eq("age", 30)).AsAsyncEnumerable().ToListAsync()));
        Assert.Equal([4, 5], Ids(await accounts.Query(BlqlFilter.Gt("age", 30.5)).OrderBy("age").AsAsyncEnumerable().ToListAsync()));
        Assert.Equal([5, 4, 3, 2, 1], Ids(await accounts.Query().OrderByDescending("age").AsAsyncEnumerable().ToListAsync()));
        Assert.Equal([2, 3], Ids(await accounts.QueryIndexAsync(index, 20, 30L).ToListAsync()));
        Assert.Equal([5, 4], Ids(await accounts.QueryIndexAsync(index, 40.0, null, ascending: false).ToListAsync()));
        Assert.Equal([1, 2, 3, 4, 5], Ids(await accounts.QueryIndexAsync(index, null, null).ToListAsync()));
    }

    // ── Rejected writes ──────────────────────────────────────────────────────

    [Fact]
    public async Task UniqueIndex_IsEnforced()
    {
        await SeedAccountsAsync();
        using (var engine = new BLiteEngine(DbPath))
        {
            var accounts = engine.GetOrCreateCollection("ti_accounts", BsonIdType.Int32);
            await Assert.ThrowsAsync<BLiteValidationException>(async () => await accounts.InsertAsync(Account(accounts, 9, "user2@example.org", 1)));
            await Assert.ThrowsAsync<BLiteValidationException>(async () => await accounts.UpdateAsync((BsonId)1, Account(accounts, 1, "user2@example.org", 1)));
            await accounts.InsertAsync(Account(accounts, 9, "user2@example.or", 1));    // the start of another value
            Assert.True(await accounts.UpdateAsync((BsonId)2, Account(accounts, 2, "user2@example.org", 21)));
        }

        using var db = new TiAccountContext(DbPath);
        await AssertIndexesExactAsync(db, db.Accounts);
        Assert.Equal(6, await db.Accounts.CountAsync());
    }

    [Fact]
    public async Task ValueThePropertyCannotHold_IsRefused_AndANumberIsConvertedAsTheMapperDoes()
    {
        await SeedAccountsAsync();
        using (var engine = new BLiteEngine(DbPath))
        {
            var accounts = engine.GetOrCreateCollection("ti_accounts", BsonIdType.Int32);
            await Assert.ThrowsAsync<BLiteValidationException>(async () => await accounts.InsertAsync(Account(accounts, 8, "a", "thirty")));
            await accounts.InsertAsync(Account(accounts, 9, "b", 35L));
            await accounts.InsertAsync(Account(accounts, 10, "c", 36.0));
        }

        using var db = new TiAccountContext(DbPath);
        await AssertIndexesExactAsync(db, db.Accounts);
        Assert.Equal([9, 10], (await db.Accounts.AsQueryable().Where(a => a.Age > 34 && a.Age < 37).ToListAsync()).Select(a => a.Id).Order());
    }

    [Fact]
    public async Task KeysThatCannotBeDerived_OnlyWritesThatKeepThemAreAccepted()
    {
        using (var db = new TiRenamedContext(DbPath))
            await db.Accounts.InsertBulkAsync(Enumerable.Range(1, 3).Select(i => new TiAccount { Id = i, Nick = $"nick{i}" }).ToList());

        using (var engine = new BLiteEngine(DbPath))
        {
            var accounts = engine.GetOrCreateCollection("ti_accounts", BsonIdType.Int32);
            await Assert.ThrowsAsync<BLiteValidationException>(async () => await accounts.InsertAsync(Account(accounts, 9, "a", 1)));
            await Assert.ThrowsAsync<BLiteValidationException>(async () => await accounts.UpdateAsync((BsonId)1, Account(accounts, 1, "a", 1)));
            Assert.True(await accounts.DeleteAsync((BsonId)2));
            Assert.Equal(2, await accounts.CountAsync());
        }

        using (var db = new TiRenamedContext(DbPath))
        {
            await AssertIndexesExactAsync(db, db.Accounts);
            Assert.Empty(await db.Accounts.AsQueryable().Where(a => a.Nick == "nick2").ToListAsync());
            Assert.Single(await db.Accounts.AsQueryable().Where(a => a.Nick == "nick3").ToListAsync());
        }
    }

    [Fact]
    public async Task CompoundIndex_KeepsItsPaths_AndFollowsADocumentWhoseFieldsDoNotChange()
    {
        const string name = "by_age_and_email";
        await SeedAccountsAsync();
        using (var db = new TiAccountContext(DbPath))
            await db.Accounts.CreateIndexAsync(a => new { a.Age, a.Email }, name);

        var longNotes = new string('n', 500);
        using (var engine = new BLiteEngine(DbPath))
        {
            var accounts = engine.GetOrCreateCollection("ti_accounts", BsonIdType.Int32);
            Assert.True(await accounts.UpdateAsync((BsonId)1, Account(accounts, 1, "user1@example.org", 10, notes: longNotes)));
            await Assert.ThrowsAsync<BLiteValidationException>(async () => await accounts.UpdateAsync((BsonId)1, Account(accounts, 1, "user1@example.org", 11)));
            await accounts.CreateIndexAsync("notes"); // rewrites the metadata of every index

            var stored = engine.Storage.GetCollectionMetadata("ti_accounts")!.Indexes.Single(i => i.Name == name);
            Assert.Equal(["Age", "Email"], stored.PropertyPaths);

            var tree = new BTreeIndex(engine.Storage, IndexOptions.CreateBTree(stored.PropertyPaths), stored.RootPageId);
            var locations = tree.Range(IndexKey.MinKey, IndexKey.MaxKey).Select(e => e.Location).ToHashSet();
            var ageIndex = engine.Storage.GetCollectionMetadata("ti_accounts")!.Indexes.Single(i => i.PropertyPaths is ["Age"]);
            var byAge = new BTreeIndex(engine.Storage, IndexOptions.CreateBTree("Age"), ageIndex.RootPageId);
            Assert.True(locations.SetEquals(byAge.Range(IndexKey.MinKey, IndexKey.MaxKey).Select(e => e.Location)));
        }
    }

    // ── Indexes the schema-less API creates or rebuilds ──────────────────────

    [Fact]
    public async Task IndexCreatedByTheSchemalessApi_IsRebuiltWhenTheTypedCollectionOpens()
    {
        await SeedAccountsAsync();
        using (var engine = new BLiteEngine(DbPath))
            await engine.GetOrCreateCollection("ti_accounts", BsonIdType.Int32).CreateIndexAsync("notes", "by_notes");

        using var db = new TiAccountContext(DbPath);
        await AssertIndexesExactAsync(db, db.Accounts);
        var index = db.Accounts.IndexManager.GetIndex("by_notes")!;
        Assert.Equal(TypedIndexKey.FormatOf(TypedKeyKind.String), index.KeyFormat);
        Assert.Equal(5, (await db.Accounts.AsQueryable().Where(a => a.Notes == "note").ToListAsync()).Count);
    }

    [Fact]
    public async Task VacuumWithRebuild_KeepsTypedKeys()
    {
        await SeedAccountsAsync();
        using (var engine = new BLiteEngine(DbPath))
            await engine.GetOrCreateCollection("ti_accounts", BsonIdType.Int32).VacuumAsync(new VacuumOptions { RebuildIndexes = true });

        using (var engine = new BLiteEngine(DbPath))
            Assert.All(engine.Storage.GetCollectionMetadata("ti_accounts")!.Indexes, i => Assert.True(i.KeyFormat >= IndexMetadata.CheckedTypedKeyFormat));

        using var db = new TiAccountContext(DbPath);
        await AssertIndexesExactAsync(db, db.Accounts);
    }

    // ── Repair of what releases up to 5.4 wrote ──────────────────────────────

    public enum Damage { None, EntryWithoutId, MissingEntry, EntryOfADeletedDocument, TwoEntries }

    [Theory]
    [InlineData(Damage.None)]
    [InlineData(Damage.EntryWithoutId)]
    [InlineData(Damage.MissingEntry)]
    [InlineData(Damage.EntryOfADeletedDocument)]
    [InlineData(Damage.TwoEntries)]
    public async Task IndexesOfAnEarlierRelease_AreCheckedOnce_AndRebuiltIfDamaged(Damage damage)
    {
        await SeedAccountsAsync();
        Dictionary<string, uint> before;
        using (var db = new TiAccountContext(DbPath))
        {
            before = await AssertIndexesExactAsync(db, db.Accounts);
            var tree = db.Accounts.IndexManager.GetAllIndexes().Single(i => i.PropertyPaths is ["Age"]).BTreeIndex!;
            var entry = tree.Range(IndexKey.MinKey, IndexKey.MaxKey).Single(e => e.Key.Data[4] == 30);
            using var transaction = db.BeginTransaction();
            var txn = transaction.TransactionId;
            switch (damage)
            {
                case Damage.EntryWithoutId:
                    Assert.True(tree.Delete(entry.Key, entry.Location, txn));
                    tree.Insert(new IndexKey(30.0), entry.Location, txn);
                    break;
                case Damage.MissingEntry:
                    Assert.True(tree.Delete(entry.Key, entry.Location, txn));
                    break;
                case Damage.EntryOfADeletedDocument:
                    tree.Insert(TypedIndexKey.Compose(new IndexKey(30), new IndexKey(77)), new DocumentLocation(entry.Location.PageId, 77), txn);
                    break;
                case Damage.TwoEntries:
                    tree.Insert(TypedIndexKey.Compose(new IndexKey(31), new IndexKey(3)), entry.Location, txn);
                    break;
            }
            await transaction.CommitAsync();
        }
        MarkAsEarlierRelease("ti_accounts");

        Dictionary<string, uint> after;
        using (var db = new TiAccountContext(DbPath))
        {
            after = await AssertIndexesExactAsync(db, db.Accounts);
            Assert.Equal([3], (await db.Accounts.AsQueryable().Where(a => a.Age == 30).ToListAsync()).Select(a => a.Id));
        }
        if (damage == Damage.None) Assert.Equal(before, after);
        else Assert.All(before, index => Assert.NotEqual(index.Value, after[index.Key]));

        using (var db = new TiAccountContext(DbPath))
        {
            Assert.All(db.Accounts.IndexManager.GetAllIndexes(), index => Assert.False(index.NeedsEntryCheck));
            Assert.Equal(after, await AssertIndexesExactAsync(db, db.Accounts));
        }
    }

    [Fact]
    public async Task IndexWhosePropertyChangedType_IsRebuilt()
    {
        await SeedAccountsAsync();
        using (var db = new TiAccountContext(DbPath))
        {
            var index = db.Accounts.IndexManager.GetAllIndexes().Single(i => i.PropertyPaths is ["Age"]);
            db.Accounts.IndexManager.SetKeyFormat(index.Name, TypedIndexKey.FormatOf(TypedKeyKind.Int64));
        }

        using (var db = new TiAccountContext(DbPath))
        {
            var index = db.Accounts.IndexManager.GetAllIndexes().Single(i => i.PropertyPaths is ["Age"]);
            Assert.Equal(TypedIndexKey.FormatOf(TypedKeyKind.Int32), index.KeyFormat);
            await AssertIndexesExactAsync(db, db.Accounts);
        }
    }
}
