# ⚡ BLite
### High-Performance BSON Database Engine for .NET

[![NuGet](https://img.shields.io/nuget/v/BLite?label=nuget&color=red)](https://www.nuget.org/packages/BLite)
[![NuGet Downloads](https://img.shields.io/nuget/dt/BLite?label=downloads)](https://www.nuget.org/packages/BLite)
[![Buy Me a Coffee](https://img.shields.io/badge/sponsor-Buy%20Me%20a%20Coffee-ffdd00?logo=buy-me-a-coffee&logoColor=black)](https://buymeacoffee.com/lucafabbriu)
![Build Status](https://img.shields.io/badge/build-passing-brightgreen)
![License](https://img.shields.io/badge/license-MIT-blue)
![Platform](https://img.shields.io/badge/platform-.NET%2010%20%7C%20.NET%2011%20%7C%20netstandard2.1-purple)
![Status](https://img.shields.io/badge/status-stable-brightgreen)

**BLite** is an embedded, ACID-compliant, document-oriented database built from scratch for **maximum performance** and **zero allocation**. It leverages modern .NET features like `Span<T>`, `Memory<T>`, and Source Generators to eliminate runtime overhead.

> **Compatibility**: Targets **net10.0**, **net11.0** and **netstandard2.1** — works with .NET 5+, Unity, Xamarin, MAUI, and any netstandard2.1-compatible runtime.

> [!NOTE]
> **New in 5.5**: a [VS Code extension](#️-tools) to browse and edit databases, BLQL on fields inside other documents, working [compound indexes](#-compound-indexes-typed-collections), and `sbyte`, `short`, `ushort`, `uint` and `ulong` properties.
>
> **Upgrading from 5.4 or earlier**: 5.5 fixes defects that lost key-value entries and left indexes wrong, and repairs existing databases when it first opens them. Do not go back to 5.4 on a database with compound indexes. Read the upgrade notes in the [changelog](https://github.com/EntglDb/BLite/blob/main/CHANGELOG.md).
>
> **Upgrading from 3.x**: since 4.0 every data method is async-only (`InsertAsync`, `FindByIdAsync`, `SaveChangesAsync`, …).

---

## 🚀 Why BLite?

Most embedded databases for .NET are either wrappers around C libraries (SQLite, RocksDB) or legacy C# codebases burdened by heavy GC pressure.

**BLite is different:**
- **Zero Allocation**: I/O and interaction paths use `Span<byte>` and `stackalloc`. No heap allocations for reads/writes.
- **Type-Safe**: No reflection. All serialization code is generated at compile-time.
- **Developer Experience**: Full LINQ provider (`IQueryable`) that feels like Entity Framework but runs on bare metal.
- **Reliable**: ACID transactions with Write-Ahead Logging (WAL). Concurrent transactions never overwrite each other's commits: the first to commit wins.

---

## ✨ Key Features

### 🚄 Zero-Allocation Architecture
- **Span-based I/O**: The entire pipeline, from disk to user objects, utilizes `Span<T>` to avoid copying memory.
- **Memory-Mapped Files**: OS-level paging and caching for blazing fast access.

### 🧠 Powerful Query Engine (LINQ)
Write queries naturally using LINQ. The engine automatically translates them to optimized B-Tree lookups.

```csharp
// Automatic Index Usage
var users = collection.AsQueryable()
    .Where(x => x.Age > 25 && x.Name.StartsWith("A"))
    .OrderBy(x => x.Age)
    .Take(10)
    .AsEnumerable(); // Executed efficiently on the engine
```

- **Optimized**: Uses B-Tree indexes for `=`, `>`, `<`, `Between`, and `StartsWith`.
- **Hybrid Execution**: Combines storage-level optimization with in-memory LINQ to Objects.
- **Advanced Features**: Full support for `GroupBy`, `Join`, `Select` (including anonymous types), and Aggregations (`Count`, `Sum`, `Min`, `Max`, `Average`).
- **Ties**: documents with equal sort keys come back in no defined order, which can differ between a query served by an index and one sorted in memory. Add a tie-breaker such as `.ThenBy(x => x.Id)` when the order of ties matters.

### 🔍 Advanced Indexing
- **B-Tree Indexes**: Logarithmic time complexity for lookups.
- **Compound Indexes**: One index, unique if you want, over several properties of a typed collection.
- **Nested Property Indexes**: Index on embedded sub-object fields using lambda expressions (`x => x.Address.City`) for typed collections, or dot-notation strings (`"address.city"`) for schema-less collections. Intermediate null values are safely skipped.
- **Vector Search (HNSW)**: Fast similarity search for AI embeddings using Hierarchical Navigable Small World algorithm.
- **Full-Text Search (BM25)**: Inverted index on string properties, with accent- and case-insensitive matching and BM25-ranked results.

#### 🏷️ Secondary Indexes on Nested Properties (Typed Collections)

Configure secondary indexes on embedded sub-object properties using a standard lambda path in `OnModelCreating`:

```csharp
protected override void OnModelCreating(ModelBuilder modelBuilder)
{
    // Index on a top-level property
    modelBuilder.Entity<Customer>()
        .HasIndex(x => x.Email);

    // Index on a nested property — dot-notation path is inferred automatically
    modelBuilder.Entity<Customer>()
        .HasIndex(x => x.Address.City);

    // Deeper nesting is supported too
    modelBuilder.Entity<Order>()
        .HasIndex(x => x.Shipping.Address.PostalCode);
}

// The index is then used automatically by the LINQ engine
var italianCustomers = db.Customers.AsQueryable()
    .Where(c => c.Address.City == "Milan")
    .ToList(); // → B-Tree index hit on "address.city"
```

> **Note**: If an intermediate property is `null` (e.g. `Address` is `null`) the record is simply skipped by the indexer — no exception is thrown.

#### 🔗 Compound Indexes (Typed Collections)

Select several properties with an anonymous type. A unique compound index refuses a second document with the same combination of values, nulls included:

```csharp
await db.Bookings.CreateIndexAsync(b => new { b.Room, b.Day }, "room_day", unique: true);

// Read a range: each bound has a value for every property
await foreach (var b in db.Bookings.QueryIndexAsync("room_day",
    new { Room = 7, Day = 1 },
    new { Room = 7, Day = 31 })) { ... }
```

LINQ queries do not use compound indexes yet: add an index on a single property for those. The selector can contain only properties; anything else throws an `ArgumentException`. Before 5.5 these indexes did not work, and 5.5 rebuilds them on the first open.

### 🔎 BLQL — BLite Query Language
MQL-inspired query language for schema-less (`DynamicCollection`) scenarios. Filter, sort, project, and page `BsonDocument` results using either a fluent C# API or JSON strings — no compile-time types required.

```csharp
// JSON string entry-point (MQL-style)
var docs = col.Query("""{ "status": "active", "age": { "$gt": 18 } }""")
    .Sort("""{ "name": 1 }""")
    .Skip(0).Take(20)
    .ToList();

// Fluent C# API
var docs = col.Query()
    .Filter(BlqlFilter.And(
        BlqlFilter.Eq("status", "active"),
        BlqlFilter.Gt("age", 18)))
    .OrderBy("name")
    .Project(BlqlProjection.Include("name", "email"))
    .ToList();
```

- **Nested fields** *(v5.5.0)*: a path such as `"address.city"` in filters and sorts, using a B-tree index on the same path.
- **Comparison**: `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$nin`, `$exists`, `$type`, `$regex`.
- **String**: `$startsWith`, `$endsWith`, `$contains` — ordinal comparison, no regex interpretation.
- **Array**: `$elemMatch` (scalar and document arrays), `$size`, `$all`.
- **Arithmetic**: `$mod` — modulo check with zero-divisor protection at parse time.
- **Logical**: `$and`, `$or`, `$nor`, `$not` (top-level) and `$not` (field-level condition negation). Implicit AND for multiple top-level fields.
- **Geospatial**: `$geoWithin` (bounding box) and `$geoNear` (Haversine radius in km).
- **Vector**: `$nearVector` — the k nearest documents from the field's HNSW vector index, nearest first.
- **Security-hardened**: Unknown `$` operators throw `FormatException`. Every operator validates its JSON type. `$mod` divisor=0 rejected at parse time. ReDoS protected via `NonBacktracking`. 252 dedicated security tests.

### 🤖 AI-Ready Vector Search
BLite natively supports vector embeddings and fast similarity search.

```csharp
// 1. Configure vector index on float[] property
modelBuilder.Entity<VectorItem>()
    .HasVectorIndex(x => x.Embedding, dimensions: 1536, metric: VectorMetric.Cosine);

// 2. Perform fast similarity search
var results = db.Items.AsQueryable()
    .VectorSearch(x => x.Embedding, queryVector, k: 5)
    .ToList();
```

> **v3.6.2 HNSW correctness**: the HNSW implementation received a full correctness pass — `AllocateNode` overflow, neighbor link integrity (`LinkPageChain`), `SelectNeighbors` heuristic (keep closest, not farthest), random level distribution (`mL = 1/ln(M)`), and persistence across database close/reopen are all fixed.

#### 🛠️ Vector Source Configuration (RAG Optimization)
For sophisticated RAG (Retrieval-Augmented Generation) scenarios, BLite allows you to define a **Vector Source Configuration** directly on the collection metadata. This configuration specifies which BSON fields should be used to build the input text for your embedding model.

```csharp
// Define which fields to include in the normalized text for embedding
var config = new VectorSourceConfig()
    .Add("title",   weight: 2.0)   // Boost important fields
    .Add("content", weight: 1.0)
    .Add("tags",    weight: 0.5);

// Set it on a collection
engine.SetVectorSource("documents", config);

// Use TextNormalizer to build the text from any BsonDocument
string text = TextNormalizer.BuildEmbeddingText(doc, config);
// -> "TITLE [Boost: 2.0] ... CONTENT ... TAGS [Boost: 0.5] ..."
```

### 🌍 High-Performance Geospatial Indexing
BLite features a built-in R-Tree implementation for lightning-fast proximity and bounding box searches.

- **Zero-Allocation**: Uses coordinate tuples `(double, double)` and `Span`-based BSON arrays.
- **LINQ Integrated**: Search naturally using `.Near()` and `.Within()`.

```csharp
// 1. Configure spatial index (uses R-Tree internally)
modelBuilder.Entity<Store>()
    .HasSpatialIndex(x => x.Location);

// 2. Proximity Search (Find stores within 5km)
var stores = db.Stores.AsQueryable()
    .Where(s => s.Location.Near((45.4642, 9.1899), 5.0))
    .ToList();

// 3. Bounding Box Search
var area = db.Stores.AsQueryable()
    .Where(s => s.Location.Within((45.0, 9.0), (46.0, 10.0)))
    .ToList();
```

### 🔤 Full-Text Search *(v5.3.0)*
BLite can index string properties for full-text search: an inverted index that finds the documents containing every term of a query and ranks them with BM25.

- **Accent- and Case-Insensitive**: text and queries are lowercased, accents are removed, and anything that is not a letter or digit separates terms, so `"Café, au lait!"` matches `"cafe LAIT"`.
- **LINQ Integrated**: filter with `.FullTextMatch()`, or rank with `FullTextSearchAsync`.

```csharp
// 1. Configure a full-text index on a string property (default name: "idx_fts_Body")
modelBuilder.Entity<Article>()
    .HasFullTextIndex(x => x.Body);

// 2. Filter: articles whose Body contains every term
var hits = db.Articles.AsQueryable()
    .Where(a => a.Body.FullTextMatch("quick fox"))
    .ToList();

// 3. Ranked search: the 10 best matches, best first, each with its BM25 score
await foreach (var hit in db.Articles.FullTextSearchAsync("idx_fts_Body", "quick fox", k: 10))
    Console.WriteLine($"{hit.Score:F2} {hit.Document.Title}");

// matchAllTerms: false also returns documents that contain only some of the terms
var anyTerm = db.Articles.FullTextSearchAsync("idx_fts_Body", "quick fox", k: 10, matchAllTerms: false);
```

An index can also be added at runtime with `CreateFullTextIndexAsync(x => x.Body)`; either way it is filled from the documents already in the collection. On a schema-less `DynamicCollection`, index a field by name (dot-notation for nested fields) and search it the same way:

```csharp
var notes = engine.GetOrCreateCollection("notes");
await notes.CreateFullTextIndexAsync("text");   // default name: "idx_fts_text"

await foreach (var hit in notes.FullTextSearchAsync("idx_fts_text", "quick fox", k: 10))
    if (hit.Document.TryGetString("title", out var title))
        Console.WriteLine($"{hit.Score:F2} {title}");
```

> **Ranking and limitations**: only `FullTextSearchAsync` ranks results (BM25 with k1 = 1.2, b = 0.75); its scores compare only within one search. `FullTextMatch` can use the index at the top level of a `Where` or under `&&`; under `||` or `!`, or without an index, it is evaluated per document with the same rules. Terms match whole: there is no stemming, phrase, prefix or fuzzy matching, and scripts written without spaces (Chinese, Japanese) are not split into words. BLQL has no full-text operator. Each write touches one index page per distinct term, so insert in batches where possible. Do not open a database that has a full-text index for writing with BLite < 5.3.

### 🆔 Custom ID Converters (ValueObjects)
Native support for custom primary key types using `ValueConverter<TModel, TProvider>`. Configure them easily via the Fluent API.

```csharp
// 1. Define your ValueObject and Converter
public record OrderId(string Value);
public class OrderIdConverter : ValueConverter<OrderId, string> { ... }

// 2. Configure in OnModelCreating
modelBuilder.Entity<Order>()
    .Property(x => x.Id)
    .HasConversion<OrderIdConverter>();

// 3. Use it naturally
var order = await collection.FindByIdAsync(new OrderId("ORD-123"));
```

### 🔒 Encryption at Rest *(v5.0.0)*
Transparent **AES-256-GCM** page-level encryption. Pages are encrypted before writing to disk and decrypted after reading — the rest of the engine (LINQ, CDC, WAL, transactions) works unchanged.

**Required namespace**: `using BLite.Core.Encryption;`

#### Simple passphrase mode (recommended)
Pass a passphrase string to `CryptoOptions`. BLite automatically generates a unique random salt per file, derives the AES-256 key via PBKDF2-SHA256 (600 000 iterations), and stores the salt in the 64-byte encrypted file header — no separate salt file needed.

```csharp
using BLite.Core;
using BLite.Core.Encryption;

// Create or open an encrypted single-file database
var crypto = new CryptoOptions("my-secret-passphrase");
using var engine = new BLiteEngine("secure.blite", crypto);
var col = engine.GetOrCreateCollection("users");
```

#### Using DocumentDbContext with encryption
```csharp
using BLite.Core;
using BLite.Core.Encryption;

public partial class AppDbContext : DocumentDbContext
{
    public DocumentCollection<int, User> Users { get; set; } = null!;

    // Encrypted single-file database
    public AppDbContext(string path, CryptoOptions crypto)
        : base(path, crypto)
    { }
}

// Create or open the encrypted database
var crypto = new CryptoOptions("my-secret-passphrase");
await using var db = new AppDbContext("secure.blite", crypto);
```

#### Advanced: manage salt externally, derive key manually
For scenarios where you need to control the salt lifecycle (e.g. storing it separately from the database file):

```csharp
using BLite.Core;
using BLite.Core.Encryption;

// One-time setup: generate a salt and persist it
byte[] salt = CryptoOptions.GenerateSalt(); // returns byte[32]
File.WriteAllBytes("secure.salt", salt);

// Subsequent opens: read the salt, derive the key, open the database
byte[] storedSalt = File.ReadAllBytes("secure.salt");
byte[] key        = CryptoOptions.DeriveKey("my-passphrase", storedSalt); // PBKDF2-SHA256, 32 bytes
using var engine = new BLiteEngine("secure.blite", CryptoOptions.FromMasterKey(key));
```

#### Master-key mode (KMS / HSM friendly)
Supply a pre-existing 32-byte key (e.g. from Azure Key Vault or AWS KMS). BLite uses HKDF-SHA256 to derive a unique subkey per physical file in multi-file mode.

```csharp
byte[] masterKey = await myKeyVault.GetKeyAsync("blite-prod");
using var db = new AppDbContext("users.db", CryptoOptions.FromMasterKey(masterKey));
```

#### Migration and key rotation
BLite has no API yet to encrypt an existing plaintext database, decrypt an encrypted one, or rotate the key of an open database. The `CryptoOptions` you pass when a database is created apply for the life of the file.

In multi-file mode, `EncryptionCoordinator` derives a **unique 256-bit HKDF-SHA256 subkey per file** — stealing one file does not expose the others. The default `NullCryptoProvider` is a transparent no-op with **zero overhead** for code that does not opt in.

### 🪵 Audit Trail & Performance Monitoring *(v5.0.0)*
Formal per-operation callbacks with timing, caller identity, and optional OpenTelemetry integration.

```csharp
db.ConfigureAudit(new BLiteAuditOptions
{
    Sink                   = new MyAuditSink(),         // IBLiteAuditSink impl
    EnableMetrics          = true,                      // populate db.AuditMetrics
    SlowOperationThreshold = TimeSpan.FromMilliseconds(50),
    EnableDiagnosticSource = true,                      // emit Activity spans (OTel)
});

// In-memory counters (~10–20 ns overhead, Interlocked)
BLiteMetrics m = db.AuditMetrics!;
Console.WriteLine($"Cache hit rate: {m.CacheHitRate:P1} | Avg query: {m.AvgQueryMs:F2} ms");

// OpenTelemetry — register the source once
services.AddOpenTelemetry().WithTracing(b => b.AddSource("BLite.Core"));
```

Implement `IBLiteAuditSink` with default no-op methods — override only the events you need (`OnInsert`, `OnQuery`, `OnCommit`, `OnSlowOperation`). Inject a custom `IAuditContextProvider` to attach caller identity to every event.

### 🛡️ GDPR Compliance Primitives *(v5.0.0)*
Annotate personal data at compile time; the Source Generator emits zero-reflection metadata.

```csharp
public class Customer
{
    public ObjectId Id { get; set; }

    [PersonalData]                                         // Art. 4(1)
    public string Email { get; set; } = "";

    [PersonalData(Sensitivity = DataSensitivity.Special)] // Art. 9
    public string? MedicalNotes { get; set; }

    [PersonalData(IsTimestamp = true)]
    public DateTime CreatedAt { get; set; }
}

// Art. 15/20 — subject export (JSON, CSV, or BSON)
var report = await db.ExportSubjectDataAsync(new SubjectQuery
{
    FieldName  = "email",
    FieldValue = BsonValue.FromString("alice@example.com"),
    Format     = SubjectExportFormat.Json,
});
await report.WriteToFileAsync("alice-export.json");

// Art. 30 — database inspection
DatabaseInspectionReport inspect = db.InspectDatabase();
// → IsEncrypted, IsAuditEnabled, per-collection PersonalDataFields, RetentionPolicy
```

CDC field masking (WP2): when `CapturePayload = true`, `[PersonalData]` fields are automatically masked before dispatch. Opt in to clear data with `RevealPersonalData = true`. Use `IncludeOnlyFields`/`ExcludeFields` for fine-grained control.

`GdprMode.Strict` (Art. 25): throws at engine-open time if encryption is absent, warns if no audit sink or retention policy is configured.

### ⏳ Generalized Retention Policy *(v5.0.0)*
Retention policies — previously only for `TimeSeries` — now apply to **any typed collection**:

```csharp
modelBuilder.Entity<Order>()
    .HasRetentionPolicy(
        timestampSelector: o => o.PlacedAt,
        maxAge:            TimeSpan.FromDays(7 * 365),
        triggers:          RetentionTrigger.OnInsert | RetentionTrigger.Scheduled);

modelBuilder.Entity<AuditLogEntry>()
    .HasRetentionPolicy(timestampSelector: e => e.CreatedAt, maxDocumentCount: 10_000);
```

### 🗑️ Secure Erase & VACUUM *(v5.0.0)*
Deleting a document zero-fills the bytes it occupied on its page, for GDPR Art. 17 (Right to Erasure). Like every write, the zeroed page reaches the database file at the next checkpoint; until then the file or the WAL can still hold the deleted bytes. `VacuumAsync` compacts the pages and, with `SecureErase` (the default), zero-fills all their free space:

```csharp
// Every collection of a schema-less engine
await engine.VacuumAsync(new VacuumOptions { SecureErase = true });
await engine.CheckpointAsync();   // write the zeroed pages into the database file

// One typed collection
await db.Customers.VacuumAsync(new VacuumOptions { SecureErase = true });
await db.CheckpointAsync();
```

Zero-filling covers the database file only, not the OS page cache, SSD wear-levelling or swap.

### 🔄 Multi-Process WAL *(v5.0.0)*
A `.wal-shm` sidecar enables **N-reader / 1-writer** access across OS processes (opt-in):

```csharp
var config = new PageFileConfig { AllowMultiProcessAccess = true };
using var db = new AppDbContext("shared.db", config); // open from multiple processes
```

Each transaction starts by replaying what other processes have committed since. If a commit in the same process is running, it waits up to `LockTimeout.ReadTimeoutMs` for it; after that it starts anyway and may not see those other commits until the next transaction. A checkpoint writes its pages under the cross-process writer lock, so commits in every process wait for those writes (not for the flush that follows).

Every process that opens the database must run a BLite version later than 5.2.3. Older versions don't track the WAL generation in the `.wal-shm`, so in a mixed deployment a process can still read, and checkpoint back over newer data, pages from a WAL another process has already checkpointed and truncated ([#197](https://github.com/EntglDb/BLite/issues/197)). Commit through `Transaction.CommitAsync` (group commit): the direct commit path `CommitTransactionAsync(ulong)` and two-phase commit (`PrepareTransactionAsync`, `MarkTransactionCommittedAsync`) throw `NotSupportedException` in multi-process mode ([#188](https://github.com/EntglDb/BLite/issues/188)).

### 📡 Change Data Capture (CDC)
Real-time event streaming for database changes with transactional consistency.

- **Zero-Allocation**: Events are only captured when watchers exist; no overhead when disabled.
- **Transactional**: Events fire only after successful commit, never on rollback.
- **Scalable**: Uses Channel-per-subscriber architecture to support thousands of concurrent listeners.

```csharp
// Watch for changes in a collection
using var subscription = db.People.Watch(capturePayload: true)
    .Subscribe(e => 
    {
        Console.WriteLine($"{e.Type}: {e.DocumentId}");
        if (e.Entity != null) 
            Console.WriteLine($"  Name: {e.Entity.Name}");
    });

// Perform operations - events fire after commit
await db.People.InsertAsync(new Person { Id = 1, Name = "Alice" });

// v3.6.0 — DynamicCollection.Watch() is also supported
using var dynSub = engine.GetOrCreateCollection("orders").Watch()
    .Subscribe(e => Console.WriteLine($"{e.Type}: {e.DocumentId}"));
```

### 🛡️ Transactions & ACID
- **Atomic**: Multi-document transactions.
- **Durable**: every commit goes through the Write-Ahead Log (WAL) before it is acknowledged; what it survives depends on the WAL sync mode (below).
- **Isolated**: Read committed: a transaction sees its own writes and what other transactions have committed. Two transactions that change the same page cannot both commit: the first one wins, the second one's `CommitAsync` throws `BLiteTransactionConflictException` and rolls it back, so run it again in a new transaction. A write made without a transaction (`InsertAsync(doc)`, `UpdateAsync`, `DeleteAsync`, …) commits on its own and, when a transaction committed one of its pages first, runs again by itself; it throws `BLiteTransactionConflictException` only after 10 rejected attempts. Retention retries the same way, and OnInsert retention, which runs after the insert has committed, never throws it to the insert's caller (the next insert applies the policy again). Index creation and `VacuumAsync` commit without retrying and can throw it too.
- **Thread-Safe**: Protected with `SemaphoreSlim` to prevent race conditions in concurrent scenarios.
- **Async-Only**: All CRUD operations on `DocumentCollection<TId, T>` and `DynamicCollection` are exclusively async/await — no blocking synchronous methods. Eliminates accidental blocking calls on thread-pool threads.
- **Implicit Transactions**: Use `SaveChangesAsync()` for automatic transaction management.

#### WAL sync mode *(v5.4.0)*

`PageFileConfig.WalSync` chooses when the WAL is synced to disk (fsync), and so what an acknowledged commit survives:

| Mode | A commit is acknowledged when | Process crash | Power loss or OS crash |
|------|-------------------------------|---------------|------------------------|
| `WalSyncMode.Normal` (default) | its WAL records are handed to the OS | every acknowledged commit survives | the most recent acknowledged commits can be lost; the database comes back in the state of an earlier commit |
| `WalSyncMode.EveryCommit` | its WAL records are synced to disk (once per group-commit batch) | every acknowledged commit survives | every acknowledged commit survives |

```csharp
var config = PageFileConfig.Default with { WalSync = WalSyncMode.EveryCommit };
using var db = new AppDbContext("orders.db", config);
```

`EveryCommit` makes each commit wait for the disk: from a fraction of a millisecond to tens of milliseconds per commit depending on the storage (on macOS, .NET syncs with `F_FULLFSYNC`). Concurrent commits share one sync per group-commit batch.

In both modes the WAL is synced before a page a commit freed is written to the database file, before a checkpoint copies pages to the database file, when the WAL is truncated, and when the database is closed cleanly. A power loss can therefore drop recent commits in `Normal` mode, but never keep the free of a page while losing the commit that freed it, so documents never come back pointing at freed or reused pages ([#260](https://github.com/EntglDb/BLite/issues/260)). The cost lands on checkpoints, not commits: each time the WAL passes 16 MB a checkpoint syncs a few times, and commits wait for one sync and the truncation while it finishes.

### ⏱️ Native TimeSeries
A dedicated `PageType.TimeSeries` — an append-only page format optimised for high-throughput time-ordered data. Introduced natively in **1.12**; the typed `DocumentDbContext` fluent API (`HasTimeSeries`) was added in **3.3.0**.

- **No background threads**: pruning fires transparently on insert (every 1 000 docs or 5 min).
- **Page-level granularity**: entire expired pages are freed in a single pass — O(freed pages), not O(all documents).
- **Transparent reads**: `FindAll()`, BLQL queries, and B-Tree lookups work unchanged.

```csharp
// Enable on any DynamicCollection
var sensors = engine.GetOrCreateCollection("sensors");
sensors.SetTimeSeries("timestamp", TimeSpan.FromDays(7));
await engine.CommitAsync();

// Insert as normal — routing to TS pages is automatic
var doc = sensors.CreateDocument(
    ["deviceId", "temperature", "timestamp"],
    b => b.AddString("deviceId", "sensor-42")
          .AddDouble("temperature", 23.5)
          .AddDateTime("timestamp", DateTime.UtcNow));
await sensors.InsertAsync(doc);

// Force prune immediately (useful in tests)
await sensors.ForcePruneAsync();
```

#### Typed API (`DocumentDbContext` — added in 3.3.0)

Configure a typed collection as TimeSeries in `OnModelCreating` using `HasTimeSeries`:

```csharp
protected override void OnModelCreating(ModelBuilder modelBuilder)
{
    modelBuilder.Entity<SensorReading>()
        .ToCollection("sensor_readings")
        .HasTimeSeries(r => r.Timestamp, retention: TimeSpan.FromDays(7));
}

// Insert as normal — routing to TS pages is automatic
await db.SensorReadings.InsertAsync(new SensorReading
{
    SensorId  = "sensor-42",
    Value     = 23.5,
    Timestamp = DateTime.UtcNow
});
await db.SaveChangesAsync();

// Force prune (useful in tests / maintenance)
await db.SensorReadings.ForcePruneAsync();
```

### 💾 Hot Backup
`BLiteEngine` backs up a live database without blocking readers. It uses a combination of the commit lock and WAL checkpointing to ensure the backup is a fully consistent, standalone database file.

```csharp
await engine.BackupAsync("backups/mydb-backup.blite", cancellationToken);
```

`DocumentDbContext` does not have this method.

### ⚡ Async Read Operations

All read paths have a true async counterpart — cancellation is propagated all the way down to OS-level `RandomAccess.ReadAsync` (IOCP on Windows).

```csharp
// FindById — async primary-key lookup via B-Tree
var order = await db.Orders.FindByIdAsync(id, ct);

// FindAll — async streaming (IAsyncEnumerable)
await foreach (var order in db.Orders.FindAllAsync(ct))
    Process(order);

// FindAsync — async predicate scan (IAsyncEnumerable)
await foreach (var order in db.Orders.FindAsync(o => o.Status == "shipped", ct))
    Process(order);

// LINQ — full async materialisation
var shipped = await db.Orders
    .AsQueryable()
    .Where(o => o.Status == "shipped")
    .ToListAsync(ct);

// Async aggregates
int count = await db.Orders.AsQueryable().CountAsync(ct);
bool any  = await db.Orders.AsQueryable().AnyAsync(o => o.Total > 500, ct);
bool all  = await db.Orders.AsQueryable().AllAsync(o => o.Currency == "EUR", ct);

// First/Single helpers
var first  = await db.Orders.AsQueryable().FirstOrDefaultAsync(o => o.Status == "pending", ct);
var single = await db.Orders.AsQueryable().SingleOrDefaultAsync(o => o.Id == id, ct);

// Materialise to array
var arr = await db.Orders.AsQueryable().ToArrayAsync(ct);

// SaveChanges is also async
await db.SaveChangesAsync(ct);
```

**Available async methods on `DocumentCollection<TId, T>` (all CRUD operations are async-only since v4.0.0):**

| Method | Description |
|:-------|:------------|
| `FindByIdAsync(id, ct)` | Primary-key lookup via B-Tree; returns `ValueTask<T?>` |
| `FindAllAsync(ct)` | Full collection streaming; returns `IAsyncEnumerable<T>` |
| `FindAsync(predicate, ct)` | Async predicate scan; returns `IAsyncEnumerable<T>` |
| `AsQueryable().ToListAsync(ct)` | LINQ pipeline materialized as `Task<List<T>>` |
| `AsQueryable().ToArrayAsync(ct)` | LINQ pipeline materialized as `Task<T[]>` |
| `AsQueryable().FirstOrDefaultAsync(ct)` | First match or `null` |
| `AsQueryable().SingleOrDefaultAsync(ct)` | Single match or `null`; throws on duplicates |
| `AsQueryable().CountAsync(ct)` | Element count |
| `AsQueryable().AnyAsync(predicate, ct)` | Short-circuits on first match |
| `AsQueryable().AllAsync(predicate, ct)` | Returns `false` on first non-match |

### 🔌 Intelligent Source Generation
- **Zero Reflection**: Mappers are generated at compile-time for zero overhead.
- **Nested Objects & Collections**: Full support for complex graphs, deep nesting, and ref struct handling.
- **Robust Serialization**: Correctly handles nested objects, collections, and complex type hierarchies.
- **Lowercase Policy**: BSON keys are automatically persisted as `lowercase` for consistency.
- **Custom Overrides**: Use `[BsonProperty]` or `[JsonPropertyName]` for manual field naming.

#### ✅ Supported Scenarios

The source generator handles a wide range of modern C# patterns:

| Feature | Support | Description |
| :--- | :---: | :--- |
| **Property Inheritance** | ✅ | Properties from base classes are automatically included in serialization |
| **Private Setters** | ✅ | Properties with `private set` are set without reflection on .NET 8+ (`[UnsafeAccessor]`), with reflection on `netstandard2.1` |
| **Init-Only Setters** | ✅ | Properties with `init` are set the same way |
| **Private Constructors** | ✅ | Deserialization works even without parameterless public constructor |
| **Integer Types** | ✅ | `int`, `long`, `byte`, enums and, since 5.5, `sbyte`, `short`, `ushort`, `uint`, `ulong`. An index on `byte` or on one of these five does not make queries faster |
| **Advanced Collections** | ✅ | `IEnumerable<T>`, `ICollection<T>`, `IList<T>`, `HashSet<T>`, and more |
| **Nullable Value Types** | ✅ | `ObjectId?`, `int?`, `DateTime?` are correctly serialized/deserialized |
| **Nullable Collections** | ✅ | `List<T>?`, `string?` with proper null handling |
| **Unlimited Nesting** | ✅ | Deeply nested object graphs with circular reference protection |
| **Self-Referencing** | ✅ | Entities can reference themselves (e.g., `Manager` property in `Employee`). Schema generation is recursion-safe — cycles are detected and terminated automatically |
| **N-N Relationships** | ✅ | Collections of ObjectIds for efficient document referencing |

#### ❌ Limitations & Design Choices

| Scenario | Status | Reason |
| :--- | :---: | :--- |
| **Computed Properties** | ⚠️ Excluded | Getter-only properties without backing fields are intentionally skipped (e.g., `FullName => $"{First} {Last}"`) |
| **Constructors** | ⚠️ Executed | Deserialization calls a constructor, parameterless or with parameters named like properties, so its logic and validation run on every read. If none fits, the build warns (`BLITE010`) and the object is created without one |

> **💡 Best Practice**: For relationships between entities, prefer **referencing** (storing ObjectIds) over **embedding** (full nested objects) to avoid data duplication and maintain consistency. See tests in `CircularReferenceTests.cs` for implementation patterns.

### 🏷️ Supported Attributes
BLite supports standard .NET Data Annotations for mapping and validation:

| Attribute | Category | Description |
| :--- | :--- | :--- |
| `[Table("name")]` | Mapping | Sets the collection name. Supports `Schema="s"` for `s.name` grouping. |
| `[Column("name")]` | Mapping | Maps property to a specific BSON field name. |
| `[Column(TypeName="...")]`| Mapping | Handles special types (e.g., `geopoint` for coordinate tuples). |
| `[Key]` | Identity | Explicitly marks the primary key (maps to `_id`). |
| `[NotMapped]` | Mapping | Excludes property from BSON serialization. |
| `[Required]` | Validation | Ensures string is not null/empty or nullable type is not null. |
| `[StringLength(max)]` | Validation | Validates string length (supports `MinimumLength`). |
| `[MaxLength(n)]` | Validation | Validates maximum string length. |
| `[MinLength(n)]` | Validation | Validates minimum string length. |
| `[Range(min, max)]` | Validation | Validates numeric values stay within the specified range. |

> [!IMPORTANT]
> Validation attributes (`[Required]`, `[Range]`, etc.) throw a `System.ComponentModel.DataAnnotations.ValidationException` during serialization if rules are violated.

### 🧩 `IDocumentCollection<TId, T>` Abstraction *(v3.5.0)*
Typed collections implement the `IDocumentCollection<TId, T>` interface — a clean contract covering async CRUD, bulk operations, and LINQ. This makes constructor injection and unit-test mocking straightforward without binding to the concrete `DocumentCollection` class.

```csharp
// Inject or mock via the interface
public class OrderService
{
    private readonly IDocumentCollection<ObjectId, Order> _orders;

    public OrderService(IDocumentCollection<ObjectId, Order> orders) 
        => _orders = orders;

    public async Task PlaceAsync(Order o) { await _orders.InsertAsync(o); }
}
```

### 🗝️ Embedded Key-Value Store
BLite 3.2.0 ships a persistent key-value store **co-located in the same database file** — no extra process, no extra file. Access it via `IBLiteKvStore` on any `BLiteEngine` or `DocumentDbContext`.

- **Raw bytes**: values are `byte[]` / `ReadOnlySpan<byte>` — serialize however you like.
- **Optional TTL**: per-entry expiry with lazy purge (`PurgeExpired()`) or auto-purge on open.
- **Prefix scan**: enumerate all keys with a given prefix.
- **Many keys, many threads** *(v5.5.0)*: the store grows with the file and is safe for concurrent use. A value must fit in one page. Up to 5.4 it lost keys past about 12 MB with the default settings; 5.5 finds them again on the first open.
- **Batches**: set + delete multiple keys under a single lock acquisition.

```csharp
using var engine = new BLiteEngine("data.db");
IBLiteKvStore kv = engine.KvStore;

// Write (optional TTL)
kv.Set("session:abc", Encoding.UTF8.GetBytes("payload"), TimeSpan.FromHours(1));

// Read
byte[]? value = kv.Get("session:abc");

// Exists / Delete
bool exists = kv.Exists("session:abc");
kv.Delete("session:abc");

// Refresh expiry without rewriting value
kv.Refresh("session:abc", TimeSpan.FromHours(2));

// Prefix scan
IEnumerable<string> sessionKeys = kv.ScanKeys("session:");

// Batch (one lock)
kv.Batch()
  .Set("k1", data1)
  .Set("k2", data2, TimeSpan.FromMinutes(30))
  .Delete("k3")
  .Execute();

// Options (passed to BLiteEngine / DocumentDbContext constructor)
var options = new BLiteKvOptions
{
    DefaultTtl         = TimeSpan.FromDays(1),
    PurgeExpiredOnOpen = true
};
using var db = new MyDbContext("app.db", options);
IBLiteKvStore kv = db.KvStore;
```

### 🚀 BLite.Caching — `IDistributedCache`
`BLite.Caching` wraps the embedded KV store as a fully compliant **`IDistributedCache`** — drop it in anywhere you'd use Redis or SQL Server cache, with zero external dependencies.

```
dotnet add package BLite.Caching
```

```csharp
// ASP.NET Core DI registration
builder.Services.AddBLiteDistributedCache("cache.db");

// Optionally with KV options
builder.Services.AddBLiteDistributedCache("cache.db", new BLiteKvOptions
{
    DefaultTtl         = TimeSpan.FromMinutes(30),
    PurgeExpiredOnOpen = true
});
```

The package also exposes `IBLiteCache` — a typed superset of `IDistributedCache`:

```csharp
// Typed helpers (uses System.Text.Json internally)
await cache.SetAsync("user:42", myUser, new DistributedCacheEntryOptions
{
    SlidingExpiration = TimeSpan.FromMinutes(20)
});

User? user = await cache.GetAsync<User>("user:42");

// GetOrSet — built-in thundering-herd protection (per-key SemaphoreSlim)
User user = await cache.GetOrSetAsync("user:42",
    factory: async ct => await db.LoadUserAsync(42, ct),
    options: new DistributedCacheEntryOptions { AbsoluteExpirationRelativeToNow = TimeSpan.FromHours(1) });
```

---

## 🛠️ Tools

- **[BLite for VS Code](https://marketplace.visualstudio.com/items?itemName=EntglDb.blite)** *(preview)*: a document grid with simple filters, editing with undo, indexes, search, import and export, and C# class generation. Install it from the Extensions view or with `code --install-extension EntglDb.blite`. See its [README](https://github.com/EntglDb/BLite/blob/main/tools/BLite.VSCode/README.md).
- **[BLite Studio](https://blitedb.com/studio)**: a desktop app for Windows, Linux and macOS, with a BLQL editor, a GDPR inspector and audit metrics.

![A collection and one of its documents in VS Code](https://raw.githubusercontent.com/EntglDb/BLite/main/tools/BLite.VSCode/images/document.png)

---

## 📚 Documentation

📖 **[Official Documentation → blitedb.com/docs/getting-started](https://blitedb.com/docs/getting-started)**

For in-depth technical details, see the complete specification documents:

- **[RFC.md](https://github.com/EntglDb/BLite/blob/main/RFC.md)** - Full architectural specification covering storage engine, indexing, transactions, WAL protocol, and query processing
- **[C-BSON.md](https://github.com/EntglDb/BLite/blob/main/C-BSON.md)** - Detailed wire format specification for BLite's Compressed BSON format, including hex dumps and performance analysis
- **[Format fixtures](https://github.com/EntglDb/BLite/blob/main/tests/format-fixtures/README.md)** - Sample databases with their expected content, to check a reader written in another language

---

## 📦 Quick Start

### 1. Installation
```
dotnet add package BLite
```

### 2. Basic Usage

```csharp
using BLite.Bson;              // ObjectId
using BLite.Core;              // DocumentDbContext
using BLite.Core.Collections;  // DocumentCollection<TId, T>, UpsertResult<T>
using BLite.Core.Query;        // async LINQ extensions (ToListAsync, ...)

// 1. Define your Entities
public class User 
{ 
    public ObjectId Id { get; set; } 
    public string Name { get; set; } 
}

// 2. Define your DbContext (Source Generator will produce InitializeCollections)
public partial class MyDbContext : DocumentDbContext
{
    public DocumentCollection<ObjectId, User> Users { get; set; } = null!;

    public MyDbContext(string path) : base(path) 
    {
        InitializeCollections();
    }
}

// 3. Use with Async Implicit Transactions (Recommended)
using var db = new MyDbContext("mydb.db");

// Operations are tracked automatically
var aliceId = await db.Users.InsertAsync(new User { Name = "Alice" });
await db.Users.InsertAsync(new User { Name = "Bob" });

// Upsert: inserts if the id is unset/absent, otherwise replaces the existing document.
// Resolved with a single primary-index lookup — not a Find followed by Insert/Update.
UpsertResult<ObjectId> result = await db.Users.UpsertAsync(new User { Id = aliceId, Name = "Alice Updated" });
bool wasInserted = result.Inserted; // false: aliceId already existed, so this replaced it

// Commit all changes at once
await db.SaveChangesAsync();

// 4. Query naturally with LINQ (async)
var results = await db.Users.AsQueryable()
    .Where(u => u.Name.StartsWith("A"))
    .ToListAsync();

// 5. Or use explicit transactions for fine-grained control
using (var txn = db.BeginTransaction())
{
    // Pass the transaction to every collection call, otherwise the call auto-commits on its own
    await db.Users.InsertAsync(new User { Name = "Charlie" }, txn);
    await txn.CommitAsync(); // Explicit async commit (or await txn.RollbackAsync() to discard)
}
```

---

## 📄 Schema-less API (BLiteEngine / DynamicCollection)

When compile-time types are not available — server-side query processing, scripting, migrations, or interop scenarios — BLite exposes a **fully schema-less BSON API** via `BLiteEngine` and `DynamicCollection`.

Both paths share the **same kernel**: StorageEngine, B-Tree, WAL, Vector / Spatial indexes.

### Entry Point

```csharp
using var engine = new BLiteEngine("data.db");

// Open (or create) a schema-less collection
var orders = engine.GetOrCreateCollection("orders", BsonIdType.ObjectId);

// List all collections
IReadOnlyList<string> names = engine.ListCollections();

// Drop a collection
engine.DropCollection("orders");
```

### Insert

```csharp
// Build a BsonDocument using the engine's field-name dictionary
var doc = orders.CreateDocument(
    ["status", "total", "currency"],
    b => b
        .AddString("status",   "pending")
        .AddDouble("total",    199.99)
        .AddString("currency", "EUR"));

BsonId id = await orders.InsertAsync(doc, ct);

// Bulk insert (single transaction)
List<BsonId> ids = await orders.InsertBulkAsync([doc1, doc2, doc3], ct);
```

> A schema-less document must fit in one page: about 16 KB of BSON with the default page size; a larger one is rejected with `BLiteValidationException`. A typed `DocumentCollection` stores larger documents across overflow pages, and the schema-less API reads those, so a typed collection with large documents can be read, queried and shown in BLite Studio, but not copied by `BLiteMigration`.

### Read

```csharp
// Primary-key lookup
BsonDocument? doc = await orders.FindByIdAsync(id, ct);

// Full scan
await foreach (var d in orders.FindAllAsync(ct)) { ... }

// Predicate filter
await foreach (var d in orders.FindAsync(d => d.TryGetString("status", out var s) && s == "pending", ct)) { ... }

// Zero-copy predicate scan (BsonSpanReader — no heap allocation per document)
await foreach (var d in orders.ScanAsync(reader =>
{
    // Read the "status" field directly from the BSON bytes
    reader.ReadDocumentSize();
    while (reader.Remaining > 0)
    {
        var type = reader.ReadBsonType();
        if (type == BsonType.EndOfDocument) break;
        if (reader.ReadElementHeader() == "status")
            return type == BsonType.String && reader.ReadString() == "shipped";
        reader.SkipValue(type);
    }
    return false;
})) { ... }

// B-Tree range query on a secondary index
await foreach (var d in orders.QueryIndexAsync("idx_placed_at", minDate, maxDate)) { ... }

// Vector similarity search
await foreach (var d in orders.VectorSearchAsync("idx_embedding", queryVector, k: 10)) { ... }

// Geospatial proximity / bounding box
await foreach (var d in orders.NearAsync("idx_location", (45.46, 9.18), radiusKm: 5.0)) { ... }
await foreach (var d in orders.WithinAsync("idx_location", (45.0, 9.0), (46.0, 10.0))) { ... }

// Count
int total = await orders.CountAsync(ct);
```

### Update & Delete

```csharp
bool updated = await orders.UpdateAsync(id, newDoc, ct);
bool deleted = await orders.DeleteAsync(id, ct);

// Bulk (single transaction)
int updatedCount = await orders.UpdateBulkAsync([(id1, doc1), (id2, doc2)], ct);
int deletedCount = await orders.DeleteBulkAsync([id1, id2, id3], ct);

// or via engine shortcuts (async)
await engine.UpdateAsync("orders", id, newDoc, ct);
await engine.DeleteAsync("orders", id, ct);
int u = await engine.UpdateBulkAsync("orders", [(id1, d1), (id2, d2)], ct);
int d = await engine.DeleteBulkAsync("orders", [id1, id2], ct);
```

### Upsert

Inserts the document if its `_id` is unset/absent or not present in the collection, otherwise
replaces the existing document with that id. Unlike a naive "find, then insert-or-update"
wrapper, this is resolved with a **single primary-index lookup per document** inside one
transaction — no double lookups, no window for another writer to race the check.

```csharp
// New document (no _id, or an _id not yet in the collection) → inserted
UpsertResult<BsonId> inserted = await orders.UpsertAsync(newDoc, ct);
Console.WriteLine(inserted.Inserted); // true

// Existing document → replaced in place, no "Duplicate key" exception
UpsertResult<BsonId> replaced = await orders.UpsertAsync(existingDoc, ct);
Console.WriteLine(replaced.Inserted); // false

// Bulk (single transaction) — each document resolved independently, in order
List<UpsertResult<BsonId>> results = await orders.UpsertBulkAsync([doc1, doc2, doc3], ct);
```

### Index Management

```csharp
// B-Tree secondary index
await orders.CreateIndexAsync("status");              // default name = "idx_status"
await orders.CreateIndexAsync("placed_at", unique: false);

// Unique index
await orders.CreateIndexAsync("order_number", unique: true);

// Nested path index (dot-notation) — indexes a field inside an embedded document
await orders.CreateIndexAsync("shipping.city");       // indexes doc["shipping"]["city"]
await orders.CreateIndexAsync("customer.address.zip"); // arbitrary depth; null intermediates skipped

// Vector index (HNSW) — supports nested paths too
await orders.CreateVectorIndexAsync("embedding", dimensions: 1536, metric: VectorMetric.Cosine);
await orders.CreateVectorIndexAsync("meta.embedding", dimensions: 768, metric: VectorMetric.Cosine);

// Spatial index (R-Tree) — supports nested paths too
await orders.CreateSpatialIndexAsync("location");
await orders.CreateSpatialIndexAsync("store.location");

// Introspect
IReadOnlyList<string> indexes = orders.ListIndexes();

// Drop
orders.DropIndex("idx_status");
```

A unique index rejects a second document with the same value (`InvalidOperationException`); `DynamicCollection` indexes an explicit BSON `null` and rejects a second one, whereas typed collections do not index `null` keys, so any number of documents may hold `null` in a unique-indexed property.

### Writing to the collections of a DocumentDbContext

Since 5.5 a schema-less write to a typed collection keeps the application's indexes right; before, it left them wrong. If an index key cannot be derived, the write throws a `BLiteValidationException` and changes nothing: this concerns fields in a compound index, renamed properties and properties with a value converter. Schema-less queries do not use typed indexes: they scan the documents.

### Reading BsonDocument fields

```csharp
BsonDocument? doc = await orders.FindByIdAsync(id);
if (doc is not null)
{
    string status   = doc.GetValue("status").AsString;  // GetValue returns BsonValue.Null for a missing field
    double total    = doc.GetValue("total").AsDouble;   // As* throws when the stored type does not match
    doc.TryGetId(out BsonId docId);

    if (doc.TryGetString("nickname", out var nickname)) { ... } // no exception when absent
}
```

### When to use which API

| | `DocumentDbContext` | `BLiteEngine` |
|:---|:---|:---|
| **Type safety** | ✅ Compile-time | ❌ Runtime `BsonDocument` |
| **Source generators** | ✅ Zero reflection | — |
| **LINQ** | ✅ Full `IQueryable` | ❌ |
| **BLQL** | ❌ | ✅ JSON string queries |
| **Schema-less / dynamic** | ❌ | ✅ |
| **Server / scripting mode** | ❌ | ✅ |
| **Performance** | ✅ Max (generated mappers) | ✅ Near-identical (same kernel) |
| **Shared storage** | ✅ | ✅ Same file |

---

## 🔌 BLiteSession — Per-Connection Isolation *(v3.8.0)*

When a single `BLiteEngine` is shared across multiple concurrent clients (e.g. inside a custom server layer), `BLiteSession` provides **per-connection isolated transaction contexts**. Each session carries its own transaction state. Sessions are not serialized against each other: when two sessions' open transactions change the same page, the first to commit wins and the other's `CommitAsync` throws `BLiteTransactionConflictException` (see Transactions & ACID above).

Open a session with `engine.OpenSession()`. Disposing the session automatically rolls back any uncommitted transaction.

```csharp
using var engine = new BLiteEngine("data.db");

// One session per connected client / per request
using var session = engine.OpenSession();

// Begin an explicit transaction scoped to this session
using var txn = session.BeginTransaction();
try
{
    await session.InsertAsync("orders",   orderDoc,   ct);
    await session.InsertAsync("invoices", invoiceDoc, ct);
    await session.CommitAsync(ct);
}
catch
{
    await session.RollbackAsync(); // or disposed automatically
    throw;
}

// Convenience CRUD (auto-commit each call)
BsonId id  = await session.InsertAsync("users", userDoc, ct);
BsonDocument? doc = await session.FindByIdAsync("users", id, ct);

// Access collections scoped to this session
var col = session.GetOrCreateCollection("events");
await col.InsertAsync(eventDoc, ct);
```

> **BLiteSession API** (selected): `BeginTransaction()`, `CommitAsync()`, `RollbackAsync()`, `Rollback()`, `GetOrCreateCollection(name)`, `GetCollection(name)`, `InsertAsync/InsertBulkAsync`, `FindByIdAsync/FindAllAsync/FindAsync`, `UpdateAsync/UpdateBulkAsync`, `DeleteAsync/DeleteBulkAsync`.

---

## 📂 Multi-File Storage Layout *(v3.8.0)*

BLite 3.8.0 introduces an optional **multi-file storage layout** designed for server deployments where each database should keep its WAL, indexes and collection data in separate files rather than a single monolithic `.db` file.

```csharp
using BLite.Core.Storage;

// Build a server-style config — WAL, index and collection data go to separate files
var config = PageFileConfig.Server("data/mydb.db");
// → WAL:         data/wal/mydb.wal
// → Index file:  data/mydb.idx
// → Collections: data/collections/mydb/<collection>.col

using var engine = new BLiteEngine("data/mydb.db", config);
```

`PageFileConfig.Server()` accepts an optional base config to control page size:

```csharp
var config = PageFileConfig.Server("data/mydb.db", PageFileConfig.Large); // 32 KB pages
```

### BLiteMigration — Single ↔ Multi-File Migration

`BLiteMigration` migrates an existing database between layouts without data loss:

```csharp
// Migrate from single-file to server multi-file layout
await BLiteMigration.ToMultiFileAsync(
    sourcePath:   "data/mydb.db",
    targetConfig: PageFileConfig.Server("data/mydb.db"));

// Migrate back to a single file
await BLiteMigration.ToSingleFileAsync(
    sourcePath:   "data/mydb.db",
    sourceConfig: PageFileConfig.Server("data/mydb.db"),
    targetPath:   "export/mydb-single.db");
```

Both methods preserve documents, KV entries (including TTL expiry times), and index definitions.

---

## 🔎 BLQL — BLite Query Language

BLQL is a **BLite Query Language** for `DynamicCollection` — the schema-less counterpart of LINQ for `DocumentDbContext`. Inspired by MQL (MongoDB Query Language), it lets you filter, sort, project, and page `BsonDocument` results using **JSON strings** or a **fluent C# API**, with no compile-time type information required.

### Entry Points

```csharp
using BLite.Core.Query.Blql;

// 1. JSON string filter (MQL-style)
var docs = col.Query("""{ "status": "active", "age": { "$gt": 18 } }""")
    .Sort("""{ "name": 1 }""")
    .Skip(0).Take(20)
    .ToList();

// 2. Programmatic filter
var docs = col.Query()
    .Filter(BlqlFilter.Eq("status", "active").AndAlso(BlqlFilter.Gt("age", 18)))
    .OrderByDescending("createdAt")
    .Project(BlqlProjection.Include("name", "email", "createdAt"))
    .ToList();
```

### Supported Filter Operators

`f` can be a path to a field inside other documents, such as `address.city`, in filters and in sorts; a B-tree index on the same path is used as for any other field. A path does not enter the elements of an array: use `$elemMatch` for those.

**Comparison & field tests**

| JSON syntax | C# equivalent | Description |
|:---|:---|:---|
| `{ "f": value }` | `BlqlFilter.Eq("f", v)` | Equality |
| `{ "f": { "$ne": v } }` | `BlqlFilter.Ne("f", v)` | Not equal |
| `{ "f": { "$gt": v } }` | `BlqlFilter.Gt("f", v)` | Greater than |
| `{ "f": { "$gte": v } }` | `BlqlFilter.Gte("f", v)` | Greater than or equal |
| `{ "f": { "$lt": v } }` | `BlqlFilter.Lt("f", v)` | Less than |
| `{ "f": { "$lte": v } }` | `BlqlFilter.Lte("f", v)` | Less than or equal |
| `{ "f": { "$in": [...] } }` | `BlqlFilter.In("f", ...)` | Value in set |
| `{ "f": { "$nin": [...] } }` | `BlqlFilter.Nin("f", ...)` | Value not in set |
| `{ "f": { "$exists": true } }` | `BlqlFilter.Exists("f")` | Field exists |
| `{ "f": { "$type": 16 } }` | `BlqlFilter.Type("f", BsonType.Int32)` | BSON type check |
| `{ "f": { "$regex": "^Al" } }` | `BlqlFilter.Regex("f", "^Al")` | Regex (NonBacktracking) |

**String operators**

| JSON syntax | C# equivalent | Description |
|:---|:---|:---|
| `{ "f": { "$startsWith": "Al" } }` | `BlqlFilter.StartsWith("f", "Al")` | Prefix match (ordinal) |
| `{ "f": { "$endsWith": ".com" } }` | `BlqlFilter.EndsWith("f", ".com")` | Suffix match (ordinal) |
| `{ "f": { "$contains": "foo" } }` | `BlqlFilter.Contains("f", "foo")` | Substring match (ordinal) |

**Array operators**

| JSON syntax | C# equivalent | Description |
|:---|:---|:---|
| `{ "f": { "$elemMatch": { "$gt": 80 } } }` | `BlqlFilter.ElemMatch("f", BlqlFilter.Gt("f", 80))` | Any element satisfies condition |
| `{ "f": { "$size": 3 } }` | `BlqlFilter.Size("f", 3)` | Array has exact length |
| `{ "f": { "$all": ["a", "b"] } }` | `BlqlFilter.All("f", ...)` | Array contains all values |

**Arithmetic**

| JSON syntax | C# equivalent | Description |
|:---|:---|:---|
| `{ "f": { "$mod": [3, 0] } }` | `BlqlFilter.Mod("f", 3, 0)` | `field % divisor == remainder` |

**Logical**

| JSON syntax | C# equivalent | Description |
|:---|:---|:---|
| `{ "$and": [...] }` | `BlqlFilter.And(...)` | Logical AND |
| `{ "$or": [...] }` | `BlqlFilter.Or(...)` | Logical OR |
| `{ "$nor": [...] }` | `BlqlFilter.Nor(...)` | Logical NOR |
| `{ "$not": {...} }` | `BlqlFilter.Not(...)` | Top-level NOT |
| `{ "f": { "$not": { "$gt": 0 } } }` | `BlqlFilter.Not(BlqlFilter.Gt("f", 0))` | Field-level condition negation |

**Geospatial**

| JSON syntax | C# equivalent | Description |
|:---|:---|:---|
| `{ "loc": { "$geoWithin": { "$box": [[minLon,minLat],[maxLon,maxLat]] } } }` | `BlqlFilter.GeoWithin("loc", minLon, minLat, maxLon, maxLat)` | Point inside bounding box |
| `{ "loc": { "$geoNear": { "$center": [lon,lat], "$maxDistance": km } } }` | `BlqlFilter.GeoNear("loc", lon, lat, km)` | Point within radius (Haversine) |

**Vector search**

| JSON syntax | C# equivalent | Description |
|:---|:---|:---|
| `{ "emb": { "$nearVector": { "$vector": [...], "$k": 10, "$metric": "cosine" } } }` | `BlqlFilter.NearVector("emb", vector, k: 10)` | HNSW ANN similarity search |

`$nearVector` runs on the field's vector index (`CreateVectorIndexAsync`) and returns the `$k` nearest documents, nearest first. `$k` defaults to 10; `$metric` (`cosine`, `l2`/`euclidean`, `dotproduct`/`dot`) is optional and must match the index's metric. The other conditions of an `$and` filter those k documents, so fewer than k may remain; `Sort` reorders them, then `Skip`/`Take` apply, and `Count` counts them. The query throws if the field has no vector index, if the metric or the vector's dimensions differ from the index, if there is more than one `$nearVector`, or if it sits inside `$or`, `$nor`, `$not` or `$elemMatch`.

Multiple top-level fields in one JSON object produce an implicit AND:
```json
{ "status": "active", "age": { "$gt": 18 } }
```

### Sorting

```csharp
// JSON sort (1 = ascending, -1 = descending)
var results = col.Query(filter)
    .Sort("""{ "lastName": 1, "age": -1 }""")  // multi-key sort
    .ToList();

// Fluent sort
var results = col.Query(filter)
    .OrderBy("lastName")
    .ToList();
```

### Projection

```csharp
// Include only specified fields
var results = col.Query(filter)
    .Project(BlqlProjection.Include("name", "email"))
    .ToList();

// Exclude specified fields
var results = col.Query(filter)
    .Project(BlqlProjection.Exclude("password", "__internal"))
    .ToList();
```

### Paging & Terminal Methods

```csharp
var page = col.Query(filter)
    .OrderBy("createdAt")
    .Skip(20).Take(10)     // or .Limit(10)
    .ToList();

// Single document
BsonDocument? doc = col.Query(filter).FirstOrDefault();

// Aggregates
int total = col.Query(filter).Count();
bool any  = col.Query(filter).Any();
bool none = col.Query(filter).None();

// Async streaming
await foreach (var doc in col.Query(filter).AsAsyncEnumerable(ct))
    Process(doc);
```

### Security

The JSON parser is **hardened against BLQL-injection**:
- Unknown `$` operators (`$where`, `$expr`, `$function`, …) → `FormatException` — never passed through.
- Every operator validates its JSON type (e.g. `$startsWith` requires string, `$mod` requires `[divisor, remainder]`) → `FormatException` on mismatch.
- `$mod` with divisor `0` is rejected at parse time, preventing `DivideByZeroException` at evaluation.
- `$regex` compiled with `RegexOptions.NonBacktracking` (ReDoS-safe). String operators (`$startsWith`, `$endsWith`, `$contains`) use ordinal comparison — regex metacharacters are literals.
- Deeply nested JSON (> 64 levels) is rejected by `System.Text.Json` before evaluation.
- **252 security tests** covering type-confusion, division-by-zero, deep nesting DoS, large `$in`/`$all` array DoS, and vector dimension bombing.

---

## 🗺️ Roadmap & Status

We are actively building the core. Here is where we stand:

- ✅ **Core Storage**: Paged I/O, WAL, Transactions with thread-safe concurrent access.
- ✅ **BSON Engine**: Zero-copy Reader/Writer with lowercase policy.
- ✅ **Indexing**: B-Tree implementation.
- ✅ **Vector Search**: HNSW implementation for Similarity Search.
- ✅ **Geospatial Indexing**: Optimized R-Tree with zero-allocation tuple API.
- ✅ **Query Engine**: Hybrid execution (Index/Scan + LINQ to Objects).
- ✅ **Advanced LINQ**: GroupBy, Joins, Aggregations, Complex Projections.
- ✅ **Async I/O**: True async reads and writes — `FindByIdAsync`, `FindAllAsync` (`IAsyncEnumerable<T>`), `ToListAsync`/`ToArrayAsync`/`CountAsync`/`AnyAsync`/`AllAsync`/`FirstOrDefaultAsync`/`SingleOrDefaultAsync` for LINQ pipelines, `SaveChangesAsync`. `CancellationToken` propagates to `RandomAccess.ReadAsync` (IOCP on Windows).
- ✅ **Source Generators**: Auto-map POCO/DDD classes with robust nested objects, collections, and ref struct support. Self-referencing types (recursive cycles) are handled safely.
- ✅ **Nested Property Indexes**: Index on embedded sub-object fields via lambda paths (`x => x.Address.City`) for typed collections and dot-notation strings (`"address.city"`) for schema-less collections. Null intermediates skipped.
- ✅ **Projection Push-down**: SELECT (and WHERE+SELECT) lambdas compile to a single-pass raw-BSON reader — `T` is never instantiated. `IBLiteQueryable<T>` preserves the async chain across all LINQ operators.
- ✅ **BLQL**: MQL-inspired query language for `DynamicCollection` — filter, sort, project and page `BsonDocument` results from JSON strings or via a fluent C# API. Full operator set: comparison, string (`$startsWith`, `$endsWith`, `$contains`), array (`$elemMatch`, `$size`, `$all`), arithmetic (`$mod`), logical, geospatial (`$geoWithin`, `$geoNear`), and vector (`$nearVector`). Security-hardened against injection, ReDoS, and division-by-zero.
- ✅ **Native TimeSeries**: Dedicated `PageType.TimeSeries` (12) with append-only layout, `LastTimestamp` header field and automatic retention-based pruning. Triggered on insert — no background threads. `SetTimeSeries()`, `ForcePruneAsync()`, `IsTimeSeries`, `GetTimeSeriesConfig()` on `DynamicCollection`. Studio UI: TimeSeries tab, TS badge in sidebar.
- ✅ **Page Compaction on Delete**: Intra-page space is reclaimed on every delete — live documents are packed toward the top of the page, `FreeSpaceEnd` is updated and the free-space map is refreshed immediately. Deleted bytes are reusable without a VACUUM pass.
- ✅ **Typed TimeSeries (DocumentDbContext)**: `HasTimeSeries(x => x.Timestamp, retention)` fluent API on `EntityTypeBuilder<T>`. Configure a typed `DocumentDbContext` collection as a TimeSeries source from `OnModelCreating`. `ForcePruneAsync()` available on `DocumentCollection<TId, T>`.
- ✅ **Auto ID Fallback for `string` and `Guid` (v3.4.0)**: primary keys of type `string` are auto-generated as ULIDs and `Guid` keys use `Guid.NewGuid()` — no manual ID assignment required on insert. Fixed index navigation for number-based indexes.
- ✅ **`IDocumentCollection<TId, T>` Abstraction (v3.5.0)**: typed collections implement `IDocumentCollection<TId, T>` — a clean interface covering CRUD, LINQ, async, and bulk operations (`Update`, `UpdateBulk`, `Delete`, `DeleteBulk`). Enables constructor injection and mocking without coupling to the concrete `DocumentCollection` class.
- ✅ **CDC Watch on `DynamicCollection` (v3.6.0)**: `DynamicCollection.Watch()` adds real-time change streams to the schema-less API — previously only available on typed `DocumentCollection<TId, T>`.
- ✅ **HNSW Vector Search Correctness (v3.6.2)**: full correctness pass — fixes `AllocateNode` overflow, neighbor link integrity, `SelectNeighbors` heuristic, random level distribution (`mL = 1/ln(M)`), and index persistence across close/reopen. 12 dedicated edge-case tests added.
- ✅ **OLAP GroupBy Push-down (v3.7.0)**: aggregate terminal operators (`Count`, `Sum`, `Min`, `Max`, `Average`) are pushed down to the storage layer via `BTreeQueryProvider.TryBsonAggregate<TResult>`, eliminating unnecessary document materialization for large scans.
- ✅ **BLiteSession — Per-Connection Isolation (v3.8.0)**: `BLiteEngine.OpenSession()` returns a `BLiteSession` with its own isolated transaction context. Multiple sessions on the same engine run independent concurrent transactions; when two change the same page, the first to commit wins and the other fails with `BLiteTransactionConflictException`. Disposing a session rolls back any uncommitted transaction automatically.
- ✅ **Multi-File Storage Layout (v3.8.0)**: `PageFileConfig.Server(dbPath)` configures separate files for WAL, index data, and per-collection data. `BLiteMigration.ToMultiFileAsync()` / `ToSingleFileAsync()` migrate existing databases between layouts, preserving all documents, KV entries (including TTL), and index definitions.
- ✅ **Non-Blocking Checkpoints (v3.8.0)**: checkpoint and metadata writes are deferred to avoid blocking the hot path. `PageFile` uses `Lazy<T>` for collection file initialization and `ReaderWriterLockSlim` to fix concurrent read/write races.
- ✅ **Async-Only CRUD API (v4.0.0 — Breaking Change)**: Synchronous data methods (`Insert`, `Update`, `Delete`, `FindById`, `FindAll`, `Find`, and all bulk variants) have been **removed** from `DocumentCollection<TId, T>` and `DynamicCollection`. All data operations are now exclusively async — this eliminates accidental blocking calls on thread-pool threads, simplifies the internal code paths, and enforces correct async usage throughout the entire stack.
- ✅ **Encryption at Rest (v5.0.0)**: Transparent AES-256-GCM page-level encryption. `CryptoOptions` (passphrase or master-key), `EncryptionCoordinator` for per-file HKDF-SHA256 subkeys in multi-file mode. Zero overhead when disabled (`NullCryptoProvider`).
- ✅ **Audit Trail (v5.0.0)**: `IBLiteAuditSink` callbacks, in-memory `BLiteMetrics` (lock-free Interlocked counters), and `BLiteDiagnostics.ActivitySource` for OpenTelemetry. `IAuditContextProvider` for caller identity injection. Zero overhead when not configured.
- ✅ **GDPR Compliance Primitives (v5.0.0)**: `[PersonalData]` annotation, `DataSensitivity` levels, Subject Export (`ExportSubjectDataAsync` — Art. 15/20), Database Inspection (`InspectDatabase` — Art. 30), CDC Field Masking (WP2 — `RevealPersonalData`, `IncludeOnlyFields`, `ExcludeFields`), and `GdprMode.Strict` (Art. 25 privacy-by-default orchestration).
- ✅ **Generalized Retention Policy (v5.0.0)**: `HasRetentionPolicy` now applies to any typed collection (not only `TimeSeries`). Supports `maxAge`, `maxDocumentCount`, and configurable `RetentionTrigger` (on-insert or scheduled).
- ✅ **Secure Erase & VACUUM (v5.0.0)**: Deleting a document zero-fills its bytes on the page; `VacuumAsync()` compacts the database, reclaims free space and, with `VacuumOptions.SecureErase` (the default), zero-fills the free space of every page, for GDPR Art. 17.
- ✅ **Multi-Process WAL (v5.0.0)**: `.wal-shm` sidecar enables N-reader / 1-writer access across OS processes. Opt in via `PageFileConfig.AllowMultiProcessAccess = true`.
- ✅ **Full-Text Search (v5.3.0)**: inverted index with BM25 ranking, on typed and schema-less collections.
- ✅ **Conflict Detection and WAL Sync Modes (v5.4.0)**: two transactions that change the same page cannot both commit; `WalSyncMode.EveryCommit` makes each commit survive a power loss. Adds `net11.0`.
- ✅ **VS Code Extension, BLQL on Nested Fields, Compound Indexes (v5.5.0)**: plus repairs for key-value entries and typed indexes damaged by earlier versions.

## 🔮 Future Vision

### 1. Advanced Querying & Specialized Indices
- **Graph Traversals**:
  - Specialized index for "links" (Document IDs) for $O(1)$ navigation without full scans.

### 2. CDC & Event Integration
- **BSON Change Stream**: "Log Miner" that decodes WAL entries and emits structured events.
- **Internal Dispatcher**: Keeps specialized indices updated automatically via CDC.

### 3. Performance & Optimization
- **Portability**: ✅ `.netstandard2.1` support shipped in v2.0 — compatible with Unity, MAUI, Xamarin, and .NET 5+.

---

## 🤝 Contributing

We welcome contributions! This is a great project to learn about database internals, B-Trees, and high-performance .NET.

### How to Build
1. **Clone**: `git clone https://github.com/EntglDb/BLite.git`
2. **Build**: `dotnet build`
3. **Test**: `dotnet test` (We have comprehensive tests for Storage, Indexing, and LINQ).

### Areas to Contribute
- **Missing LINQ Operators**: Help us implement additional `IQueryable` functions.
- **Benchmarks**: Help us prove `BLite` is faster than the competition.
- **Documentation**: Examples, Guides, and Wiki.

---

## 🙏 Acknowledgements

Special thanks to the community members who helped improve BLite:

- **[@LeoYang06](https://github.com/LeoYang06)** — For identifying and benchmarking real-world performance bottlenecks, directly driving the zero-allocation read path optimisations in BLite 4.x.

---

## 📝 License

Licensed under the MIT License. Use it freely in personal and commercial projects.

