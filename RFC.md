# RFC-BLite: High-Performance Embedded Document Database for .NET

**Status:** Draft (living document)  
**Version:** 0.3.0  
**Date:** December 2026  
**Authors:** BLite Development Team

---

## Abstract

This document specifies **BLite**, a high-performance embedded document-oriented database engine for .NET. BLite is designed from the ground up for **zero-allocation performance**, leveraging modern .NET features including `Span<T>`, Memory-Mapped Files, and Source Generators. The database implements a custom **C-BSON** (Compressed BSON) format that achieves 30-60% storage reduction compared to standard BSON while preserving BSON type codes and core wire framing.

Key innovations include:
- **Zero-allocation I/O** via `Span<byte>` and `stackalloc`
- **C-BSON format** with field name compression (2-byte IDs vs. variable-length strings)
- **Page-based storage** with memory-mapped file I/O
- **Multiple index types:** B+Tree, R-Tree (geospatial), and vector similarity indexing
- **ACID transactions** with Write-Ahead Logging and configurable isolation levels (default: ReadCommitted)
- **Compile-time code generation** for zero-reflection serialization

---

## 1. Introduction

### 1.1 Motivation

Most embedded databases for .NET fall into two categories:

1. **Native wrappers** (SQLite, RocksDB): High performance but with interop overhead and GC pressure from marshalling
2. **Managed implementations** (LiteDB, others): Pure C# but burdened by reflection, excessive allocations, and legacy design

BLite bridges this gap by leveraging **.NET 10's modern performance features** while remaining a pure managed implementation:

- `Span<T>` and `Memory<T>` for zero-copy I/O
- Source Generators for zero-reflection serialization
- Memory-Mapped Files for OS-level page caching
- Stack allocation (`stackalloc`) for ephemeral buffers

### 1.2 Scope

This RFC specifies:
- **Storage Engine:** Page file format, WAL protocol, transaction semantics
- **C-BSON Format:** Wire format, schema management, key compression
- **Indexing:** B+Tree, R-Tree, and HNSW implementations
- **Query Engine:** LINQ provider and hybrid execution model
- **Code Generation:** Mapper generation rules and attribute support

### 1.3 Terminology

**MUST**, **SHOULD**, **MAY**: As defined in RFC 2119

- **Page:** Fixed-size block of data (default 16KB)
- **Document location:** the 6 bytes that say where a document is stored (§3.5)
- **Slot:** Variable-size entry within a slotted page
- **C-BSON:** Compressed BSON with field ID compression
- **WAL:** Write-Ahead Log for durability
- **MBR:** Minimum Bounding Rectangle (for R-Tree)
- **HNSW:** Hierarchical Navigable Small World (vector search algorithm)

---

## 2. Architecture Overview

```
┌─────────────────────────────────────────────────────────┐
│                    BLite Architecture                   │
├─────────────────────────────────────────────────────────┤
│  ┌───────────────┐  ┌───────────────┐  ┌─────────────┐  │
│  │ LINQ Provider │  │ Source Gen    │  │ Collections │  │
│  │  (Queryable)  │  │  (Mappers)    │  │  (DbContext)│  │
│  └───────┬───────┘  └───────┬───────┘  └──────┬──────┘  │
│          │                  │                 │         │
│  ┌───────▼──────────────────▼─────────────────▼───────┐ │
│  │          Index Layer (B-Tree, R-Tree, HNSW)        │ │
│  └───────┬─────────────────────────────────────┬──────┘ │
│          │                                     │        │
│  ┌───────▼─────────────────────────────────────▼──────┐ │
│  │         Storage Engine (Pages, Transactions)       │ │
│  │  ┌──────────────┐  ┌──────────────┐  ┌──────────┐  │ │
│  │  │   PageFile   │  │     WAL      │  │ FreeList │  │ │
│  │  └──────────────┘  └──────────────┘  └──────────┘  │ │
│  └────────────────────────────────────────────────────┘ │
│  ┌────────────────────────────────────────────────────┐ │
│  │       C-BSON (Span-based Reader/Writer)            │ │
│  └────────────────────────────────────────────────────┘ │
│  ┌────────────────────────────────────────────────────┐ │
│  │   OS Memory-Mapped Files (Kernel Page Cache)       │ │
│  └────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────┘
```

### 2.1 Storage Layer

The storage layer manages page-based I/O using memory-mapped files:

- **PageFile:** Fixed-size pages (8KB, 16KB, or 32KB)
- **Page Types:** Header, Data, Index, Vector, Spatial, Dictionary, Schema, Overflow, Free, TimeSeries, KeyValue
- **Free List:** Linked list of reusable pages

### 2.2 C-BSON Layer

Provides zero-allocation BSON serialization/deserialization:

- **BsonSpanWriter:** Writes C-BSON to `Span<byte>`
- **BsonSpanReader:** Reads C-BSON from `ReadOnlySpan<byte>`
- **Schema Management:** Field name → ID mapping

Full specification: See `C-BSON.md`

### 2.3 Index Layer

Three specialized index types:

- **B+Tree:** General-purpose sorted index (range queries, equality)
- **R-Tree:** Geospatial index (proximity, bounding box queries)
- **Vector index:** HNSW-inspired graph search (persisted, evolving implementation)

### 2.4 Query Layer

LINQ-to-BLite provider:

- Translates LINQ expressions to index operations
- Hybrid execution: Index-based filtering + in-memory LINQ to Objects
- Supports `Where`, `OrderBy`, `Skip`, `Take`, `GroupBy`, `Join`, aggregations

### 2.5 Transaction Layer

ACID guarantees via:

- **Atomicity:** All-or-nothing commits
- **Consistency:** Schema validation
- **Isolation:** Configurable transaction isolation (default `ReadCommitted`)
- **Durability:** Write-Ahead Logging (WAL)

---

## 3. Storage Engine Specification

Sections 3, 5 and 6.2, with `C-BSON.md`, define **format version 1** byte by byte, so that a program written in any language can read a database. [Appendix D](#appendix-d-reading-a-database-without-blite) gives the order of the steps and the sample files to check a reader against.

Conventions, unless a field says otherwise: integers are little-endian; `u8`, `u16`, `u32`, `u64` are unsigned and `i16`, `i32`, `i64` signed; `f32` and `f64` are IEEE 754; offsets are in bytes from the start of the page; page id 0 in a link means "none". Bytes described as reserved or unused must be ignored when reading and written as 0.

### 3.1 Page File Format

#### 3.1.1 Page Sizes

BLite supports 3 predefined page sizes:

| Configuration | Page Size | Use Case                        |
|:--------------|:----------|:--------------------------------|
| **Small**     | 8 KB      | Embedded, tiny documents        |
| **Default**   | 16 KB     | General purpose (InnoDB-like)   |
| **Large**     | 32 KB     | Big documents (MongoDB-like)    |

**Rationale:** 16KB aligns with Linux page cache and InnoDB defaults, balancing fragmentation vs. overhead.

Other sizes are possible, because the size is a setting. A reader takes it from page 0: **page size = `FreeBytes` of page 0 + 32**. In an encrypted file, page 0 is itself encrypted and the size is not stored in clear (§3.13).

#### 3.1.2 File Layout

A plain database file is a sequence of pages: page *n* starts at offset *n* × page size. There is nothing before page 0. The file grows in blocks of many pages, so it normally has pages of zeros that have never been used, at the end and also between used pages.

| Page | Content |
|:-----|:--------|
| 0    | File header: only a page header (§3.2), whose last fields have a meaning on this page alone. The rest of the page is unused. |
| 1    | First page of the collection metadata (§3.8) |
| 2+   | Any other page type, in any order |

A database is one such file plus its write-ahead log (§6.2). The log is part of the database: **committed data may be only there**. With the server layout there are more files (§3.12).

### 3.2 Page Header Format

Pages start with a **32-byte header**. The fields are packed, not aligned:

```
Offset  Size  Field               Description
------  ----  ------------------  --------------------------
0       4     PageId              Page number (0-indexed)
4       1     PageType            Enum (see §3.3)
5       2     FreeBytes           Unused space in page; page 0: page size - 32
7       4     NextPageId          Next page of the chain; page 0: free-list head
11      8     TransactionId       Last modifying transaction
19      4     Checksum            Reserved: always 0, never verified
23      4     DictionaryRootPageId (Page 0 only) First dictionary page (§3.7)
27      4     KvRootPageId        (Page 0 only) Key-value directory, 0 if unused (§3.10)
31      1     FormatVersion       (Page 0 only) 1
```

**Total:** 32 bytes. Data, Collection and Overflow pages use the slotted page header instead (§3.4); in both, the page type is at offset 4.

`FormatVersion` 0 marks a database whose integer keys are in the little-endian order of early releases. This document does not describe it. A reader must refuse any version it does not know. BLite itself, up to 5.4.1, writes this field but does not check it.

**Implementation:**
```csharp
[StructLayout(LayoutKind.Explicit, Size = 32)]
public struct PageHeader
{
    [FieldOffset(0)]  public uint PageId;
    [FieldOffset(4)]  public PageType PageType;
    [FieldOffset(5)]  public ushort FreeBytes;
    [FieldOffset(7)]  public uint NextPageId;
    [FieldOffset(11)] public ulong TransactionId;
    [FieldOffset(19)] public uint Checksum;
    [FieldOffset(23)] public uint DictionaryRootPageId;
    [FieldOffset(27)] public uint KvRootPageId;
    [FieldOffset(31)] public byte FormatVersion;
}
```

### 3.3 Page Types

| Value | Type        | Purpose                                  |
|:------|:------------|:-----------------------------------------|
| 0     | Empty       | Uninitialized                            |
| 1     | Header      | Page 0 (file header)                     |
| 2     | Collection  | Schema and collection metadata           |
| 3     | Data        | Document storage (slotted page)          |
| 4     | Index       | B+Tree node                              |
| 5     | FreeList    | Deprecated (unused)                      |
| 6     | Overflow    | Continuation of large documents          |
| 7     | Dictionary  | Field names and their ids                |
| 8     | Schema      | Schema versions of a collection          |
| 9     | Vector      | HNSW index node                          |
| 10    | Free        | Reusable page (linked via NextPageId)    |
| 11    | Spatial     | R-Tree node                              |
| 12    | TimeSeries  | Append-only time series data page         |
| 13    | KeyValue    | Raw byte value key-value storage page     |

### 3.4 Slotted Page Structure

Data, Collection and Overflow pages use a **slotted page** design for variable-size records:

```
┌─────────────────────────────────────────────────────────┐
│  [SlottedPageHeader (24)]                               │
│    PageId, PageType, SlotCount, FreeSpaceStart,         │
│    FreeSpaceEnd, NextOverflowPage, TransactionId        │
├─────────────────────────────────────────────────────────┤
│  [Slot Array (from offset 24, towards the end)]         │
│    ┌──────────────────────────────────┐                 │
│    │ Slot 0: [Offset, Length, Flags]  │ (8 bytes)       │
│    │ Slot 1: [Offset, Length, Flags]  │                 │
│    │ Slot 2: [Offset, Length, Flags]  │                 │
│    │ ...                              │                 │
│    └──────────────────────────────────┘                 │
│                 ↓                                       │
│      [Free Space]                                       │
│                 ↑                                       │
│  [Data Area (from the page end, towards the start)]     │
│    ┌──────────────────────────────────┐                 │
│    │ ... Document N C-BSON bytes ...  │                 │
│    │ ... Document 2 C-BSON bytes ...  │                 │
│    │ ... Document 1 C-BSON bytes ...  │                 │
│    │ ... Document 0 C-BSON bytes ...  │                 │
│    └──────────────────────────────────┘                 │
└─────────────────────────────────────────────────────────┘
```

#### SlottedPageHeader (24 bytes)

```
Offset  Size  Field               Description
------  ----  ------------------  --------------------------
0       4     PageId              
4       1     PageType            2 Collection, 3 Data, 6 Overflow
5       3     Unused
8       2     SlotCount           Number of slots, deleted ones included
10      2     FreeSpaceStart      Offset where slots end
12      2     FreeSpaceEnd        Offset where data begins
14      4     NextOverflowPage    Next page of an overflow or metadata chain
18      4     TransactionId       
22      2     Reserved
```

#### SlotEntry (8 bytes)

```
Offset  Size  Field               Description
------  ----  ------------------  --------------------------
0       2     Offset              Byte offset to document data
2       2     Length              Document length in bytes
4       4     Flags               SlotFlags enum
```

**SlotFlags:**
- `None = 0`: Active slot
- `Deleted = 1`: The slot holds nothing. It stays in the array, so that the other slots keep their index
- `HasOverflow = 2`: The document continues in overflow pages
- `Compressed = 4`: Reserved for future compression

#### Overflow

A document too long for one page has the `HasOverflow` flag. Its slot then holds:

```
Offset  Size  Field
------  ----  --------------------------
0       4     TotalLength (i32) of the document, in bytes
4       4     First overflow page (u32)
8       ...   First part of the document (slot Length - 8 bytes)
```

The rest is in a chain of Overflow pages linked by `NextOverflowPage`. Each holds page size − 24 bytes of the document from offset 24, except the last, which holds what remains. `SlotCount` is not used on these pages.

#### Shared pages

In single-file mode a data page may hold documents of several collections, and nothing on the page says which. The documents of a collection are the ones its primary index points at (§5.1), never the ones found by scanning pages.

### 3.5 DocumentLocation

Documents are addressed by **(PageId, SlotIndex)** tuple:

```csharp
public readonly struct DocumentLocation
{
    public uint PageId { get; init; }      // 4 bytes
    public ushort SlotIndex { get; init; } // 2 bytes
}
// Total: 6 bytes when serialized: u32 PageId, u16 SlotIndex
```

If the page is a TimeSeries page, `SlotIndex` is not a slot number but the byte offset of the document in the page (§3.11).

**Used in:**
- Index entries (key → location mapping)
- Entries of R-tree leaves, vector nodes and full-text postings

### 3.6 Free Page Management

Deleted pages form a **linked list** for reuse:

1. `PageHeader.PageType = Free`
2. `PageHeader.NextPageId` points to next free page
3. Page 0's `NextPageId` points to **head of free list**

**Allocation:**
```
if (freeListHead != 0):
    pageId = freeListHead
    freeListHead = ReadPage(pageId).NextPageId
    UpdatePage0(freeListHead)
else:
    pageId = nextPageId++
    ExpandFile()
```

**Deallocation:**
```
WritePage(pageId, Free with next=freeListHead)
freeListHead = pageId
UpdatePage0(freeListHead)
```

A page that still has an image in the write-ahead log must not go on the free list before the log is truncated: replaying the log would write the old image over the page's new content. The free list is changed directly in the file, outside the log. When a page-0 image is replayed from the log, its free-list head is therefore ignored and the one in the file kept.

### 3.7 Dictionary Pages

C-BSON stores a 2-byte id in place of each field name. One dictionary, common to all the collections, maps them. It is a chain of Dictionary pages (type 7) that starts at `DictionaryRootPageId` of page 0 and continues through `NextPageId`:

```
Offset  Size       Field
------  ---------  --------------------------
0       32         PageHeader
32      2          Count (u16)
34      2          FreeSpaceEnd (u16): offset of the lowest entry
36      2 × Count  Offsets of the entries (u16), sorted by the bytes of the name

Entry:  [u8 name length][name, UTF-8][u16 id]
```

- Names are converted to lower case (invariant culture) before they are stored.
- Ids start at 101. Ids from 0 to 100 are reserved.
- Order is kept within a page only. Read the whole chain.
- A new database registers `_id`, `t`, `_v`, `f`, `n`, `b`, `s`, `a`, in this order. They take the ids from 101 to 108.

### 3.8 Collection Metadata

Page 1 is a Collection page (type 2): a slotted page, continued through `NextOverflowPage` when it is full. Each live slot holds one collection record, a packed sequence of fields in which:

- `string` is the length in bytes as an unsigned LEB128 number (7 bits per byte, low bits first), then UTF-8;
- `bool` is one byte, 0 or 1;
- `string?` is a `bool`, then a `string` only if the `bool` is 1.

```
string  Name                    compared without regard to case
u32     PrimaryRootPageId       primary index (§5.1)
u32     SchemaRootPageId        schema chain (§3.9), 0 if none
i32     IndexCount
IndexCount times:
  string  Name
  bool    IsUnique
  u8      Type                  1 BTree, 2 Hash (never stored), 3 Unique (a BTree),
                                4 Vector, 5 Spatial, 6 FullText
  u32     RootPageId
  i32     PathCount
  string  Path                  PathCount times
  only if Type is 4:
    i32   Dimensions
    u8    Metric                1 Cosine, 2 L2, 3 DotProduct
```

`Path` is the path of the field in documents written through the schema-less API (`address.city`), and the name of the .NET property in typed collections (`CreatedAt`). Field names are stored in lower case (§3.7), so compare them without regard to case. A typed property can also be stored under another name, set by an attribute: the path does not tell.

Trailing sections follow, always in this order. A record written by an older version ends early, so read each section only if bytes remain:

```
1. Time series
   bool     IsTimeSeries; the rest of the section only if 1:
   u32      First TimeSeries page (§3.11)
   i64      Retention, ms
   string?  Timestamp field
   i64      Last pruning, .NET ticks
   i32      Documents inserted since then
2. Vector source
   bool     Present; the rest of the section only if 1:
   string   Separator
   i32      Count, then Count times: string Path, string? Prefix, string? Suffix
3. Sequence
   i64      Last value given to an automatic numeric id
4. Retention policy
   bool     Present; the rest of the section only if 1:
   i64      Maximum age, ms
   i64      Maximum number of documents
   i64      Maximum size, bytes
   i64      Interval of the scheduled check, ms
   string?  Timestamp field
   i32      Triggers (bit flags)
5. Key formats
   i32      Count, then a u8 per index, in the order of the index list (§5.1.3)
6. Required features
   i32      Count, then Count times: string Id, u8 Requirement, string Description
```

.NET ticks are units of 100 ns since 0001-01-01 00:00 UTC.

**Required features** are how a newer version tells an older one what it cannot handle. If `Requirement` is 2, a program that does not know the `Id` may read the collection but not write to it. With any other value it must not open the collection. `Description` is meant for the error message. The only id today is `fulltext-index` (requirement 1), present while the collection has a full-text index.

**Compatibility rule:** new data goes only in new trailing sections, never in the index list, which is read by position.

### 3.9 Schema Pages

`SchemaRootPageId` starts a chain of Schema pages (type 8), linked by `NextPageId`. The used part of each page goes from offset 32 for page size − 32 − `FreeBytes` bytes. Joined in order, these parts hold one C-BSON document per schema version, oldest first. A document may span pages.

| Field | Type     | Meaning                         |
|:------|:---------|:--------------------------------|
| `t`   | String   | Title (optional)                |
| `_v`  | Int32    | Version (optional)              |
| `f`   | Array    | Fields, one document each       |

| Field of a field | Type     | Meaning                                 |
|:-----------------|:---------|:----------------------------------------|
| `n`              | String   | Name                                    |
| `t`              | Int32    | C-BSON type code                        |
| `b`              | Boolean  | Accepts null                            |
| `s`              | Document | Schema of the nested document (optional)|
| `a`              | Int32    | Type code of the array items (optional) |

Schemas are not needed to read documents: every C-BSON element carries its type. The schema hash that the engine computes in memory is not stored and differs from one process to the next.

### 3.10 Key-Value Pages

The key-value store uses pages of type 13. `KvRootPageId` of page 0 is a **directory** page with one entry per data page: the key is `p` followed by the page id in decimal, the value is the page id (u32). From 5.5 the directory can be a chain of pages, linked by `NextPageId` and ending with 0, once one page is not enough for all the entries. Directory and data pages have the same layout:

```
Offset  Size        Field
------  ----------  --------------------------
0       32          PageHeader
32      2           Slot count (u16)
34      2           FreeSpaceEnd (u16)
36      10 × count  Slots

Slot:   [u16 entry offset][u8 key length][u8 flags][u32 value length][u16 reserved]
Entry:  [key, UTF-8][value][i64 expiry, only if flag 2]
```

Flags: 1 deleted, 2 has an expiry. The expiry is in .NET ticks, UTC. An entry past its expiry may still be in the file: treat it as absent.

Up to 5.4 the directory had only its first page. When that page was full, new data pages were left out of it, so their keys could not be found after the database was closed. BLite 5.5 finds these pages, of type 13 and not in the directory, and lists them the first time it opens the file. If a key is then in more than one page, the entry of a page that was already in the directory is the current one.

### 3.11 Time Series Pages

A time series collection keeps its documents in a chain of TimeSeries pages (type 12), linked by `NextPageId`:

```
Offset  Size  Field
------  ----  --------------------------
0       32    PageHeader
32      8     Timestamp of the last document inserted (i64, .NET ticks)
40      4     Number of documents (i32)
44      4     Unused
48      ...   C-BSON documents, one after the other
```

The primary index points at these documents by byte offset (§3.5). Pruning frees whole pages without removing their documents from the index, so an entry may point at a page that is now free, or that has been used again. Skip the entry if its page is not a time series page, or if the `_id` of the document found there is not the id in the key.

### 3.12 Multi-File Layout

The server layout splits a database `name.db` into several files, each a sequence of pages with its own page 0:

| File                                   | Content                                              |
|:---------------------------------------|:-----------------------------------------------------|
| `name.db`                              | Page 0, metadata, dictionary, schemas, key-value     |
| `name.idx`                             | Index pages                                          |
| `collections/name/<collection>.db`     | Data pages of one collection; file name in lower case|
| `collections/name/.slots`              | Collection numbers                                   |
| `wal/name.wal`                         | Write-ahead log of all the files                     |

The high bits of a page id, wherever it is stored, say which file it belongs to:

| Bits 31–30 | File       | Page number in the file                                 |
|:-----------|:-----------|:--------------------------------------------------------|
| `0x`       | Main       | Bits 30–0                                               |
| `10`       | Index      | Bits 29–0                                               |
| `11`       | Collection | Bits 23–0; bits 29–24 are the collection number (0–63)  |

`.slots` is a UTF-8 text file with a line `number,name` for each collection. Lines end with LF, or with CRLF if written on Windows. The index and WAL paths can also be set one by one, so a database may use only part of this layout. If neither an index file nor a collection directory is configured, all 32 bits are a page number of the main file.

### 3.13 Encryption

Each file of an encrypted database, the WAL included, starts with a 64-byte header in clear:

```
Offset  Size  Field
------  ----  --------------------------
0       4     Magic: the bytes 45 43 4C 42
4       1     Header version: 1
5       1     Algorithm: 1 = AES-256-GCM
6       1     Key derivation: 1 = PBKDF2-SHA256, 2 = HKDF-SHA256
7       1     File role: 0 main, 1 collection, 2 index, 3 WAL
8       32    Salt
40      4     PBKDF2 iterations (i32), 0 with HKDF
44      2     File index (u16): the collection number for role 1, otherwise 0
46      18    Reserved
```

**Key.** The key is 32 bytes.

- *PBKDF2*, for a passphrase: PBKDF2-HMAC-SHA256 of the passphrase in UTF-8, with the salt and iterations of the header **of that same file**. Every file has its own salt, so its own key.
- *HKDF*, for a 32-byte master key: HKDF-SHA256 (RFC 5869) with the master key as input, the salt of the **main** file, and the three bytes `[role][index low][index high]` as info. The other files store a zero salt.

**Pages.** Each page is encrypted on its own and takes page size + 28 bytes. Page *n* starts at 64 + *n* × (page size + 28):

```
[12 bytes nonce][ciphertext, page size bytes][16 bytes GCM tag]
```

There is no associated data. The nonce is random and changes at every write. The page id is not authenticated: a page copied over another one of the same file still decrypts, so compare the page id in the page header.

**Page size.** It is not stored in clear. A reader decrypts page 0 as if the page were 8, 16 and 32 KB in turn, and keeps the size whose tag is valid.

---

## 4. C-BSON Format Specification

C-BSON (Compressed BSON) is BLite's wire format. See the dedicated **`C-BSON.md`** document for complete specification.

**Key points:**

- **Offset table:** documents of typed collections carry a table of field offsets after their size
- **Element header:** `[1 byte type][2 byte field ID]` (vs. BSON's `[1 byte type][N byte name\0]`)
- **Dictionary-based:** Field names mapped to `ushort` ids, stored in the database (§3.7)
- **Storage savings:** 30-60% reduction for typical schemas
- **Type compatible:** Uses standard BSON type codes, with the differences in value encoding that `C-BSON.md` lists

**Example:**

```
Standard BSON element: [0x02]['email\0'][value]    = 7 bytes overhead
C-BSON element:        [0x02][0x6D, 0x00][value]  = 3 bytes overhead (id 109)
Savings: 57%
```

---

## 5. Indexing Specifications

### 5.1 B+Tree Index

A collection's **primary index** (`PrimaryRootPageId`) maps document ids to document locations. It is the list of the documents of the collection. Secondary indexes of type BTree are separate trees.

#### 5.1.1 Node Structure

Each node is one **Index page (PageType = 4)**:

```
Leaf node
[PageHeader (32)][NodeHeader (20)]
  EntryCount ×  [i32 key length][key][DocumentLocation (6)]

Internal node
[PageHeader (32)][NodeHeader (20)][u32 child 0]
  EntryCount ×  [i32 key length][key][u32 child]
```

Entries start at offset 52, have no padding, and are in ascending key order. A node has at most 64 entries. A key has at most ⌊(page size − 56) / 2⌋ − 8 bytes, so that two entries always fit in a node. Older releases accepted longer ones.

The root page id of a tree never changes: when the root splits, its content moves to new pages.

#### 5.1.2 Node Header (20 bytes, from offset 32)

```
Offset  Size  Field           Description
------  ----  --------------  --------------------------
0       4     PageId          Not reliable: 0 in a new root
4       1     IsLeaf          1 leaf, 0 internal
5       2     EntryCount      
7       4     ParentPageId    Not maintained: always 0
11      4     NextLeafPageId  Leaves only, 0 at the end
15      4     PrevLeafPageId  Leaves only, 0 at the start
19      1     Unused
```

#### 5.1.3 Index Keys

A key is a string of bytes, and keys are compared byte by byte as unsigned values. A key that is the beginning of another comes first. Values are encoded so that this order is the order of the values.

**Single value.** The first byte is a prefix:

| Value    | Key                                                                                        |
|:---------|:-------------------------------------------------------------------------------------------|
| Null     | `00`, alone                                                                                |
| Int32    | `02` + 4 bytes **big-endian**, sign bit inverted                                           |
| Int64    | `02` + 8 bytes **big-endian**, sign bit inverted                                           |
| Double   | `02` + 8 bytes **big-endian** of the IEEE bits: all inverted if negative, otherwise only the sign bit. −0.0 is keyed as +0.0, every NaN as the bits `FFF8000000000000` (so it comes before −∞); see below for older files |
| Decimal  | `03` + 17 bytes, see below                                                                 |
| String   | `02` + UTF-8, with no terminator and no collation                                          |
| ObjectId | `02` + its 12 bytes, as stored in documents                                                |
| Guid     | `02` + 16 bytes: the first three groups little-endian, the last two in text order          |

`01` and `04` are used only for the bounds of a search, never stored.

**Decimal.** Write the absolute value as 0.D₁D₂D₃… × 10ᴱ, with D₁ not zero:

```
[03][class][E + 64][15 bytes: D₁ to D₃₀, two digits per byte, high digit first]
```

`class` is `00` for negative numbers, `01` for zero, `02` for positive ones. For zero the other 16 bytes are 0. For negative numbers the 16 bytes after `class` are inverted. Equal values have the same key whatever their number of decimals: 1.5 and 1.50.

**Which key an index uses** depends on its key format, from section 5 of the metadata record (§3.8). The section is missing in older records: every format is then 0. The formats below are those of index types 1 and 3. In a full-text index (type 6), 1 means the layout of §5.4; the other types have 0.

*Primary index.* The key is the document id as a single value. The key format does not apply.

*Format 1, and formats from 16 up: secondary indexes of typed collections.* The key is the key of the property **followed by the primary key** of the document, so no two entries are equal. An example, for the string `a` in document 3 (Int32): `02 61 02 80 00 00 03`. The two parts have no separator. Documents whose property is null are not in the index. Property types are keyed as follows:

| Property type              | Keyed as                                       |
|:---------------------------|:-----------------------------------------------|
| `int`                      | Int32                                          |
| `long`, enum               | Int64                                          |
| `DateTime`, `DateTimeOffset` | Int64: Unix time in milliseconds             |
| `double`, `float`          | Double                                         |
| `decimal`                  | Decimal                                        |
| `string`, `ObjectId`, `Guid` | The same type                                |
| `byte[]`                   | `02` + the bytes                               |
| Any other type, and, in format 1, indexes on several properties | String: the text .NET gives for the value |

The last row is not portable. The text of a `DateOnly` or a `TimeOnly`, for example, depends on the culture of the process that wrote it, and its order is not the order of the values. Do not search such an index: read the documents instead.

Up to 5.4 the format is 1. From 5.5 it is 16 plus the kind of key, which tells a program that does not have the .NET type how to derive the key from a stored document. The keys are the same in both, except those on several properties.

| Format | Property type                                        |
|:-------|:-----------------------------------------------------|
| 16     | Not derivable from the stored field: it is renamed, or has a value converter |
| 17     | `string`                                             |
| 18     | `int`                                                |
| 19     | `long`, enum                                         |
| 20     | `double`, `float`                                    |
| 21     | `decimal`                                            |
| 22     | `DateTime`, `DateTimeOffset`                         |
| 23     | `ObjectId`                                           |
| 24     | `Guid`                                               |
| 25     | `byte[]`                                             |
| 26     | `bool`, as text                                      |
| 27     | `byte`, `sbyte`, `short`, `ushort`, as text          |
| 28     | `uint`, `ulong`, as text                             |
| 29     | `TimeSpan`, as text                                  |
| 30     | `DateOnly`, as text                                  |
| 31     | `TimeOnly`, as text                                  |
| 32     | Several properties                                   |

In format 32 the key of the property is made of the keys of all the properties, in order. Each is `02` for null; otherwise `03`, the key of the value as in the table above with every byte `00` written as `00 FF`, and `00 01`. A type keyed as text has the text of the invariant culture; `DateOnly` and `TimeOnly` have the ISO 8601 one (`2026-02-28`, `23:59:01.0000000`). An example, for the string `a` and the Int32 1: `03 02 61 00 01 03 02 80 00 FF 00 FF 01 00 01`.

*Format 2: indexes of schema-less collections.* The key is the property alone, and equal keys are allowed. The document id is not in the key. Null values are indexed; documents without the field are not. All the numeric types share one order:

- A Double, and an Int32, Int64 or Decimal128 that a double represents exactly, has the Double key. 5 has the same key in all four types.
- Any other Int64 or Decimal128 has the Double key of the largest double below it, followed by its own Decimal key (27 bytes in all).
- Boolean is `02 00` or `02 01`.
- DateTime and DateTimeOffset are Int64: Unix time in milliseconds.
- String and ObjectId are keyed as above. The remaining types are not indexed.

*Format 0* is what older releases wrote: up to 5.1 for typed collections, up to 5.3 for schema-less ones.

- Written by the typed API, it is format 1, except that a decimal is keyed as the nearest Double.
- Written by the schema-less API, it is format 2, except that each numeric type has its own encoding, a Double is `02` + its 8 bytes little-endian, and Decimal128 and Boolean are not indexed.

The format does not say which of the two it is. Compare the key of the first entry with its document: only the typed one ends with the primary key.

*Exceptions in existing files.* BLite 5.5 repairs them when an application opens the typed collection.

- Before 5.3, a typed index on a `double` or `float` could hold −0.0 as `02 7FFFFFFFFFFFFFFF`, just below +0.0.
- Before 5.4, it could hold a NaN whose sign bit is clear above +∞, as `02` + its bits with the sign bit set.
- When the schema-less API writes a document into a typed collection, up to 5.4.1, it adds to the format 1 indexes a key without the primary key at the end. The entries of the documents it changes or deletes stay in the index. Formats from 16 up do not have this problem.

*Full-text indexes* are B+trees with other keys (§5.4).

#### 5.1.4 Operations

**Search:** O(log n)
- From the root, go down to the child after the last separator that is **lower** than the key, or to child 0. An entry equal to a separator may be on either side of it, so going right at an equal separator can miss entries.
- In the leaf, go forward, through `NextLeafPageId` if needed, until a key is higher.
- To list a whole tree, follow child 0 down to the first leaf, then the `NextLeafPageId` links.

**Insert:** O(log n)
- Insert in key order in the leaf
- Split the node when it is full

**Delete:** O(log n)
- Remove the entry from its leaf; there is no deletion mark
- A node left with too few entries borrows from a sibling or merges with it, and the page is freed

### 5.2 R-Tree Index (Geospatial)

#### 5.2.1 Node Structure

R-Tree nodes use **Spatial pages (PageType = 11)**:

```
Offset  Size  Field
------  ----  --------------------------
0       32    PageHeader
32      1     IsLeaf: 1 leaf, 0 internal
33      1     Level: 0 for leaves
34      2     EntryCount (u16)
36      4     ParentPageId (u32)
40      8     Unused
48      ...   Entries, 38 bytes each

Entry:  [f64 MinLat][f64 MinLon][f64 MaxLat][f64 MaxLon][6 bytes pointer]
```

In a leaf the pointer is a DocumentLocation, and a point is a box whose minimum and maximum are equal. In an internal node the pointer is the child page id (u32) and 2 unused bytes.

#### 5.2.2 GeoBox (Minimum Bounding Rectangle)

```csharp
public struct GeoBox
{
    public double MinLat { get; set; }
    public double MinLon { get; set; }
    public double MaxLat { get; set; }
    public double MaxLon { get; set; }

    public bool Intersects(GeoBox other) { ... }
    public bool Contains((double, double) point) { ... }
    public GeoBox ExpandTo(GeoBox other) { ... }
}
```

#### 5.2.3 Operations

**Insert:** O(log n)
- Choose subtree with minimal MBR expansion
- Insert and update MBRs up the tree
- Split using quadratic algorithm

**Search (Proximity):**
```
Query: Find points within radius R of (lat, lon)
1. Convert to GeoBox: (lat-R, lon-R) to (lat+R, lon+R)
2. Traverse R-Tree, pruning non-intersecting branches
3. For leaf entries: Calculate exact distance
4. Return sorted by distance
```

**Search (Bounding Box):**
```
Query: Find points within box (minLat, minLon, maxLat, maxLon)
1. Create GeoBox
2. Traverse R-Tree, returning intersecting leaf entries
```

### 5.3 HNSW Index (Vector Similarity)

> **Implementation status:** The persisted vector index is available and production-usable for core scenarios, but parts of the node allocation strategy are still being hardened. Treat this section as target architecture plus current behavior.

#### 5.3.1 Node Structure

HNSW nodes use **Vector pages (PageType = 9)**, linked by `NextPageId` from the root page of the index:

```
Offset  Size  Field
------  ----  --------------------------
0       32    PageHeader
32      4     Dimensions (i32)
36      4     M (i32)
40      4     NodeSize (i32) = 7 + 4 × Dimensions + 102 × M
44      4     NodeCount (i32), deleted nodes included
48      4     Entry point: page id (u32), root page only
52      4     Entry point: node index (i32), root page only
56      4     Entry point: level (i32), root page only
60      ...   Nodes, NodeSize bytes each

Node:
0       6                DocumentLocation; page id 0 = deleted node
6       1                Highest level of the node (u8)
7       4 × Dimensions   Vector (f32)
...     6 × 2M           Links at level 0
...     6 × M            Links at level 1, then the same for each level up to 15
```

A link is the page id (u32) and node index (u16) of another node. Page id 0 means that the link is not used.

#### 5.3.2 HNSW Parameters

- **M:** Max bidirectional links per level (typically 16)
- **Dimensions:** Vector dimensionality (e.g., 1536 for OpenAI embeddings)
- **ef_construction:** Quality parameter during build (typically 200)
- **ef_search:** Quality parameter during search (typically 50)

#### 5.3.3 Vector Similarity Metrics

```csharp
public enum VectorMetric
{
    Cosine = 1,      // cos(θ) = dot(a,b) / (||a|| × ||b||)
    L2 = 2,          // √Σ(ai - bi)²
    DotProduct = 3   // Σ(ai × bi)
}
```

#### 5.3.4 Operations

**Insert:** O(log n) expected
- Assign random level (exponential distribution)
- Starting from top level, greedily descend
- At each level, add bidirectional links to nearest M neighbors

**Search (k-NN):**
```
Query: Find k nearest neighbors to query vector
1. Start at entry point (top level)
2. Greedily search to local minimum at each level
3. At level 0, maintain priority queue of k candidates
4. Expand candidate set with ef_search parameter
5. Return top k by similarity
```

### 5.4 Full-Text Index

A full-text index is a B+tree (§5.1.1) with two kinds of key. Numbers inside a key are big-endian, except the location:

```
Posting:  [10][term, UTF-8][00][DocumentLocation (6)][u16 occurrences][u32 length]
Totals:   [20][u64 documents][u64 length]
```

There is a posting for each term of each document. `occurrences` is how many times the term is in the text, `length` how many terms the text has. The single totals key gives the number of documents with at least one term, and the sum of their `length`.

**Terms.** The text is normalized to Unicode form NFD, non-spacing marks (category Mn) are removed, and letters are converted to lower case (invariant culture). Every maximal run of letters (categories L*) and decimal digits (Nd) is a term, cut to 32 bytes of UTF-8 without splitting a character. Characters above U+FFFF always separate terms. `La CITTÀ` gives `la` and `citta`.

---

## 6. Transaction and WAL Specification

### 6.1 Transaction Model

BLite uses **configurable transaction isolation** with `ReadCommitted` as default:

- **Default behavior:** read committed visibility with WAL-backed durability
- **Configurable levels:** `ReadUncommitted`, `ReadCommitted`, `RepeatableRead`, `Serializable`
- **Write transactions:** Accumulate page changes in WAL cache, commit atomically through WAL

### 6.2 Write-Ahead Log (WAL)

BLite implements a **full WAL** for durability and crash recovery:

#### WAL Entry Format

```
┌─────────────────────────────────────────────────────────┐
│  WAL Entry Format                                       │
├─────────────────────────────────────────────────────────┤
│  [Record Type: 1 byte]                                  │
│    0x01 = Begin                                         │
│    0x02 = Write                                         │
│    0x03 = Commit                                        │
│    0x04 = Abort                                         │
│    0x05 = Checkpoint                                    │
├─────────────────────────────────────────────────────────┤
│  For Begin/Commit/Abort:                                │
│    [Transaction ID: 8 bytes]                            │
│    [Timestamp: 8 bytes (Unix ms)]                       │
│    Total: 17 bytes                                      │
├─────────────────────────────────────────────────────────┤
│  For Write:                                             │
│    [Transaction ID: 8 bytes]                            │
│    [PageId: 4 bytes]                                    │
│    [After Image Length: 4 bytes]                        │
│    [After Image: variable bytes]                        │
│    Total: 17 + AfterImage.Length                        │
└─────────────────────────────────────────────────────────┘
```

The after image is the whole page. The engine does not write Checkpoint records. The log is `name.wal` next to `name.db`, or `wal/name.wal` in the server layout (§3.12), and may be empty or missing.

**Encrypted log.** The file starts with the 64-byte header of §3.13, role 3. Then each record is in an envelope:

```
[i32 record length, in clear][12 bytes nonce][encrypted record][16 bytes GCM tag]
```

#### Reading the Log

Every reader must read the log, not only one that recovers from a crash. Closing a database does not empty it, and other processes may leave commits in it.

1. Read the records in order. Keep the images of each transaction apart.
2. At a `Commit`, the images of that transaction replace the pages of the same id. Transactions apply in the order of their `Commit` records, and within one, a later image of a page replaces an earlier one.
3. At an `Abort`, or if there is no `Commit`, discard them.
4. Stop at the first record that is cut short, of an unknown type, or that does not decrypt: it was being written when the process ended. What comes before it is valid.

A read-only program can keep the resulting pages in memory and leave the files untouched. One that writes to the files must copy the pages to them, sync them to disk, and only then truncate the log.

#### Shared Memory File

With multi-process access, `name.wal-shm` next to the log coordinates the processes: who is writing, how far the log goes, and which record holds the latest image of each page. It holds nothing that is not in the other files. A program that finds no process using the database can ignore it. One that does not implement the locking must not open a database that is in use. The layout is in `WalSharedMemory.cs`, the design in `roadmap/v5/MULTI_PROCESS_WAL.md`.

#### WAL Protocol

**Write Path:**
```
1. Begin Transaction → WriteBeginRecord(txnId)
2. Modify Data       → WriteDataRecord(txnId, pageId, afterImage)
3. Commit            → WriteCommitRecord(txnId) + Flush()
```

**Recovery Path:**
```csharp
var records = wal.ReadAll();
foreach (var record in records)
{
    if (record.Type == WalRecordType.Write && IsCommitted(record.TransactionId))
    {
        pageFile.WritePage(record.PageId, record.AfterImage);
    }
}
```

#### Implementation Details

**Zero-Allocation Writes:**
```csharp
// Synchronous (stack allocated)
Span<byte> buffer = stackalloc byte[17];
buffer[0] = (byte)WalRecordType.Begin;
BitConverter.TryWriteBytes(buffer[1..9], transactionId);
BitConverter.TryWriteBytes(buffer[9..17], timestamp);
_walStream.Write(buffer);

// Asynchronous (pooled)
var buffer = ArrayPool<byte>.Shared.Rent(totalSize);
try
{
    // ... write to buffer
    await _walStream.WriteAsync(buffer.AsMemory(0, totalSize), ct);
}
finally
{
    ArrayPool<byte>.Shared.Return(buffer);
}
```

**Durability Guarantee:**
```csharp
public void Flush()
{
    _walStream?.Flush(flushToDisk: true); // Force OS fsync
}
```

**Checkpoint and Truncate:**
```csharp
// After applying WAL to pages:
pageFile.Flush();        // Ensure pages on disk
wal.Truncate();          // Remove committed WAL records
wal.Flush();             // Sync truncation
```

### 6.3 ACID Guarantees

- **Atomicity:** WAL ensures all-or-nothing commits
- **Consistency:** Schema validation before commit
- **Isolation:** Configurable transaction isolation (default `ReadCommitted`)
- **Durability:** WAL flush on commit

---

## 7. Query Processing

### 7.1 LINQ Provider

BLite implements `IQueryable<T>` via custom query provider:

```csharp
var results = db.Users.AsQueryable()
    .Where(u => u.Age > 25 && u.City == "NYC")
    .OrderBy(u => u.Name)
    .Take(10)
    .ToList();
```

**Translation:**
1. Expression tree → BTree query plan
2. Index selection: Choose index on `Age` or `City`
3. Index scan: Retrieve candidate DocumentLocations
4. Post-filter: Apply remaining predicates in-memory
5. Materialize: Read documents, deserialize to objects

### 7.2 Index Selection Algorithm

```
For WHERE clause:
1. Extract equality and range predicates
2. Score each index by predicate coverage
3. Select index with highest score
4. Use index scan if selective, else full scan
```

**Example:**
```sql
WHERE Age > 25 AND City = "NYC"
```

Index options:
- Index on `Age` → Range scan (potentially many results)
- Index on `City` → Equality lookup (likely fewer results)
- **Choose:** `City` index, post-filter `Age > 25`

### 7.3 Hybrid Execution Model

BLite combines **index-based** and **in-memory** execution:

1. **Index Phase:** Use B-Tree/R-Tree to filter candidates
2. **Materialization:** Read documents from pages
3. **LINQ to Objects:** Apply complex predicates, projections, aggregations

**Benefits:**
- Leverage index selectivity
- Support full LINQ semantics
- Avoid building complex query execution engine

---

## 8. Source Generation Protocol

### 8.1 Mapper Generation

BLite uses **Roslyn Source Generators** to produce zero-reflection mappers:

**Input:**
```csharp
public class User
{
    public ObjectId Id { get; set; }
    public string Name { get; set; }
    public int Age { get; set; }
}

public partial class MyDbContext : DocumentDbContext
{
    public DocumentCollection<ObjectId, User> Users { get; set; }
}
```

**Generated:**
```csharp
namespace MyApp.Mappers
{
    public class UserMapper : ObjectIdMapperBase<User>
    {
        public override string CollectionName => "users";

        public override int Serialize(User entity, BsonSpanWriter writer)
        {
            var start = writer.BeginDocument();
            writer.WriteObjectId("_id", entity.Id);
            writer.WriteString("name", entity.Name);
            writer.WriteInt32("age", entity.Age);
            writer.EndDocument(start);
            return writer.Position;
        }

        public override User Deserialize(BsonSpanReader reader)
        {
            var user = new User();
            reader.ReadDocumentSize();
            while (reader.Remaining > 0)
            {
                var type = reader.ReadBsonType();
                if (type == BsonType.EndOfDocument) break;
                var name = reader.ReadElementHeader();
                switch (name)
                {
                    case "_id": user.Id = reader.ReadObjectId(); break;
                    case "name": user.Name = reader.ReadString(); break;
                    case "age": user.Age = reader.ReadInt32(); break;
                    default: reader.SkipValue(type); break;
                }
            }
            return user;
        }
    }
}
```

### 8.2 Attribute Support

See **Data Annotations Support** section in README and related documentation.

Supported attributes:
- `[Table(Name, Schema)]` → Collection name mapping
- `[Column(Name, TypeName)]` → Field name and special type mapping
- `[Key]` → Primary key identification
- `[NotMapped]` → Exclusion from serialization
- `[Required]`, `[StringLength]`, `[Range]` → Validation

### 8.3 Code Generation Rules

1. **Lowercase policy:** BSON field names are lowercase by default
2. **Attribute override:** `[BsonProperty]`, `[JsonPropertyName]`, `[Column]` override default names
3. **Nested objects:** Recursively analyzed and mapped
4. **Collections:** Arrays and `IEnumerable<T>` mapped to BSON arrays
5. **Value types:** Primitives, enums, `DateTime`, `ObjectId`, `Guid` handled natively

---

## 9. Security Considerations

### 9.1 Data Integrity

- **Checksums:** None. The page header has a field for one, which is always 0. In encrypted files the GCM tag of each page detects any change to it
- **WAL:** Ensures consistency even on crash
- **Schema validation:** Prevents type mismatches

### 9.2 Concurrent Access

**Multi-Threading:** ✅ **Supported with engine-level coordination**
- **Thread-safe internals:** `SemaphoreSlim` and concurrent collections protect shared state
- **WAL coordination:** Commit lock serializes durable commit path
- **Single active engine transaction model:** an engine instance exposes one current active transaction at a time
- **Page cache:** Thread-safe access to memory-mapped pages

**Multi-Process:** Opt-in (`PageFileConfig.AllowMultiProcessAccess`)
- **Default:** the files are opened for exclusive use, and a second process cannot open the database
- **Opt-in:** the processes share the write-ahead log and coordinate through the `.wal-shm` file (§6.2)

### 9.3 Injection Attacks

- **LINQ:** Queries are expression trees, type-checked at compile time. There is no text to inject into
- **BLQL:** Queries on schema-less collections are JSON text. Build them with the fluent API rather than by joining strings with user input

---

## 10. Performance Considerations

### 10.1 Zero-Allocation Design

**Stack allocation:**
```csharp
Span<byte> buffer = stackalloc byte[16384]; // Page buffer on stack
var writer = new BsonSpanWriter(buffer, keyMap);
```

**No boxing:**
- Value types remain unboxed throughout serialization
- No reflection or dynamic invocation

**Pooling:**
```csharp
var buffer = ArrayPool<byte>.Shared.Rent(pageSize);
try { /* use buffer */ }
finally { ArrayPool<byte>.Shared.Return(buffer); }
```

### 10.2 Memory-Mapped Files

**Benefits:**
- OS kernel manages page cache
- Zero-copy reads (map file → process memory)
- Prefetching and read-ahead by OS

**Tradeoffs:**
- Windows vs. Linux differences in `mmap` behavior

### 10.3 Cache Efficiency

**Compact C-BSON:**
- More documents per 16KB page
- Better CPU cache utilization
- Reduced TLB misses

---

## 11. Implementation Notes

### 11.1 Target Frameworks

BLite core packages target **net10.0** and later, and **netstandard2.1**:
- `Span<T>` and `ref struct` for zero-copy I/O
- Source Generators (Roslyn)
- `MemoryMarshal` for efficient struct serialization
- Improved JIT optimizations

### 11.2 Platform Considerations

- **Windows:** Full support via MemoryMappedFile
- **Linux/macOS:** Supported, potential differences in `mmap` behavior
- **Endianness:** The files are little-endian, except where this document says big-endian

### 11.3 Future Compatibility

**Planned enhancements:**
- **Compression:** Page-level or document-level LZ4

---

## 12. References

### 12.1 BSON and Formats

- [BSON Specification v1.1](http://bsonspec.org/)
- [MongoDB BSON Types](https://www.mongodb.com/docs/manual/reference/bson-types/)

### 12.2 Database Internals

- *Database Internals* by Alex Petrov (O'Reilly, 2019)
- [B+ Trees (Wikipedia)](https://en.wikipedia.org/wiki/B%2B_tree)
- [R-Trees (Guttman, 1984)](http://www-db.deis.unibo.it/courses/SI-LS/papers/Gut84.pdf)

### 12.3 Vector Search

- [HNSW Algorithm (Malkov & Yashunin, 2018)](https://arxiv.org/abs/1603.09320)
- [Faiss Library (Facebook AI)](https://github.com/facebookresearch/faiss)

### 12.4 Standards

- [RFC 2119: Key words for RFCs](https://www.ietf.org/rfc/rfc2119.txt)
- [IEEE 754: Floating Point Arithmetic](https://ieeexplore.ieee.org/document/8766229)

---

## Appendix A: Page Format Diagrams

### A.1 Slotted Page Visual

```
Offset:  0                                              16383
         ┌────────────────────────────────────────────────┐
     24  │ [Header: 24 bytes]                             │
         ├────────────────────────────────────────────────┤
         │ [Slot 0: Offset=16320, Len=64, Flags=0]        │
         │ [Slot 1: Offset=16256, Len=64, Flags=0]        │
         │ [Slot 2: Offset=16192, Len=64, Flags=0]        │
      48 │ ← FreeSpaceStart                               │
         │                                                │
         │ ~~~~~~~~~~~~~~~~ Free Space ~~~~~~~~~~~~~~~~~~~│
         │                                                │
  16192  │ ← FreeSpaceEnd                                 │
         │ [Document 2 data: 64 bytes]                    │
         │ [Document 1 data: 64 bytes]                    │
         │ [Document 0 data: 64 bytes]                    │
  16384  └────────────────────────────────────────────────┘
```

### A.2 B+Tree Node Visual

```
Internal Node:
┌──────────────────────────────────────────────────────┐
│ [PageHeader 32] [BTreeNodeHeader 20]                 │
├──────────────────────────────────────────────────────┤
│ ChildPtr0                                            │
│ Key1 | ChildPtr1                                     │
│ Key2 | ChildPtr2                                     │
│ ...                                                  │
└──────────────────────────────────────────────────────┘

Leaf Node:
┌──────────────────────────────────────────────────────┐
│ [PageHeader 32] [BTreeNodeHeader 20: next, previous] │
├──────────────────────────────────────────────────────┤
│ Key1 | DocumentLocation1                             │
│ Key2 | DocumentLocation2                             │
│ Key3 | DocumentLocation3                             │
│ ...                                                  │
└──────────────────────────────────────────────────────┘
```

---

## Appendix B: C-BSON Hex Dump

See `C-BSON.md`, Section "Hex Dump Examples" for detailed wire format examples.

---

## Appendix C: Transaction State Machine

```
┌─────────────┐
│  Idle       │
└──────┬──────┘
       │ BeginTransaction()
       ▼
┌─────────────┐
│  Active     │ ← Accumulate writes in memory
└──┬───────┬──┘
   │       │ Rollback()
   │       └────────────┐
   │ Commit()           │
   ▼                    ▼
┌─────────────┐   ┌─────────────┐
│ Committing  │   │  Aborted    │
│ (WAL flush) │   └─────────────┘
└──────┬──────┘
       │ Flush complete
       ▼
┌─────────────┐
│ Committed   │
└─────────────┘
```

---

## Appendix D: Reading a Database Without BLite

1. If the file starts with the bytes `45 43 4C 42`, it is encrypted: derive the key and find the page size (§3.13).
2. Read page 0: its type must be 1 and `FormatVersion` 1. Take the page size from it (§3.1.1).
3. If there is an index file or a collection directory, open those files too and route page ids to them (§3.12).
4. Read the write-ahead log and keep the committed page images. From here on, look for a page there first, then in the files (§6.2).
5. Read page 0 again, since the log may hold a newer image of it. Then load the dictionary (§3.7).
6. Read the collection records from page 1, and check their required features (§3.8).
7. For each collection, go through the primary index (§5.1.4). For each entry, read the document at its location (§3.4, §3.5) and decode it (`C-BSON.md`).

**Sample files.** `tests/format-fixtures/v1` has a database for each part of this document, with the expected content in JSON. `tests/BLite.Tests/FormatSpec/SpecReader.cs` is a reader that reproduces every `expected.json`. It uses no BLite code, and the test suite runs it on the sample files and on files the engine has just written, so that a change of the format shows up as a failing test.

The sample files do not cover everything. Not in them: key format 0 and the exceptions of §5.1.3; typed indexes on `float`, `DateTimeOffset`, `byte[]`, several properties, or a type keyed as text; the vector source and retention policy sections of a collection record; an `Abort` record; PBKDF2 with the server layout. In them, but not compared by the tests: the fields of the schema pages, the levels and links of a vector index, and the expiry time of a key.

---

**End of RFC-BLite Specification**
