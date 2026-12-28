# Databases of earlier releases

Checks that databases written by released versions of BLite open with the current source, and that everything in them is found.

```bash
tests/BLite.Compat/run.sh                 # every stable release on NuGet from 4.1.3
tests/BLite.Compat/run.sh 5.4.1 5.5.2     # only these
JOBS=8 tests/BLite.Compat/run.sh          # releases built and run at the same time (4 by default)
```

It needs bash, curl, the .NET SDK and access to nuget.org. It works in a temporary directory, which it removes. It exits with an error if a database fails the check.

The "Publish to NuGet" workflow runs it on every pull request and, for a release tag, before it creates the packages: if a database does not open, nothing is published. A new release is included as soon as it is on NuGet.

## How it works

1. This project is built once against the source, and once against each release (`-p:BLiteVersion=5.4.1`).
2. Each build against a release writes the databases of `Cases.cs`, with a `manifest.json` that says what is in them. The current source writes its own as well.
3. The release reads its databases back in another process. What it does not find itself is taken out of the manifest and reported: up to 5.2, for example, some keys of a time series are lost when they are written. A release that fails altogether is given three attempts.
4. `Checker.cs` opens a copy of each database with the current source:
   - read-only: everything is found, and the files do not change;
   - typed: everything is found by id, by query and through each index; then it writes, checks again, reopens and checks once more;
   - schema-less: the documents of the typed collections are found through `BLiteEngine`.

| Database | Contents |
|---|---|
| `typed` | A `DocumentDbContext`: all kinds of index, a time series, documents that need overflow pages |
| `small-pages` | The same with 8 KB pages |
| `server` | The same in several files |
| `encrypted` | The same with a passphrase (from 5.0.0) |
| `crash` | The same, by a process that ended without closing the database |
| `mixed` | The same, then changed through the schema-less API |
| `dynamic` | A schema-less collection with indexes, and the key-value store |
| `full-text` | A full-text index (from 5.3.0) |

## Adding to it

Add what a new feature stores to `Model.cs` and `Cases.cs`, and its check to `Checker.cs`. Releases that do not have the API need a symbol, defined by version in `BLite.Compat.csproj`, as for `ENCRYPTION` and `FULLTEXT`. A new index goes in a database of its own: adding it to the model of an existing one would make the check build it on opening, instead of reading the one that was stored.

## Limits

- Releases before 4.1.3 are not included. 4.1.3 changed how `int` ids are stored in the primary index, so no later version finds documents by id in databases of those releases.
- Pre-releases are not included.
- A vector index is approximate: only the neighbours that the release itself found are expected.
