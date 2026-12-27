# Format fixtures

Sample BLite databases with their expected content, for anyone writing a reader in another language. The format is specified in [RFC.md](../../RFC.md) (start from Appendix D) and [C-BSON.md](../../C-BSON.md).

`v1` is for format version 1. Each directory is one case: a database `data.db`, with its log and any other file, and `expected.json`.

| Case                  | What it needs                                                                   |
|:----------------------|:--------------------------------------------------------------------------------|
| `types`               | Pages, dictionary, metadata, every C-BSON type, primary keys of each type. Start here |
| `dictionary`          | A dictionary on several pages                                                   |
| `overflow`            | Overflow pages, typed documents                                                 |
| `typed`               | Offset tables, schema pages, typed secondary indexes                            |
| `btree`               | Trees of several levels, repeated keys, deleted slots, free pages               |
| `dynamic-indexes`     | Schema-less indexes over mixed types                                            |
| `special-indexes`     | R-tree, vector and full-text indexes                                            |
| `timeseries`          | Time series pages                                                               |
| `keyvalue`            | Key-value pages                                                                 |
| `wal`                 | Committed data only in the log, an uncommitted transaction, a torn record       |
| `page-16k`            | 16 KB pages, the default size; the other cases have 8 KB pages                  |
| `encrypted`           | Encryption with a passphrase                                                    |
| `encrypted-wal`       | An encrypted log with committed data                                            |
| `multifile`           | The server layout                                                               |
| `multifile-encrypted` | The server layout with a master key                                             |

Only the two `wal` cases have data in the log. In the others, `data.wal` is empty.

`v1/index-keys.json` lists values and the bytes of their index keys. They were computed from the specification with a separate script, not with BLite; the script is not in the repository.

## expected.json

- `pageSize`, and `passphrase` or `masterKey` (hexadecimal) if the database is encrypted. These secrets are public and protect nothing.
- `collections`: every collection, with all its `documents`, in no particular order, and its `indexes`. An empty `indexes` list makes no statement about the indexes.
- Index `entries` are in key order. If `duplicateKeyOrder` is `unspecified`, the order of the entries with equal keys may differ. The entries of `type` 4, 5 and 6 are in no particular order.
- `keyValues`: the live entries of the key-value store.

A value is `null` or an object with one member, whose name is the type:

| Type             | Value                                                                           |
|:-----------------|:--------------------------------------------------------------------------------|
| `int32`          | Number                                                                          |
| `int64`          | String, because many JSON parsers round large integers                          |
| `double`         | String: shortest form that gives the same bits, `NaN`, `Infinity`, `-Infinity`  |
| `decimal`        | String, with all its decimals                                                   |
| `string`, `bool` | The JSON value                                                                  |
| `dateTime`       | String: milliseconds since 1970-01-01 UTC                                       |
| `dateTimeOffset` | Object: `utc` as in `dateTime`, `offsetMinutes`                                 |
| `objectId`       | String: the 12 bytes in hexadecimal, as stored                                  |
| `guid`           | String. Only for index keys: in documents a Guid is a `string`                  |
| `binary`         | Object: `subtype`, `hex`                                                        |
| `array`          | Array of values                                                                 |
| `document`       | Object: field names and values                                                  |

## Changing the files

The committed files stand for the databases that users already have. **Do not regenerate them to make a test pass**: a failure means that BLite no longer reads or writes the format it documents.

To add a case, add it to `FormatFixtures.cs` in `tests/BLite.Tests/FormatSpec` and run the command below. It writes only the cases that are missing.

```
BLITE_WRITE_FORMAT_FIXTURES=1 dotnet test tests/BLite.Tests --filter Write_missing_fixtures
```
