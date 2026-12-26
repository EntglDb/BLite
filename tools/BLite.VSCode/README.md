# BLite for Visual Studio Code

Browse, query and edit [BLite](https://www.blitedb.com) databases without leaving the editor.

- **A fast grid** for each collection: filter, sort, page, edit a value in place, select many documents to copy or delete.
- **Documents as JSON files**, saved with Ctrl+S / Cmd+S. Values keep their BSON type: a decimal stays a decimal, a date stays a date.
- **Databases, collections and indexes**: create, delete, back up and compact, including B-tree, unique, full-text, vector and geospatial indexes.
- **Import** JSON and NDJSON; **export** a collection, or just the documents that match a filter, to JSON, NDJSON or CSV.
- **Next to your application**: the database is only opened while it is being read or written, so your application can start at any time.

## Requirements

The [.NET 10 runtime](https://dotnet.microsoft.com/download) or later. The extension finds `dotnet` by itself; if it does not, set `blite.dotnetPath`.

## Getting started

Open the BLite view in the activity bar and choose **Open Database**, or right-click a `.db` or `.blite` file in the Explorer and choose **Open with BLite**. Then click a collection.

## Filtering

Type a condition above the grid and press Enter. Fields and operators are completed as you type.

| Example | Finds |
| --- | --- |
| `age > 30` | numbers; also `=`, `!=`, `>=`, `<`, `<=` |
| `name contains "ada"` | text, ignoring case; also `startsWith` and `endsWith` |
| `name = "Ada"` | exactly this text |
| `name matches "^A.*e$"` | a regular expression |
| `born >= 1990-01-01` | dates |
| `status in ("new", "paid")` | any of the values; also `not in` |
| `email is null` | missing or null; also `is not null` and `exists` |
| `active = true and (age < 20 or age > 60)` | combinations; also `not` |

A filter that starts with `{` is read as [BLQL](https://github.com/EntglDb/BLite), for example `{"age": {"$gt": 30}}`.

## Keyboard

| Key | In the grid |
| --- | --- |
| Arrows, Page Up/Down, Home, End | Move; with Shift, select |
| Enter | Open the document beside the grid |
| Space | Open it and stay in the grid |
| F2 or double-click | Edit the value |
| Delete | Delete the selected documents, after confirming |
| Ctrl+C / Cmd+C | Copy the value, or the selected documents as JSON |
| Ctrl+A / Cmd+A | Select the page |
| / | Go to the filter |

In the filter, Arrow Up brings back earlier filters and Escape clears it.

## Editing documents

Unchanged values stay as they are stored. A changed value is converted to the type it had, and a new field takes the type JSON suggests. To choose the type yourself, state it:

```json
{
  "price": { "$decimal": "19.90" },
  "count": { "$long": 5 },
  "at": { "$date": "2026-01-31T10:00:00Z" },
  "owner": { "$oid": "65f0a1b2c3d4e5f601234567" }
}
```

The others are `$int`, `$double`, `$dateOffset`, `$binary` (Base64) and `$string`.

If the document changed in the database after you opened it, saving asks whether to overwrite it and can show the differences.

## When your application has the database open

By default an application opens a BLite database for itself only. The extension then shows the database as **in use** and reconnects as soon as the application closes it. To use both at the same time, open the database in the application with `AllowMultiProcessAccess = true`.

**Open Database Read-Only** works on a temporary copy and never touches the files. Refresh the database to take a new copy.

## Good to know

- BLite stores field names in lower case.
- Filters and sorting work on the fields of the document itself, not on fields inside another one, such as `address.city`. Indexes work on both.
- The passphrase of an encrypted database is kept in memory only, so it is asked for again in the next session. Databases encrypted with a master key are not supported.
- Key-value entries can be viewed and deleted, not edited.

## Settings

| Setting | |
| --- | --- |
| `blite.pageSize` | Documents per page of the grid (100) |
| `blite.dotnetPath` | Path of `dotnet`, if it is not found automatically |

## Reporting problems

Open an [issue](https://github.com/EntglDb/BLite/issues) and attach the output of **BLite: Show Log**.
