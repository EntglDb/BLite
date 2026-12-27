# BLite for Visual Studio Code

Browse, query and edit [BLite](https://www.blitedb.com) databases without leaving the editor.

![Filtering a collection, changing a value, undoing it and opening the document](images/demo.gif)

- **A fast grid** for each collection: filter, sort, page, edit a value in place, change or delete every document that matches a filter, and undo it.
- **Documents as JSON files**, saved with Ctrl+S / Cmd+S. Values keep their BSON type: a decimal stays a decimal, a date stays a date.
- **Databases, collections and indexes**: create, delete, back up and compact, including B-tree, unique, full-text, vector and geospatial indexes.
- **Search** with full-text, vector and geospatial indexes from the same filter line.
- **C# classes**: generate the class for a collection from its documents.
- **Import** JSON and NDJSON; **export** a collection, or just the documents that match a filter, to JSON, NDJSON or CSV.
- **Next to your application**: the database is only opened while it is being read or written, so your application can start at any time.

![A document as a JSON file beside the grid](images/document.png)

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
| `address.city = "Rome"` | fields inside another one |

With an index of the right kind on the field:

| Example | Finds |
| --- | --- |
| `title search "wireless headphones"` | full text, the best matches first, unless you sort by a column |
| `position near (41.9, 12.5) within 10 km` | places around a latitude and longitude; also `m` |
| `embedding similar to "65f0a1b2c3d4e5f601234567" top 20` | the documents nearest to that one; or right-click a vector and choose **Find Similar Documents** |

A filter that starts with `{` is read as [BLQL](https://github.com/EntglDb/BLite), for example `{"age": {"$gt": 30}}`.

## Columns

Drag a header to move a column. Right-click it to hide it, or to expand an object into one column per field; **Columns** lists them all. Each collection keeps its layout and its earlier filters.

## Keyboard

| Key | In the grid |
| --- | --- |
| Arrows, Page Up/Down, Home, End | Move; with Shift, select |
| Enter | Open the document beside the grid |
| Space | Open it and stay in the grid |
| F2 or double-click | Edit the value |
| Delete | Delete the selected documents, after confirming |
| Ctrl+Z / Cmd+Z | Undo the last change to the documents; with Shift, redo it |
| Ctrl+C / Cmd+C | Copy the value, or the selected documents as JSON |
| Ctrl+A / Cmd+A | Select the page; the footer then offers every document that matches the filter |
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

## Changing many documents

Select documents, or all that match the filter, then right-click a cell and choose **Set Value in Selected Documents**, or press Delete. If the value does not suit the field in one of them, none is changed.

Ctrl+Z / Cmd+Z in the grid takes back edits and deletions, of one document or thousands, including those saved from an editor. It leaves alone documents that someone changed since. It is kept until you close VS Code, and does not cover imports, key-value entries, **Delete Collection** or **Delete All Documents**.

## Generating C# classes

Right-click a collection and choose **Generate C# Class**. The properties come from the documents, so check the names: BLite stores them in lower case, and the class cannot know how your code spelled them.

![The class generated from a collection](images/class.png)

## Encrypted databases

The extension asks for the passphrase or, for a database that uses one, the master key, in hexadecimal or Base64. It then offers to remember it in the keychain of your system. Otherwise it stays in memory until you close VS Code. **Forget Passphrase**, on the database, or removing the database from the list, deletes it from the keychain.

## When your application has the database open

By default an application opens a BLite database for itself only. The extension then shows the database as **in use** and reconnects as soon as the application closes it. To use both at the same time, open the database in the application with `AllowMultiProcessAccess = true`.

**Open Database Read-Only** works on a temporary copy and never touches the files. Refresh the database to take a new copy.

## Good to know

- BLite stores field names in lower case.
- Key-value entries that hold text are edited like files, and saving one does not change when it expires. Binary values can only be viewed and deleted.
- In a database written by an application, a field cannot be changed if it belongs to a compound index, or if its property has another name or a value converter. The extension says so and changes nothing.
- A filter can have one `search`, and only as a condition of its own or joined with `and`.

## Settings

| Setting | |
| --- | --- |
| `blite.pageSize` | Documents per page of the grid (100) |
| `blite.dotnetPath` | Path of `dotnet`, if it is not found automatically |

## Reporting problems

Open an [issue](https://github.com/EntglDb/BLite/issues) and attach the output of **BLite: Show Log**.
