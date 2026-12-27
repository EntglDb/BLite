# VS Code extension

> Date: December 27, 2026 · Code: `tools/BLite.VSCode` · Tests: `tests/BLite.VSCode.Host.Tests`

## Decisions

| Topic | Decision |
|-------|----------|
| Scope | A complete tool, not only a viewer: it reads and writes documents, collections and indexes. |
| Publisher | `EntglDb` on the Visual Studio Marketplace. |
| Publishing | From GitHub Actions on a `vscode-v*` tag, with trusted publishing, so no token is stored (`.github/workflows/vscode-extension.yml`). |
| 0.1.0 | Marked as Preview, published together with the next release of the engine. |
| BLite.Server | Left out: the server has no users yet, so the extension only opens local files. |
| Order | Tried by hand from the `.vsix` first; the pull request follows. |

## Work, in order

- [x] Host process, extension, grid, README
- [x] Publishing workflow (not run yet)
- [x] Manual trial of the `.vsix` (macOS)
- [x] Pull request (#357)
- [x] Filters and sorting on nested fields, in the engine (#358)
- [x] Undo, changes to many documents, column layout
- [x] Search with full-text, vector and geospatial indexes; C# class generation
- [x] Passphrases in the system keychain, master-key databases, key-value editing
- [x] Screenshots and animation for the Marketplace page
- [ ] Second manual trial, with the features added after the first; then merge #358 and #357
- [ ] Manual trial on Windows
- [x] Add the repository and `vscode-extension.yml` as a trusted publisher of `EntglDb` on the Marketplace (once, by the owner)
- [ ] Tag `vscode-v0.1.0`, with the next release of the engine

## Known limits

- Undo is kept in memory: it is lost when VS Code closes, and does not cover imports, key-value entries, or dropping and emptying a collection.
- Creating a database encrypted with a master key is not offered; opening one is.
- Binary key-value entries cannot be edited.
- In a typed collection, fields in a compound index, renamed or with a value converter cannot be changed (#364).
- Time-series settings, vector sources, schemas and the GDPR tools are only in BLite Studio.
