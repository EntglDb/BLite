# VS Code extension

> Date: December 27, 2026 · Code: `tools/BLite.VSCode` · Tests: `tests/BLite.VSCode.Host.Tests`

## Decisions

| Topic | Decision |
|-------|----------|
| Scope | A complete tool, not only a viewer: it reads and writes documents, collections and indexes. |
| Publisher | `EntglDb` on the Visual Studio Marketplace. |
| Publishing | From GitHub Actions on a `vscode-v*` tag, with trusted publishing, so no token is stored (`.github/workflows/vscode-extension.yml`). |
| 0.1.0 | Marked as Preview. |
| Order | Tried by hand from the `.vsix` first; the pull request follows. |

## Work, in order

- [x] Host process, extension, grid, README
- [x] Publishing workflow (not run yet)
- [ ] Manual trial of the `.vsix`
- [ ] Pull request
- [ ] Add the repository and `vscode-extension.yml` as a trusted publisher of `EntglDb` on the Marketplace (once, by the owner)
- [ ] Tag `vscode-v0.1.0`

## Known limits

- BLQL cannot filter or sort by a field inside another one (`address.city`); indexes can.
- Databases encrypted with a master key cannot be opened.
- Time-series settings, vector sources, schemas and the GDPR tools are only in BLite Studio.
