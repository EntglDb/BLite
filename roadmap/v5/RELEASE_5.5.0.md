# BLite 5.5.0 — Release Plan

> Date: December 27, 2026

---

## Theme

A VS Code extension that edits BLite databases, and the engine work it needed: BLQL on nested fields, and fixes for indexes and key-value entries that returned wrong results or lost data without an error.

---

## Decisions

| Topic | Decision |
|-------|----------|
| VS Code extension | 0.1.0 goes out with this release, marked as Preview, from its own tag (`vscode-v0.1.0`). See [VSCODE_EXTENSION.md](VSCODE_EXTENSION.md). |
| Keys lost by the key-value store (#361) | The release waits for the fix. Keys lost by earlier releases are recovered on opening. |
| Schema-less writes damaging typed indexes (#362) | The release and the extension wait for the fix, because the extension edits the databases of applications. Damaged indexes are repaired on the first open. |
| Compound indexes | Fixed in the same release (#365), on the key formats of #364. Going back to 5.4 on a database with compound indexes is not supported. |

---

## Work, in order

- [x] Nested fields in BLQL — #358
- [x] VS Code extension — #357
- [x] File format specification — #356
- [x] Offset table — #359
- [x] Small and unsigned integer properties, casts in queries — #360
- [x] #361 — key-value directory, concurrent use — #363
- [x] #362 — typed keys from the schema-less API — #364
- [x] Compound indexes — #365
- [x] Undo of deletions in collections with typed indexes, in the extension — #366
- [x] Release 5.5.0 (2026-12-27): tags `v5.5.0`, `studio-v5.5.0`, `vscode-v0.1.0`
- [x] After release: update the website — EntglDb/BLite.Website#10
