# BLite 5.4.1 — Release Plan

> Date: December 19, 2026

---

## Theme

A patch for two bugs that lose data or return wrong results without an error: opening a database with a `DocumentDbContext` that does not declare every collection deleted the others, and BLQL `$nearVector` returned the first k documents instead of the nearest.

---

## Decisions

| Topic | Decision |
|-------|----------|
| Orphan collections dropped on open (#348) | In 5.4.1. Opening a `DocumentDbContext` no longer deletes collections it does not declare. Pruning becomes an explicit public call, `DropOrphanCollections()`, which returns the names it dropped; the undeclared collections can be listed without dropping them. Reverses the automatic pruning added in #99; called out first in the CHANGELOG upgrade notes. |
| BLQL `$nearVector` (#346) | Implemented in 5.4.1: the query runs on the field's vector index and returns the k nearest documents in distance order; without a vector index on the field it throws instead of matching everything. |
| Dependencies | Updated in their own PR, within each major version: shipped packages stay on 10.0.x (System.Text.Json 10.0.3 had two high-severity advisories and failed the build with NU1903); the source generator keeps Microsoft.CodeAnalysis.CSharp 5.0.0; tests, benchmark, sample and Studio take the latest minor. Major updates are left out of the patch. |
| Insert timeout on a slow disk (#347) | Not in 5.4.1. The cause in the report does not hold: the checkpoint flushes with `FlushAsync`, which does not take `_rwLock`. Suspected instead: the per-page `accessor.Flush()` (msync) in `WritePageCore` under the exclusive lock, and the checkpoint's back-to-back `WritePage` loop starving a waiting writer. To be reproduced on Linux with throttled I/O before a fix. 5.4.1 only documents that `LockTimeout.Default` assumes a fast disk. |

---

## Work, in order

- [x] Dependencies — #349 (merged first: the build failed on NU1903 without it)
- [x] #348 — explicit orphan-collection pruning, safe default on open — #350
- [x] #346 — `$nearVector` through the vector index — #351
- [x] #347 — diagnosis corrected on the issue; `LockTimeout.Default` documented on slow storage — #352 (the fix stays open)
- [x] Release 5.4.1
- [x] After release: replace the `$nearVector` warning on the website (`BLite.Website`, `src/views/docs/BLQL.vue`) — EntglDb/BLite.Website#6; site moved to 5.4.1 in EntglDb/BLite.Website#7 and EntglDb/BLite.Website#8
