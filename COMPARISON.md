# sqlite-store compared with Yelp's sqlite3dbm and alternatives

*Written December 2026. Problems marked "confirmed" were reproduced on Python 3.11.9 with SQLite 3.45.1.*

## Summary

sqlite-store is the only library here that combines **typed shelves, several tables in one file, and built-in compression**. It still falls behind on **tests** and on **features like expiry, locking and querying values** that the stronger alternatives have. Two problems found while writing this, with writes from several processes and with packaging, have since been fixed.

## The libraries

| Library | What it is | Status |
|---|---|---|
| **sqlite-store** | Typed dict-like shelves, several tables per file, values pickled and gzip-compressed | Active, ~110 lines |
| **[Yelp/sqlite3dbm](https://github.com/Yelp/sqlite3dbm)** | A dbm-style key-value store with a `shelve` wrapper | Python 2 only, untouched since 2011 |
| **Python's `shelve` + `dbm.sqlite3`** | Built into Python from 3.13, where new dbm files use SQLite by default | Maintained; not available before 3.13 |
| **[sqlitedict](https://github.com/piskvorky/sqlitedict)** | The best-known "dict stored in SQLite" package | Mature, widely used |
| **[diskcache](https://github.com/grantjenks/python-diskcache)** | A full disk cache built on SQLite | Mature, the most capable here |

## Features

| Feature | sqlite-store | Yelp | stdlib `dbm.sqlite3` | sqlitedict | diskcache |
|---|---|---|---|---|---|
| Full dict API | ✅ | ✅ | ✅ (via `shelve`) | ✅ | ✅ |
| Typed values (`SqliteShelve[MyType]`) | ✅ | ❌ | ❌ | ❌ | ❌ |
| Several tables in one file | ✅ | ❌ | ❌ | ✅ | ❌ |
| Built-in compression | ✅ gzip | ❌ | ❌ | Do-it-yourself | ✅ (JSON + zlib option) |
| Pluggable serializer (JSON etc., not just pickle) | ❌ | ❌ | ❌ | ✅ | ✅ |
| Open modes `r` / `w` / `c` / `n` | Partial (`rw` or read-only) | ✅ | ✅ | ✅ | n/a |
| Choose per-write or batched commits | Batched only | Per-write only | Per-write only | ✅ either | Per-write, plus `transact()` |
| Safe with several threads | Shares one connection, no locking | ❌ | ❌ | ✅ (one background writer thread) | ✅ |
| Safe with several processes | ✅ Basic (WAL mode, configurable wait) | ❌ | Basic | Basic | ✅ (designed for it) |
| Atomic insert-if-absent | ✅ `acquire()` | ❌ | ❌ | ❌ | ✅ `add()` |
| Atomic counters (`incr` / `decr`) | ❌ | ❌ | ❌ | ❌ | ✅ |
| Locks and semaphores across processes | Partial (`acquire()` commits at once, so it works as a one-shot claim) | ❌ | ❌ | ❌ | ✅ `Lock`, `RLock`, `BoundedSemaphore` |
| Expiry, size limits, LRU/LFU eviction | ❌ | ❌ | ❌ | ❌ | ✅ |
| Memoize decorator, queues, ordered index | ❌ | ❌ | ❌ | ❌ | ✅ |
| Batch get by many keys | ❌ | ✅ `get_many` | ❌ | ❌ | ❌ |
| Fast bulk `update` / `clear` | ❌ (one row at a time) | ✅ | ✅ | ✅ | ✅ |
| Query by value (document store) | ❌ (README describes it, code doesn't) | ❌ | ❌ | ❌ | Tags only |
| Tests | None | 49 | CPython's tests | ✅ | Extensive |
| Package installs code | ✅ | ✅ | Built in | ✅ | ✅ |

## Fixed problems

Both problems below were confirmed, then fixed: the first by WAL mode, a configurable `timeout`, rolling back a failed first write, and `acquire()` committing at once; the second by `py_modules` and `python_requires=">=3.6"`.

### 1. Two writers can lock each other out

With two connections open on one file:

- Connection B's write failed after 5.5 s with `database is locked`, because A's uncommitted write held the lock.
- B's failed write left a transaction open. When A then tried to commit, A failed too.
- The cleanup in `Connection.__del__` raised the same error again, as an "Exception ignored" warning.

The causes:

- Every write stays uncommitted until `flush()` is called.
- The file uses SQLite's default rollback journal. WAL (write-ahead log) mode would let readers and writers overlap.
- There is no rollback when a write fails.
- The 5-second wait for a locked file can't be changed.

This also limits `acquire()`. It only works as a lock between processes if `flush()` is called straight after it, and the other process blocks rather than getting a clean "no".

diskcache handles this with WAL mode, very short transactions and retries.

### 2. The published package installs no code

`setup.py` uses `find_packages()`, which finds nothing: `sqlite_shelve.py` sits at the repo root and isn't listed as a module. A package built by the publish workflow therefore installs no code. Also, `python_requires=">=3.0"` is wrong: the code uses f-strings and needs Python 3.6 or later.

## Other gaps, most important first

1. **Tests.** There are none.
2. **Pickle-only storage.** Opening a database file someone else made runs whatever code they hid in it. A JSON option, like sqlitedict and diskcache offer, would allow safe use and readable data.
3. **Table names go into SQL unescaped.** A table name taken from user input can break the query or inject SQL.
4. **Missing open modes.** There's no `n` (start fresh) or `c` (create only if missing). Read-only mode depends on `sqlite_schema`, which needs SQLite 3.33 or later.
5. **Slow bulk operations.** `clear()` and `update()` run one SQL statement per row. A single `DELETE` and batched inserts would be much faster.
6. **The "Document Store" half of the README isn't built.** The JSON1 notes describe querying inside stored values, but values are stored as pickled, compressed blobs that SQLite can't look inside.
7. **Cache features.** Expiry, size limits and eviction are only worth adding for use as a cache; otherwise diskcache already covers that.

## Roadmap

The minimum to make sqlite-store dependable:

1. ~~Fix the packaging.~~ Done.
2. ~~Turn on WAL mode, with a configurable wait and a rollback on failed writes.~~ Done.
3. Add a test suite.

After that, a JSON serializer option and a real document-query mode using JSON1 would set it apart from the alternatives.
