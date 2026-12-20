# sqlite-store compared with Yelp's sqlite3dbm and alternatives

*Written December 2026. Problems marked "confirmed" were reproduced on Python 3.11.9 with SQLite 3.45.1.*

## Summary

sqlite-store is the only library here that combines **typed shelves, several tables in one file, and built-in compression**. It still falls behind on **features like expiry, locking and querying values** that the stronger alternatives have. Two problems found while writing this, with writes from several processes and with packaging, have since been fixed.

## The libraries

| Library | What it is | Status |
|---|---|---|
| **sqlite-store** | Typed dict-like shelves, several tables per file, values pickled and gzip-compressed, plus JSON document shelves | Active, ~820 lines |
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
| Safe with several threads | ❌ (one connection per thread) | ❌ | ❌ | ✅ (one background writer thread) | ✅ |
| Safe with several processes | ✅ Basic (WAL mode, configurable wait) | ❌ | Basic | Basic | ✅ (designed for it) |
| Atomic insert-if-absent | ✅ `acquire()` | ❌ | ❌ | ❌ | ✅ `add()` |
| Atomic counters (`incr` / `decr`) | ❌ | ❌ | ❌ | ❌ | ✅ |
| Locks and semaphores across processes | Partial (`acquire()` commits at once, so it works as a one-shot claim) | ❌ | ❌ | ❌ | ✅ `Lock`, `RLock`, `BoundedSemaphore` |
| Expiry, size limits, LRU/LFU eviction | ❌ | ❌ | ❌ | ❌ | ✅ |
| Memoize decorator, queues, ordered index | ❌ | ❌ | ❌ | ❌ | ✅ |
| Batch get by many keys | ❌ | ✅ `get_many` | ❌ | ❌ | ❌ |
| Fast bulk `update` / `clear` | ❌ (one row at a time) | ✅ | ✅ | ✅ | ✅ |
| Query by value | ✅ `table()`: comparisons, `&` `\|` `~`, arithmetic, ranges ([table.md](doc/table.md)); `documents().find()`: equality on JSON fields ([json.md](doc/json.md)) | ❌ | ❌ | ❌ | Tags only |
| Tests | ✅ pytest, CI on Linux and Windows | ✅ 49 tests | ✅ CPython's tests | ✅ | ✅ extensive |

## Side by side with Yelp's sqlite3dbm

[Yelp/sqlite3dbm](https://github.com/Yelp/sqlite3dbm) is the closest of these to sqlite-store: an older SQLite-backed dbm/shelve module. In more detail:

| | **sqlite-store** | **Yelp/sqlite3dbm** |
|---|---|---|
| Python | 3.6+ (tested on 3.10 and 3.13) | 2.5–2.7 only (does not import on Python 3) |
| Last updated | 2026 | 2011 |
| Size | ~820 lines, one file | ~610 lines (`dbm.py` + `sshelve.py`) |
| Design | `Connection` → `SqliteShelve[V]`, a typed `MutableMapping` | `SqliteMap` (dbm interface) wrapped by a `shelve.Shelf` subclass |
| Tables per file | Many: one shelve per table | One fixed `kv_table` |
| Values | pickle + gzip, stored as BLOB (bz2 also readable) | Strings in `dbm`, pickled by `sshelve`, stored as TEXT |
| Commits | Batched: on `flush()`, `close()` or leaving a `with` block; `acquire()` saves at once | After every write |
| Open modes | Read-write, or read-only via a `?mode=ro` URI | dbm flags `r` / `w` / `c` / `n`, plus file permissions |
| Dict API | Full `MutableMapping`: `[]`, `del`, `in`, `len`, iteration, `get`, `pop`, `popitem`, `setdefault`, `update`, `clear`, `keys` / `values` / `items` | The same, plus `has_key` |
| Extras | `acquire()`: atomic insert-if-absent, usable as a simple lock | `get_many()` / `select()`: batched key lookups |
| Threads | One connection per thread: a connection can be passed between threads (`check_same_thread=False`), but has no locking for use by several at once | Documented as not thread-safe |
| Tests / docs | pytest suite, CI on Linux and Windows; README and docs | 49 tests, Sphinx docs |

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

1. **Pickle-only storage.** Opening a database file someone else made runs whatever code they hid in it. A JSON option, like sqlitedict and diskcache offer, would allow safe use and readable data.
2. **Table names go into SQL unescaped.** A table name taken from user input can break the query or inject SQL.
3. **Missing open modes.** There's no `n` (start fresh) or `c` (create only if missing). Read-only mode depends on `sqlite_schema`, which needs SQLite 3.33 or later.
4. **Slow bulk operations.** `clear()` and `update()` run one SQL statement per row. A single `DELETE` and batched inserts would be much faster.
5. **Document queries are equality-only.** `documents().find()` matches JSON fields by equality only. For comparisons, ranges and `OR` on flat columns, use `conn.table()` ([table.md](doc/table.md)).
6. **Cache features.** Expiry, size limits and eviction are only worth adding for use as a cache; otherwise diskcache already covers that.

## Roadmap

The minimum to make sqlite-store dependable:

1. ~~Fix the packaging.~~ Done.
2. ~~Turn on WAL mode, with a configurable wait and a rollback on failed writes.~~ Done.
3. ~~Add a test suite.~~ Done.

After that, a JSON serializer option would set it apart from the alternatives. Document shelves with JSON queries are now in place ([json.md](doc/json.md)).
