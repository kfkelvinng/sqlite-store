# sqlite-store compared with Yelp's sqlite3dbm and alternatives

*Written December 2026. Problems marked "confirmed" were reproduced on Python 3.11.9 with SQLite 3.45.1.*

## Summary

sqlite-store is the only library here that combines **typed shelves, built-in compression, and rows and JSON documents you can query and join**, all in one file. It still falls behind on **cache features, such as expiry and size limits, and on locks**, which diskcache has. Two problems found while first writing this, with writes from several processes and with packaging, have since been fixed.

## The libraries

| Library | What it is | Status |
|---|---|---|
| **sqlite-store** | Typed dict-like shelves (pickled and gzip-compressed), JSON documents, and tables of rows with queries and joins, all in one file | Active, ~1,350 lines |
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
| Built-in compression | ✅ gzip and [six others](doc/compress_lib.md), with [shared dictionaries](doc/compression.md) | ❌ | ❌ | Do-it-yourself | ✅ (JSON + zlib option) |
| Pluggable serializer (JSON etc., not just pickle) | Partial (`documents()` stores JSON; shelves always use pickle) | ❌ | ❌ | ✅ | ✅ |
| Open modes `r` / `w` / `c` / `n` | Partial (`rw` or read-only) | ✅ | ✅ | ✅ | n/a |
| Choose per-write or batched commits | Batched only | Per-write only | Per-write only | ✅ either | Per-write, plus `transact()` |
| Safe with several threads | ✅ With one connection per thread | ❌ | ✅ With one connection per thread | ✅ (one background writer thread) | ✅ |
| Safe with several processes | ✅ Basic (WAL mode, configurable wait) | ❌ | Basic | Basic | ✅ (designed for it) |
| Atomic insert-if-absent | ✅ `acquire()` | ❌ | ❌ | ❌ | ✅ `add()` |
| Atomic counters (`incr` / `decr`) | ❌ | ❌ | ❌ | ❌ | ✅ |
| Locks and semaphores across processes | Partial (`acquire()` commits at once, so it works as a one-shot claim) | ❌ | ❌ | ❌ | ✅ `Lock`, `RLock`, `BoundedSemaphore` |
| Expiry, size limits, LRU/LFU eviction | ❌ | ❌ | ❌ | ❌ | ✅ |
| Memoize decorator, queues, ordered index | ❌ | ❌ | ❌ | ❌ | ✅ |
| Batch get by many keys | ❌ | ✅ `get_many` | ❌ | ❌ | ❌ |
| Fast bulk `update` / `clear` | ✅ (`update` spends most of its time compressing) | ✅ | ✅ | ✅ | ✅ |
| Query by value | ✅ `table()`: comparisons, `&` `\|` `~`, arithmetic, ranges ([table.md](doc/table.md)); `documents().find()`: equality on JSON fields ([json.md](doc/json.md)) | ❌ | ❌ | ❌ | Tags only |
| Sort by value, and join stores | ✅ `order_by()`, `join()` ([table.md](doc/table.md#joins)) | ❌ | ❌ | ❌ | ❌ |
| Tests | ✅ pytest, CI on Linux and Windows | ✅ 49 tests | ✅ CPython's tests | ✅ | ✅ extensive |

## Side by side with Yelp's sqlite3dbm

[Yelp/sqlite3dbm](https://github.com/Yelp/sqlite3dbm) is the closest of these to sqlite-store: an older SQLite-backed dbm/shelve module. In more detail:

| | **sqlite-store** | **Yelp/sqlite3dbm** |
|---|---|---|
| Python | 3.9+ (tested on 3.9 to 3.13) | 2.5–2.7 only (does not import on Python 3) |
| Last updated | 2026 | 2011 |
| Size | ~1,350 lines, one file | ~610 lines (`dbm.py` + `sshelve.py`) |
| Design | `Connection` → `SqliteShelve[V]`, a typed `MutableMapping`; also `JsonShelve` for documents and `Table` for rows | `SqliteMap` (dbm interface) wrapped by a `shelve.Shelf` subclass |
| Tables per file | Many: one per shelve, document shelve or table | One fixed `kv_table` |
| Values | Shelves: pickle + gzip, stored as BLOB (bz2 also readable). Documents: JSON text. Tables: plain columns | Strings in `dbm`, pickled by `sshelve`, stored as TEXT |
| Commits | Batched: on `flush()`, `close()` or leaving a `with` block; `acquire()` saves at once | After every write |
| Open modes | Read-write or read-only, for the whole file (a `?mode=ro` URI) or one shelf or table | dbm flags `r` / `w` / `c` / `n`, plus file permissions |
| Dict API | Full `MutableMapping`: `[]`, `del`, `in`, `len`, iteration, `get`, `pop`, `popitem`, `setdefault`, `update`, `clear`, `keys` / `values` / `items` | The same, plus `has_key` |
| Extras | `acquire()`: atomic insert-if-absent, usable as a simple claim; `find()`, table queries and `join()` | `get_many()` / `select()`: batched key lookups |
| Threads | Safe when each thread opens its own connection. One connection can be passed between threads (`check_same_thread=False`), but has no locking for use by several at once | Documented as not thread-safe |
| Tests / docs | pytest suite, CI on Linux and Windows; README and docs | 49 tests, Sphinx docs |

## Fixed problems

Both problems below were confirmed, then fixed in 0.2.0. They're described here as they were.

### 1. Two writers can lock each other out

**Fixed by** WAL mode, a configurable `timeout`, rolling back a failed first write, and `acquire()` committing at once. [WAL.md](doc/WAL.md) has the details.

With two connections open on one file:

- Connection B's write failed after 5.5 s with `database is locked`, because A's uncommitted write held the lock.
- B's failed write left a transaction open. When A then tried to commit, A failed too.
- The cleanup in `Connection.__del__` raised the same error again, as an "Exception ignored" warning.

The causes:

- Every write stayed uncommitted until `flush()` was called. It still does, except in `acquire()`.
- The file used SQLite's default rollback journal. WAL (write-ahead log) mode lets readers and writers overlap.
- There was no rollback when a write failed.
- The 5-second wait for a locked file couldn't be changed.

This also limited `acquire()`. It only worked between processes if `flush()` was called straight after it, and the other process blocked rather than getting a clean "no".

diskcache handles this with WAL mode, very short transactions and retries.

### 2. The published package installed no code

**Fixed by** listing the code in `setup.py`. It's now a package, `sqlite_shelve`, that needs Python 3.9 or later, and CI builds it on every change.

`setup.py` used `find_packages()`, which found nothing: `sqlite_shelve.py` sat at the repo root and wasn't listed as a module. A package built by the publish workflow therefore installed no code. Also, `python_requires=">=3.0"` was wrong: the code used f-strings, which need Python 3.6.

## Other gaps, most important first

1. **Shelves only use pickle.** Reading a shelf from a file someone else made can run code they hid in it. Documents and tables don't use pickle, so they're safe to read, but a shelf can't be given another serializer, as sqlitedict and diskcache allow.
2. **Missing open modes.** There's no `n` (start fresh) or `c` (create only if missing). Read-only mode depends on `sqlite_schema`, which needs SQLite 3.33 or later.
3. **Document queries are equality-only.** `documents().find()` matches JSON fields by equality only. For comparisons, ranges and `OR` on flat columns, use `conn.table()` ([table.md](doc/table.md)).
4. **Cache features.** Expiry, size limits and eviction are only worth adding for use as a cache; otherwise diskcache already covers that.

## Roadmap

Everything first planned here is done: packaging, WAL mode with a configurable wait, a test suite, and JSON storage you can query ([json.md](doc/json.md)). Tables ([table.md](doc/table.md)) and joins came after that.

Nothing is scheduled next. The gaps above are the candidates, and ideas are tracked in the [issues](https://github.com/kfkelvinng/sqlite-store/issues).
