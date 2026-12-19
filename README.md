# A Shelve and Document Store backed by Sqlite3

Minimum extenral dependencies
Install simply drop into your project by downloading as zip or add a git submodule

## Comparison with Yelp's sqlite3dbm

[Yelp/sqlite3dbm](https://github.com/Yelp/sqlite3dbm) is an older SQLite-backed dbm/shelve module. How the two compare:

| | **sqlite-store** | **Yelp/sqlite3dbm** |
|---|---|---|
| Python | 3 | 2.5–2.7 only (does not import on Python 3) |
| Last updated | 2026 | 2011 |
| Size | ~110 lines, one file | ~610 lines (`dbm.py` + `sshelve.py`) |
| Design | `Connection` → `SqliteShelve[V]`, a typed `MutableMapping` | `SqliteMap` (dbm interface) wrapped by a `shelve.Shelf` subclass |
| Tables per file | Many: one shelve per table | One fixed `kv_table` |
| Values | pickle + gzip, stored as BLOB (bz2 also readable) | Strings in `dbm`, pickled by `sshelve`, stored as TEXT |
| Commits | Batched: on `flush()`, `close()` or leaving a `with` block | After every write |
| Open modes | Read-write, or read-only via a `?mode=ro` URI | dbm flags `r` / `w` / `c` / `n`, plus file permissions |
| Dict API | Full `MutableMapping`: `[]`, `del`, `in`, `len`, iteration, `get`, `pop`, `popitem`, `setdefault`, `update`, `clear`, `keys` / `values` / `items` | The same, plus `has_key` |
| Extras | `acquire()`: atomic insert-if-absent, usable as a simple lock | `get_many()` / `select()`: batched key lookups |
| Threads | One connection can be shared across threads (`check_same_thread=False`) | Documented as not thread-safe |
| Tests / docs | None yet | 49 tests, Sphinx docs |

For a deeper comparison that includes the standard library, sqlitedict and diskcache, plus known gaps and a roadmap, see [COMPARISON.md](COMPARISON.md).
