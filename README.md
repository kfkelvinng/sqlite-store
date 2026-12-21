# sqlite-store

[![PyPI](https://img.shields.io/pypi/v/sqlite-store)](https://pypi.org/project/sqlite-store/)
[![Python](https://img.shields.io/pypi/pyversions/sqlite-store)](https://pypi.org/project/sqlite-store/)
[![Tests](https://github.com/kfkelvinng/sqlite-store/actions/workflows/tests.yml/badge.svg)](https://github.com/kfkelvinng/sqlite-store/actions/workflows/tests.yml)

![Your Python code stores objects with conn.shelve(), JSON documents with conn.documents() and rows with conn.table(), all in one compressed SQLite file](doc/overview.svg)

**A Python dict that lives in a compressed SQLite file, plus JSON documents and tables you can query.** Store any pickle-able object, resume long jobs after a crash, look documents up by field, and filter rows NumPy-style in SQL. One file, standard library only. Comes with:
- **A drop-in dict:** `[]`, `in`, `len`, `get`, `update`, iteration, and `SqliteShelve[T]` type hints.
- **Compressed on disk:** every value is pickled, then gzip-compressed. In a test with segmentation masks and HTML pages, the file was 56x smaller than Python's `shelve`.
- **Anything pickle can store:** NumPy arrays, PyTorch tensors, dataclasses, datetimes, sets and bytes.
- **Resumable:** whatever you `flush()` survives a crash, so a rerun skips finished work ([example](doc/shelve_cache.md)).
- **Many shelves in one file:** keep several named shelves, document shelves and tables side by side.
- **Shared between processes:** several processes on one machine can use the file at once, and `acquire()` lets exactly one of them claim a key ([example](doc/acquire.md)).
- **JSON documents:** look values up by field with `find()`, with indexes when SQLite supports JSON.
- **Tables without a schema:** rows of columns queried NumPy-style, like `t[(t.x > t.y) & (t.x > 3)]`, run as SQL; `explain()` shows the SQL and whether an index is used.

```python
from sqlite_shelve import Connection

with Connection("store.db") as conn:
    conn.shelve()["answer"] = {"value": 42}  # pickled, compressed, saved when the block ends

with Connection("store.db") as conn:
    print(conn.shelve()["answer"])            # {'value': 42}, read back from the file
```

## Install

```
pip install sqlite-store
```

The package is `sqlite-store`, but the module you import is `sqlite_shelve`:

```python
from sqlite_shelve import Connection
```

It needs Python 3.9 or later and only the standard library. Its SQLite needs to be 3.24 or later for `acquire()`, and 3.33 or later to open stores read-only; check with `python -c "import sqlite3; print(sqlite3.sqlite_version)"`. To get the latest code from GitHub, `pip install git+https://github.com/kfkelvinng/sqlite-store`, or drop the `sqlite_shelve` folder into your project.

## Usage

### Coming from Python's `shelve`

The [example from Python's `shelve` docs](https://docs.python.org/3/library/shelve.html#example), line for line. The API is the same; the difference is on disk.

```python
from sqlite_shelve import Connection

key, data = "report", {"rows": list(range(10_000))}

with Connection("store.db") as conn:  # open: one SQLite file, no suffixes added
    d = conn.shelve()

    d[key] = data              # store data at key, overwriting any old value;
                               # pickled, then gzip-compressed on disk
    data = d[key]              # retrieve a COPY of data at key (KeyError if no such key)
    del d[key]                 # delete data stored at key (KeyError if no such key)

    flag = key in d            # True if the key exists
    klist = list(d.keys())     # a list of all existing keys

    # Values are copies, as with shelve opened without writeback=True:
    d["xx"] = [0, 1, 2]        # this works as expected, but...
    d["xx"].append(3)          # *this doesn't!* d["xx"] is STILL [0, 1, 2]

    temp = d["xx"]             # extract the copy
    temp.append(5)             # mutate the copy
    d["xx"] = temp             # store it back to persist it
    print(d["xx"])             # [0, 1, 2, 5]

# Leaving the with block saves and closes the file (or call conn.flush() / conn.close())
```

**Smaller files.** Every value is gzip-compressed before it's written. The same data, saved with Python 3.11 on Windows:

| 100 segmentation masks (512×512 `uint8`) + 100 HTML pages | On disk |
|---|---|
| Python's `shelve` (`dbm.dumb` backend, 3 files) | 28.6 MB |
| sqlite-store (1 file) | 0.51 MB, **56x smaller** |

The test data is synthetic; real data usually compresses less, and data that's already compressed (JPEG, PNG bytes) barely shrinks. Python's `shelve` also has a `writeback=True` mode; sqlite-store doesn't, so reassign a value after changing it, as above.

**Type hints.** Annotate a shelve with its value type, and type checkers such as mypy check what you store and read:

```python
from sqlite_shelve import Connection, SqliteShelve

with Connection("store.db") as conn:
    prices: SqliteShelve[float] = conn.shelve("prices")
    prices["apple"] = 1.25
    print(prices["apple"] * 2)  # 2.5; a type checker knows prices["apple"] is a float
    # prices["pear"] = "cheap"  # a type checker flags this: a str isn't a float
```

The hint is only for type checkers: at runtime, any pickle-able value is stored. Releases up to 0.2.2 don't mark themselves as typed, so mypy skips them with an `import-untyped` error; upgrade to get the hints.

**Only open files you trust.** Shelve values are unpickled when they're read, and unpickling data from an untrusted source can run arbitrary code, as with Python's own `shelve` and `pickle`. Document shelves and tables store JSON and plain SQL values, and never unpickle.

**Caching example:** [shelve_cache.md](doc/shelve_cache.md) caches the preprocessing in a PyTorch `Dataset` and resumes after a crash.

### Share work between processes

`acquire(key, value)` stores the value only if the key isn't there yet, and saves at once. It returns `True` for exactly one caller, even across processes, so workers can claim jobs from a shared file and skip the ones already taken.

```python
from sqlite_shelve import Connection

# Two connections to one file, as two worker processes would have
with Connection("store.db") as a, Connection("store.db") as b:
    claims_a, claims_b = a.shelve("claims"), b.shelve("claims")

    print(claims_a.acquire("job-1", "worker A"))  # True: A claimed job-1, saved at once
    print(claims_b.acquire("job-1", "worker B"))  # False: already claimed, so B skips it
    print(claims_b["job-1"])                      # worker A: B sees A's claim at once

    del claims_a["job-1"]  # release the claim, so the job can be claimed again
```

More in [acquire.md](doc/acquire.md): four worker processes sharing a job list, and what happens when a worker crashes.

### Query JSON documents

Document shelves store values as JSON text, so you can find them by field. They use SQLite's JSON functions and indexes when available, and filter in Python when not.

```python
from sqlite_shelve import Connection, JsonUnavailableError

with Connection("store.db") as conn:
    people = conn.documents("people")  # values stored as JSON text
    people["alice"] = {"age": 30, "address": {"city": "HK"}}
    people["bob"] = {"age": 25, "address": {"city": "LDN"}}

    print([name for name, doc in people.find(age=30)])                 # ['alice']
    print(dict(people.find({"address.city": "LDN"})))                  # {'bob': {'age': 25, 'address': {'city': 'LDN'}}}

    print(conn.sql_json)  # True: this SQLite has JSON functions, so find() runs in SQL
    try:
        people.create_index("address.city")  # find() on this field now uses an index
    except JsonUnavailableError as e:
        print(e)  # no JSON in this SQLite: find() still works, without an index
```

More in [json.md](doc/json.md): every supported operation, indexes, and how it works without JSON support.

### Query tables

Tables store rows of named columns, and you query them with NumPy-style expressions that run as SQL. There's no schema to declare: a column appears the first time a row uses it.

```python
from sqlite_shelve import Connection

with Connection() as conn:  # in memory, so each run starts empty
    t = conn.table("points")  # no schema: a column appears the first time a row uses it
    t.extend([{"x": 5, "y": 2}, {"x": 1, "y": 9}, {"x": 7, "label": "a"}])

    print(list(t[(t.x > t.y) & (t.x > 3)]))        # [{'id': 1, 'x': 5, 'y': 2, 'label': None}]
    print(len(t[t.label.isnull()]))                # 2
    print([row["x"] for row in t[t.x.between(2, 8)]])  # [5, 7]
    print(t.max("x"), t[t.x > 3].mean("x"))         # 7 6.0, each one SQL query

    t[t.x > 4] = {"checked": True}  # update the matching rows, adding a "checked" column
    del t[t.y > 8]                  # delete the matching rows
    t.create_index("x")             # queries on x can use the index; explain() shows if they do
    print(t.columns, len(t))        # ['x', 'y', 'label', 'checked'] 2
```

Wrap each comparison in parentheses and combine them with `&`, `|` and `~`, as in NumPy and pandas. More in [table.md](doc/table.md): every operation, how missing values behave, and indexes.

### See the SQL behind a query

`explain()` shows the SQL a query runs and whether SQLite uses an index, without running it. `conn.trace()` records every statement a block of code runs.

```python
from sqlite_shelve import Connection

with Connection() as conn:
    t = conn.table("points")
    t.extend([{"x": i % 10, "y": i % 7} for i in range(1000)])
    t.create_index("x")

    print(t[t.x == 4].explain())  # the SQL and SQLite's plan, without running the query
    # SELECT "id", "x", "y" FROM "points" WHERE ("x" = 4) ORDER BY "id"
    #   SEARCH points USING INDEX points__x (x=?)

    with conn.trace() as statements:  # record every statement the block runs
        t[t.x == 9] = {"flag": True}
    print(statements.sql[-1])  # UPDATE "points" SET "flag" = 1 WHERE ("x" = 9)
```

`trace()` also logs each statement with Python's `logging`, and `trace(explain=True)` adds each query's plan. More in [table.md](doc/table.md#seeing-the-sql-that-runs).

## Connection options

| `Connection(...)` | Default | What it does |
|---|---|---|
| `path_str` | `":memory:"` | The database file, created if it doesn't exist. Without one, the store lives in memory and is gone when closed. |
| `mode` | `"rw"` | `"r"` opens an existing file read-only; writes then raise `sqlite3.OperationalError`. |
| `timeout` | `5.0` | Seconds to wait for another connection's write lock before raising `sqlite3.OperationalError("database is locked")`. |
| `wal` | `True` | Puts file databases in write-ahead-log mode, so readers never block a writer's commit. The setting is stored in the file. Use `False` on network drives, where WAL doesn't work. Why and how: [WAL.md](doc/WAL.md). |
| `sql_json` | `None` | For document shelves: `None` uses SQLite's JSON functions when it has them, `False` always filters in Python, and `True` requires them. |
| `log_sql` | `False` | Logs every statement to the `sqlite_shelve` logger at `DEBUG` level. |

Writes are saved by `conn.flush()`, `conn.close()` or the end of a `with` block.

### Opening shelves and tables

Each method takes a name and an optional `mode`, and creates the table if it isn't there yet. Any non-empty string works as a name, such as `"my-data"`, except ones starting with `sqlite_`, which SQLite reserves. SQLite ignores upper and lower case in names. Use a different name for each one in a file.

| Method | Name if you leave it out | What it opens |
|---|---|---|
| `conn.shelve(name, mode="rw")` | `SHELVE` | A dict of pickled, compressed values |
| `conn.documents(name, mode="rw")` | `DOCUMENTS` | A dict of JSON documents you can query by field |
| `conn.table(name, mode="rw")` | `ROWS` | Rows of columns you can query |

`mode="r"` opens one shelf or table read-only: writing to it raises an error, and so does opening one that doesn't exist. Other shelves in the file, and the same shelf opened again without `mode="r"`, can still be written. To make the whole file read-only, use `Connection(path, mode="r")`.

## Errors to expect

| When | What's raised |
|---|---|
| Reading or deleting a key that isn't there | `KeyError` |
| Another connection holds the write lock for longer than `timeout` | `sqlite3.OperationalError`: database is locked |
| Opening a file that doesn't exist with `Connection(path, mode="r")` | `sqlite3.OperationalError`: unable to open database file |
| Writing through a read-only connection, or opening a table that doesn't exist on one | `sqlite3.OperationalError`: attempt to write a readonly database |
| Writing to a shelf or table opened with `mode="r"` | `sqlite3.OperationalError`, naming the shelf or table |
| Opening a table that doesn't exist with `mode="r"`, as in `conn.shelve("name", mode="r")` | `AssertionError`, naming the missing table |
| Opening a file that isn't a SQLite database | `sqlite3.DatabaseError`: file is not a database |
| Storing a value that isn't JSON in a document shelve, or isn't a plain value in a table | `TypeError` |
| Needing SQLite's JSON functions when it has none (`sql_json=True` or `create_index()`) | `JsonUnavailableError` |

## Limitations

- **Writes are saved in batches.** Nothing is on disk until `flush()` (or `acquire()`, which saves at once), so a crash loses the writes since the last one. There's no per-write commit option.
- **No `writeback`.** Change a value, then assign it back, as in the shelve example.
- **One machine only.** Processes can share a file only on the same machine, because WAL mode needs memory they all share. On a network drive, pass `wal=False`, and don't let several processes use the file at once: SQLite's file locking is unreliable on many network file systems.
- **Extra files while open.** A file database gets `-wal` and `-shm` files next to it, which SQLite removes when the last connection closes. To back up or copy a store, close every connection first, or copy all three files together. More in [WAL.md](doc/WAL.md).
- **One connection per thread.** A `Connection` has no locking of its own, so don't use one from several threads at once. Separate connections and processes can share a file.
- **Not a cache manager.** There's no expiry, size limit or eviction; [diskcache](https://github.com/grantjenks/python-diskcache) has those.
- **Tables hold plain values:** `int`, `float`, `str`, `bytes`, `bool` and `None`. Put other objects in a shelve.
- **Compression takes most of the time when filling a shelf.** `update()` batches its SQL, but each value is still pickled and gzip-compressed. Document shelves and tables skip that, so they fill faster.

## Comparison

How sqlite-store compares with Yelp's sqlite3dbm, Python's `dbm.sqlite3`, sqlitedict and diskcache:

| Feature | sqlite-store | Yelp | stdlib `dbm.sqlite3` | sqlitedict | diskcache |
|---|---|---|---|---|---|
| Full dict API | ✅ | ✅ | ✅ (via `shelve`) | ✅ | ✅ |
| Typed values (`SqliteShelve[MyType]`) | ✅ | ❌ | ❌ | ❌ | ❌ |
| Several tables in one file | ✅ | ❌ | ❌ | ✅ | ❌ |
| Built-in compression | ✅ gzip | ❌ | ❌ | Do-it-yourself | ✅ (JSON + zlib option) |
| Choose per-write or batched commits | Batched only | Per-write only | Per-write only | ✅ either | Per-write, plus `transact()` |
| Safe with several threads | ❌ (one connection per thread) | ❌ | ❌ | ✅ (one background writer thread) | ✅ |
| Safe with several processes | ✅ Basic (WAL mode, configurable wait) | ❌ | Basic | Basic | ✅ (designed for it) |
| Atomic insert-if-absent | ✅ `acquire()` | ❌ | ❌ | ❌ | ✅ `add()` |
| Query by value | ✅ `table()`: comparisons, `&` `\|` `~`, arithmetic, ranges ([table.md](doc/table.md)); `documents().find()`: equality on JSON fields ([json.md](doc/json.md)) | ❌ | ❌ | ❌ | Tags only |

[Read more in COMPARISON.md](COMPARISON.md): the full 18-row feature table, including what the others have and sqlite-store doesn't, what each library is, a detailed side-by-side with Yelp's sqlite3dbm, fixed problems, known gaps and the roadmap.

## License

Apache-2.0; see [LICENSE](LICENSE). Release notes are on the [Releases page](https://github.com/kfkelvinng/sqlite-store/releases).
