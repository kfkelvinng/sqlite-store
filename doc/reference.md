# Reference

- [Requirements](#requirements)
- [Connection options](#connection-options)
- [Opening shelves and tables](#opening-shelves-and-tables)
- [Errors to expect](#errors-to-expect)
- [Threads](#threads)
- [Limitations](#limitations)

The operations of each store are in [json.md](json.md) and [table.md](table.md). A shelf has the same methods as a dict, plus [`acquire()`](acquire.md) and [`build_dictionary()`](compression.md).

## Requirements

- **Python 3.9 or later,** and only its standard library.
- **SQLite 3.24 or later** for `acquire()` and for replacing values in a shelf while looping over it (on older versions, that loop may never end), and **3.33 or later** to open stores read-only. Check with `python -c "import sqlite3; print(sqlite3.sqlite_version)"`.
- **SQLite's JSON functions** are optional. Without them, `documents().find()` filters in Python, and documents have no `create_index()` or joins on a field ([json.md](json.md)).
- **Type hints** are visible to type checkers from 0.2.3. mypy skips earlier releases with an `import-untyped` error.

To get the latest code from GitHub, `pip install git+https://github.com/kfkelvinng/sqlite-store`, or drop the `sqlite_shelve` folder into your project.

## Connection options

| `Connection(...)` | Default | What it does |
|---|---|---|
| `path_str` | `":memory:"` | The database file, created if it doesn't exist. Without one, the store lives in memory and is gone when closed. |
| `mode` | `"rw"` | `"r"` opens an existing file read-only; writes then raise `sqlite3.OperationalError`. |
| `timeout` | `5.0` | Seconds to wait for another connection's write lock before raising `sqlite3.OperationalError("database is locked")`. |
| `wal` | `True` | Puts file databases in write-ahead-log mode, so readers never block a writer's commit. The setting is stored in the file. Use `False` on network drives, where WAL doesn't work. Why and how: [WAL.md](WAL.md). |
| `sql_json` | `None` | For document shelves: `None` uses SQLite's JSON functions when it has them, `False` always filters in Python, and `True` requires them. |
| `log_sql` | `False` | Logs every statement to the `sqlite_shelve` logger at `DEBUG` level. |

Writes are saved by `conn.flush()`, `conn.close()` or the end of a `with` block.

## Opening shelves and tables

Each method takes a name and an optional `mode`, and creates the table if it isn't there yet. Any non-empty string works as a name, such as `"my-data"`, except ones starting with `sqlite_`, which SQLite reserves, and `_shelve_dictionaries`, where [compression dictionaries](compression.md) are kept. SQLite ignores upper and lower case in names. Use a different name for each one in a file.

| Method | Name if you leave it out | What it opens |
|---|---|---|
| `conn.shelve(name, mode="rw", compresslevel=6, compression="gzip")` | `SHELVE` | A dict of pickled, compressed values |
| `conn.documents(name, mode="rw")` | `DOCUMENTS` | A dict of JSON documents you can query by field |
| `conn.table(name, mode="rw")` | `ROWS` | Rows of columns you can query |

`mode="r"` opens one shelf or table read-only: writing to it raises an error, and so does opening one that doesn't exist. Other shelves in the file, and the same shelf opened again without `mode="r"`, can still be written. To make the whole file read-only, use `Connection(path, mode="r")`.

`compression` is the format for the values a shelf stores: `"gzip"`, `"zlib"`, `"bz2"`, `"xz"`, `"zstd"`, `"lz4"` or `"brotli"`. [Which compression to choose](compress_lib.md) compares them, with the levels each one has. Any shelf reads them all.

`compresslevel` is how hard gzip works on the values a shelf stores: 1 is fastest, 9 is smallest, and 0 doesn't compress. It applies only to values stored through that shelf and isn't saved in the file, so pass it each time you open the shelf to write. On real files (Python source, C headers, JSON, compiled libraries), level 6 compressed about 2 to 3 times faster than level 9, and the result was 0.3 to 2.3% larger. Before 0.4.0, shelves always used level 9. For many small, similar values, [share a dictionary](compression.md) instead.

## Errors to expect

| When | What's raised |
|---|---|
| Reading or deleting a key that isn't there | `KeyError` |
| Another connection holds the write lock for longer than `timeout` | `sqlite3.OperationalError`: database is locked |
| Opening a file that doesn't exist with `Connection(path, mode="r")` | `sqlite3.OperationalError`: unable to open database file |
| Writing through a read-only connection, or opening a table that doesn't exist on one | `sqlite3.OperationalError`: attempt to write a readonly database |
| Writing to a shelf or table opened with `mode="r"` | `sqlite3.OperationalError`, naming the shelf or table |
| Opening a table that doesn't exist with `mode="r"`, as in `conn.shelve("name", mode="r")` | `TableNotFoundError`, naming the missing table. It's a kind of `AssertionError`, which versions before 0.4.1 raised. |
| Using `compression="zstd"`, `"lz4"` or `"brotli"`, or reading such a value, without its package | `ImportError`, saying what to install |
| Reading a value whose [compression dictionary](compression.md) isn't in the file | `DictionaryNotFoundError`, naming the shelf |
| Opening a file that isn't a SQLite database | `sqlite3.DatabaseError`: file is not a database |
| Storing a value that isn't JSON in a document shelve, or isn't a plain value in a table | `TypeError`; for `NaN` and `Infinity` in a document, `ValueError` |
| Needing SQLite's JSON functions when it has none (`sql_json=True`, or a document shelve's `create_index()` or `field()`) | `JsonUnavailableError` |

## Threads

**Give each thread its own `Connection`.** Then any number of threads can use the same file:

```python
from concurrent.futures import ThreadPoolExecutor
from sqlite_shelve import Connection

def save(url):
    html = f"<h1>{url}</h1>"                # download it here, before opening the connection
    with Connection("pages.db") as conn:    # this thread's own connection
        conn.shelve("pages")[url] = html    # saved when the block ends

with ThreadPoolExecutor(8) as pool:
    list(pool.map(save, [f"/{i}" for i in range(100)]))
```

- **Save soon after writing.** A connection holds SQLite's write lock from its first write until `flush()`, and the others wait up to `timeout` seconds for it.
- **For many small writes, keep the connection open** instead of opening one each time. Opening, storing and closing took about 10 ms on one Windows PC.
- **Threads speed up large values,** because Python lets several threads compress at once. Storing 60 texts of 294 KB, each saved by itself, took 1.04 s with one thread and 0.43 s with four.

**Or let one thread do all the storing.** This also works for an in-memory database, which belongs to one connection:

```python
from concurrent.futures import ThreadPoolExecutor
from sqlite_shelve import Connection

def download(url):
    return f"<h1>{url}</h1>"

urls = [f"/{i}" for i in range(100)]
with Connection() as conn, ThreadPoolExecutor(8) as pool:
    pages = conn.shelve("pages")
    for url, html in zip(urls, pool.map(download, urls)):  # downloads run in the pool
        pages[url] = html                                  # only this thread uses conn
```

In an asyncio program, [`AsyncConnection`](asyncio.md) does this for you.

### What goes wrong when threads share a connection

Python allows it, because a `Connection` is opened with `check_same_thread=False` so that it can be handed from one thread to another. But it has no lock for use by several at once. SQLite does each statement safely; the trouble is in operations that take several, when another thread gets in between. With 8 threads on one connection, in 0.8.1:

| What the threads do | Result |
|---|---|
| `append()` rows with new columns | Up to 180 of 480 rows missing, with errors such as `duplicate column name` and `another row available` |
| `update()` | Up to 4,992 of 8,000 values missing, with errors such as `bad parameter or other API misuse` |

- **It can seem fine for a while.** Two of the six `append()` runs lost nothing.
- **Values can be lost with no error.** All the threads share one transaction. Deleting something that isn't there rolls back to release the write lock, which also discards a value that another thread has just stored.
- **`shelf["n"] += 1` can lose counts,** because it is a read and then a write. Separate connections don't prevent that either: use [`acquire()`](acquire.md) to claim work, or let one thread do the counting.

## Limitations

- **Writes are saved in batches.** Nothing is on disk until `flush()` (or `acquire()`, which saves at once), so a crash loses the writes since the last one. There's no per-write commit option.
- **Don't add keys to a shelf while looping over its `items()` or `values()`,** or a document shelf's `find()`. New keys go at the end, so the loop can reach them too and never finish. The same goes for deleting a key and adding it back. Loop over `list(shelf)`, or write to another shelf. Replacing the values of existing keys is safe: they keep their place, as in a dict, and the loop visits each key once. If you replace a value the loop hasn't reached yet, it may give you the old one or the new one.
- **No `writeback`.** Change a value, then assign it back, as in the [shelve example](../README.md#shelf-coming-from-pythons-shelve).
- **One machine only.** Processes can share a file only on the same machine, because WAL mode needs memory they all share. On a network drive, pass `wal=False`, and don't let several processes use the file at once: SQLite's file locking is unreliable on many network file systems.
- **Extra files while open.** A file database gets `-wal` and `-shm` files next to it, which SQLite removes when the last connection closes. To back up or copy a store, close every connection first, or copy all three files together. More in [WAL.md](WAL.md).
- **One connection per thread.** Using a file from several threads is safe when each opens its own `Connection`. Don't use one from several threads at once: writes can fail or be lost. See [Threads](#threads).
- **Calls block.** In an asyncio program, use [`AsyncConnection`](asyncio.md), which keeps them off the event loop.
- **Not a cache manager.** There's no expiry, size limit or eviction; [diskcache](https://github.com/grantjenks/python-diskcache) has those.
- **Tables hold plain values:** `int`, `float`, `str`, `bytes`, `bool` and `None`. Put other objects in a shelve.
- **Compression takes most of the time when filling a shelf.** `update()` batches its SQL, but each value is still pickled and gzip-compressed. A lower `compresslevel` helps with large values. Document shelves and tables skip that, so they fill faster.
