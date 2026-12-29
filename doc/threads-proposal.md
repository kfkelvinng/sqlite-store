# Proposal: share one connection between threads

**Status: proposal, not built.** For [#65](https://github.com/kfkelvinng/sqlite-store/issues/65).

Today, each thread needs its own `Connection`. This proposes making one `Connection` safe to share, by giving it a lock:

```python
from concurrent.futures import ThreadPoolExecutor

with Connection("pages.db") as conn:
    pages = conn.shelve("pages")

    def fetch(url):
        pages[url] = download(url)      # from any thread

    with ThreadPoolExecutor(8) as pool:
        list(pool.map(fetch, urls))
```

Nothing has to be turned on, and existing code keeps working. The only new method is `conn.exclusive()`, for [steps that belong together](#steps-that-belong-together).

- [What goes wrong today](#what-goes-wrong-today)
- [The options](#the-options)
- [How the lock would work](#how-the-lock-would-work)
- [What it would guarantee](#what-it-would-guarantee)
- [What it costs](#what-it-costs)
- [Decisions to make](#decisions-to-make)

## What goes wrong today

SQLite itself is safe here: it was built with its own locking in both Pythons tested. The trouble is in operations that take several steps, when another thread gets in between them. With 8 threads sharing one connection:

| What the threads do | Result |
|---|---|
| `append()` rows with new columns | More than half of 480 rows missing, with errors such as `another row available` and `duplicate column name` |
| `update()` | 46% to 85% of 8,000 values missing, with errors such as `bad parameter or other API misuse` |
| Store or read single values | No problem seen |

**Values can also be lost with no error.** Deleting something that isn't there starts a transaction, finds nothing to delete, and rolls back to release SQLite's write lock. If another thread stores a value in between, the rollback discards it. With two threads storing values while a third called `clear()` on another, empty shelf, about 4,400 of 44,000 values were stored without an error and then missing. (Python was set to switch threads more often than usual, to make this show up within seconds.)

## The options

| | One lock on the connection | A hidden connection per thread | One background writer thread |
|---|---|---|---|
| Used by | – | [diskcache](https://github.com/grantjenks/python-diskcache) | [sqlitedict](https://github.com/piskvorky/sqlitedict) |
| The example above | ✅ Works | ❌ `database is locked`: each thread's unflushed write blocks the others | ✅ Works |
| `conn.flush()` in the main thread | ✅ Saves every thread's writes | ❌ Saves only its own | ✅ Saves everything, after waiting for the queue |
| In-memory databases | ✅ | ❌ Each thread would see its own empty one | ✅ |
| A write that fails | ✅ Raises where it happened | ✅ Raises where it happened | ❌ Raises later, somewhere else |
| Reading what you just stored | ✅ | ✅ in the same thread | Has to wait for the queue |
| Several threads reading from SQLite at once | ❌ They take turns | ✅ | ❌ They take turns |

**Recommended: one lock.** It is the only one where code that looks right is right. A connection per thread works for diskcache because it saves every write at once. sqlite-store saves when you call `flush()`, which is what makes it fast at many small writes.

A connection per thread stays available to anyone who opens one in each thread, as now. That is still the better choice for threads that mostly run long queries.

## How the lock would work

`Connection` gets one `threading.RLock`, used in three places:

1. **Every statement.** A small wrapper around the SQLite connection takes the lock to run a statement and to fetch its rows. All stores already go through that connection, so their queries don't change.
2. **Operations with several steps.** The whole step from start to finish is under the lock for writes and their rollback, deletes, `flush()`, `close()`, `acquire()`, `build_dictionary()` and adding columns to a table.
3. **Loops.** `for key, value in shelf.items()` holds the lock only while it fetches the next batch of up to 100 rows, never while your code runs. Batches start at one row, so a loop that stops early doesn't load much.

**Pickling and compressing happen outside the lock**, so threads can do them at the same time.

`update()` and `extend()` produce and store one row at a time. The prototype first tried 100 at a time, which is less work, but then a generator passed to `update()` could no longer read the values it had just stored. Two existing tests check that. Holding the lock for all of `update()` also works, but a generator that waits for another thread, such as a download pool, could then wait forever.

## What it would guarantee

- **Each call is complete on its own.** Threads can use shelves, documents, tables and joins from one connection, and no write is lost or half done.
- **All threads share one transaction.** `flush()` in any thread saves everything written so far by all of them. So does the end of a `with shelf:` block, and `acquire()`.
- **`update()` and `extend()` aren't one step.** Another thread can read or write between two of their rows.
- **A loop can see changes that other threads make while it runs,** as it can today with changes made inside the loop.

### Steps that belong together

A lock on each call can't protect a sequence of calls. `shelf["n"] += 1` is a read and then a write: with 4 threads adding 1 500 times each, the result was 464 instead of 2,000. This is true of a plain `dict` too. For that, hold the lock yourself:

```python
with conn.exclusive():       # other threads using conn wait here
    counts["n"] += 1         # 2,000, as expected
```

`exclusive()` only affects threads sharing the connection. It doesn't save anything, and doesn't lock out other processes. Don't wait for another thread inside it if that thread uses the connection, because neither could continue.

## What it costs

Measured on a prototype that passes all 374 existing tests on Python 3.9 and 3.11, and had no missing values or errors in any of the tests above. It adds 80 lines and removes 26.

Microseconds for each small value or row, in one thread:

| Operation | Today | With the lock |
|---|---|---|
| Store a value | 16 | 20 |
| Read a value | 15 | 17 |
| `update()`, per value | 15 | 20 |
| `update()` on documents, per value | 6.5 | 9.4 |
| Loop over `items()`, per value | 11 | 10 |
| `append()` a row | 19 | 32 |
| `extend()`, per row | 4.1 | 6.4 |
| Loop over a table, per row | 1.6 | 1.6 |

Every program would pay this, including ones with a single thread. It only shows with very small values.

**For large values, threads would make it faster.** Python lets several threads run gzip at once. Storing and reading 60 texts of 300 KB:

| Threads | Store | Read |
|---|---|---|
| 1 | 2.84 s | 0.13 s |
| 2 | 1.37 s | 0.07 s |
| 4 | 0.95 s | 0.05 s |

Measured on one Windows PC with 12 logical cores, best of several runs. Not tested: Linux, macOS, Python 3.12 and later, and builds of Python without the global lock (free-threaded).

## Decisions to make

1. **Always on?** Recommended: yes. An option such as `Connection(path, threads=True)` would save a few microseconds for others, but people would find out they needed it by losing data.
2. **Is `exclusive()` the right name?** `conn.lock()` is shorter, but suggests that it locks the file.
3. **Fix the silent loss first?** Sharing a connection isn't supported today, so it could wait for the lock, which fixes it. Recommended: do it all in one PR.

If you agree, that PR would add the lock, `exclusive()`, tests for each case above, and change the ❌ for "Safe with several threads" in the README and [COMPARISON.md](../COMPARISON.md).
