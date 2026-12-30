# Proposal: share one connection between threads

**Status: proposal, not built.** For [#65](https://github.com/kfkelvinng/sqlite-store/issues/65). Updated for 0.8.1, after [`AsyncConnection`](asyncio.md) was added in [#72](https://github.com/kfkelvinng/sqlite-store/pull/72).

Today, each thread needs its own `Connection`, or an asyncio program uses [`AsyncConnection`](#what-asyncconnection-changes). This proposes making one `Connection` safe to share, by giving it a lock:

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
- [What AsyncConnection changes](#what-asyncconnection-changes)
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

**Still true in 0.8.1.** Repeating the first two tests three times each on Python 3.9 and 3.11, up to 180 of 480 rows and up to 4,992 of 8,000 values were missing. Two of the three `append()` runs on 3.9 lost nothing, so a program can seem fine for a while. A shorter version of the silent-loss test lost 9 of about 150,000 values on 3.11 and 1 of about 75,000 on 3.9, before errors stopped its threads.

## The options

| | One lock on the connection | A hidden connection per thread | One background writer thread | One worker thread and `run()` |
|---|---|---|---|---|
| Used by | – | [diskcache](https://github.com/grantjenks/python-diskcache) | [sqlitedict](https://github.com/piskvorky/sqlitedict) | [`AsyncConnection`](asyncio.md), for asyncio |
| The example above | ✅ Works | ❌ `database is locked`: each thread's unflushed write blocks the others | ✅ Works | Works once `fetch()` stores through `run()` |
| `conn.flush()` in the main thread | ✅ Saves every thread's writes | ❌ Saves only its own | ✅ Saves everything, after waiting for the queue | Not needed: each `run()` saves by itself |
| In-memory databases | ✅ | ❌ Each thread would see its own empty one | ✅ | ✅ |
| A write that fails | ✅ Raises where it happened | ✅ Raises where it happened | ❌ Raises later, somewhere else | ✅ Raises where it happened, and undoes the whole function |
| Reading what you just stored | ✅ | ✅ in the same thread | Has to wait for the queue | ✅ |
| Steps that belong together | With `exclusive()` | ❌ | ❌ | ✅ Always |
| Several threads reading from SQLite at once | ❌ They take turns | ✅ | ❌ They take turns | ❌ They take turns |
| Several threads compressing at once | ✅ | ✅ | Depends on where it compresses | ❌ All on the worker thread |

**Recommended, if a connection is to be shared: one lock.** It is the only one where ordinary code such as `pages[url] = html` is right in any thread. A connection per thread works for diskcache because it saves every write at once. sqlite-store saves when you call `flush()`, which is what makes it fast at many small writes.

A connection per thread stays available to anyone who opens one in each thread, as now. That is still the better choice for threads that mostly run long queries.

## What AsyncConnection changes

`AsyncConnection` was built after this proposal was first written. It answers the same problem for asyncio, without a lock: one thread owns the connection, and `await db.run(function)` does the work there.

**The same design would work for threads.** In a test with a small version of it, 4 threads adding 1 to the same number 500 times each gave 2,000, and 8 threads calling `append()` with new columns lost none of 480 rows. But threads gain less from it than asyncio does. Storing the same 60 texts of 294 KB, saving after each one:

| Threads | One worker thread and `run()` | A connection for each thread, as now |
|---|---|---|
| 1 | 1.26 s | 1.04 s |
| 2 | 0.97 s | 0.52 s |
| 4 | 0.97 s | **0.43 s** |

Each `run()` also costs about 0.08 ms to hand over, against 0.017 ms to store a small value directly. (Python 3.11, on the PC used below. These texts aren't the ones in [What it costs](#what-it-costs), so don't compare the two tables.)

**If the lock is built:**

- **`AsyncConnection` stays as it is.** It uses one thread, so it doesn't need the lock, but would pay its small cost.
- **`asyncio.to_thread()` with a shared connection would stop losing data.** `AsyncConnection` would still be the one to recommend, because each `run()` saves or undoes only its own work, while everything sharing a plain connection shares one transaction.
- **The lock has to cover `AsyncConnection`'s rollback too.** It undoes a failed function directly on the SQLite connection.
- **`exclusive()` and `run()` would differ.** Both keep steps together, but `run()` also saves them, or undoes them after an error. `exclusive()` does neither. See [decision 3](#decisions-to-make).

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

The prototype was made before 0.7.0. The compression formats, `AsyncConnection` and the change to how values are replaced ([#75](https://github.com/kfkelvinng/sqlite-store/pull/75)) came later, and there are now 461 tests, so it would have to be redone and measured again.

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

1. **Is it still needed?** The docs now say that it's safe when each thread opens its own connection ([#69](https://github.com/kfkelvinng/sqlite-store/pull/69)), and asyncio has `AsyncConnection`. What's left is sharing one connection, or an in-memory store, between threads. Recommended: wait until someone needs that, because every program would pay for the lock.
2. **Always on?** Recommended: yes. An option such as `Connection(path, threads=True)` would save a few microseconds for others, but people would find out they needed it by losing data.
3. **Is `exclusive()` the right name, and should it save?** `conn.lock()` is shorter, but suggests that it locks the file. Saving at the end and undoing after an error would match `run()`, but it would also save or undo what other threads have written and not yet flushed. Recommended: keep the name, and don't save.
4. **Fix the silent loss first?** Sharing a connection isn't supported today, so it could wait for the lock, which fixes it. Recommended: do it all in one PR.

If you agree, that PR would add the lock, `exclusive()`, tests for each case above, and change "✅ With one connection per thread" to "✅" in the README and [COMPARISON.md](../COMPARISON.md). It would also update the advice on threads in [reference.md](reference.md#limitations) and [asyncio.md](asyncio.md#things-to-watch).
