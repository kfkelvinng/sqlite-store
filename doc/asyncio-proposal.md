# Proposal: use sqlite-store from asyncio

**Status: proposal, not built.** [Using it today](#using-it-today) works without any change to the library.

An asyncio program runs its tasks on one thread, the event loop. sqlite-store's calls are ordinary blocking ones, so while one waits for the disk or compresses a large value, every other task stops. This proposes a small class that does the work on a thread of its own:

```python
from sqlite_shelve import AsyncConnection   # proposed

def save(conn, url, html):                  # an ordinary function, using the ordinary API
    conn.shelve("pages")[url] = html

async with AsyncConnection("pages.db") as db:
    await db.run(save, "/home", "<html>...")
```

`run()` is the only new method to learn. Shelves, documents, tables, joins and everything added later work inside it as they are.

- [What goes wrong today](#what-goes-wrong-today)
- [Using it today](#using-it-today)
- [The options](#the-options)
- [How it would work](#how-it-would-work)
- [What it costs](#what-it-costs)
- [Decisions to make](#decisions-to-make)

## What goes wrong today

**Calling it directly stops the event loop.** The longest time that other tasks had to wait:

| What one task does | Called directly | On its own thread |
|---|---|---|
| Stores five texts of 1.2 MB | about 0.55 s | 0.03 s or less |
| Writes while another process holds the write lock for 1 s | **1 s** | 0.02 s |

The second one is the real danger. A write waits up to 5 seconds for the lock by default, and the whole program would stop with it. (About 0.015 s is the shortest wait this test can see on Windows.)

For a small value the pause is well under a millisecond, so a script with one user may not need any of this.

**`asyncio.to_thread()` with a shared connection loses data.** It looks like the obvious fix, but it uses several threads, and [one connection isn't safe to share](reference.md#limitations). 400 tasks that each stored a value and appended a row gave between 12 and 207 errors in three runs. In the worst one, more than half of the rows were missing.

## Using it today

Give the connection a pool of exactly one thread, and do everything there:

```python
import asyncio
from concurrent.futures import ThreadPoolExecutor
from sqlite_shelve import Connection

def save(conn, url, html):
    conn.shelve("pages")[url] = html
    conn.flush()

def count(conn):
    return len(conn.shelve("pages"))

async def main():
    loop = asyncio.get_running_loop()
    with ThreadPoolExecutor(max_workers=1) as thread:      # one thread, so one step at a time
        conn = await loop.run_in_executor(thread, Connection, "pages.db")
        try:
            await asyncio.gather(*(
                loop.run_in_executor(thread, save, conn, f"/{i}", "<html>") for i in range(100)))
            print(await loop.run_in_executor(thread, count, conn))   # 100
        finally:
            await loop.run_in_executor(thread, conn.close)

asyncio.run(main())
```

This follows the rule of one connection per thread: here there is one of each. The proposed class is this, made shorter and harder to get wrong.

## The options

| | One thread and `run()` | An async version of every method | A connection for each task |
|---|---|---|---|
| Looks like | `await db.run(save, url, html)` | `await pages.set(url, html)` | `asyncio.to_thread(...)`, opening a file each time |
| New code | About 30 lines | Every method of shelves, documents, tables and joins, twice | None |
| `pages[url] = html`, `for row in table` | ✅ Work inside the function | ❌ Python has no `await` for assignment, so they need new names | ✅ Work inside the function |
| Read, change and write back in one step | ✅ Nothing gets in between | ❌ Another task can get in at each `await` | ❌ Another task can get in between |
| In-memory databases | ✅ | ✅ | ❌ Each would see its own empty one |
| Several reads at once | ❌ They take turns | ❌ They take turns | ✅ |

**Recommended: one thread and `run()`.** It is the smallest, and the only one where a step such as `counts["n"] += 1` is safe between tasks. In a test, 500 tasks each adding 1 to the same number gave 500.

Another package, such as [aiosqlite](https://github.com/omnilib/aiosqlite), would also work by running SQLite on a separate thread. It would add a dependency, and the library would still need an async version of every method.

## How it would work

- **`AsyncConnection(...)`** takes the same arguments as `Connection`, and opens it on a new thread when `async with` starts.
- **`await db.run(function, *args)`** calls `function(conn, *args)` on that thread and returns its result. Calls run one at a time, in order.
- **Each `run()` saves by itself.** It flushes when the function returns. If the function raises an error, its unsaved writes are undone and the `await` raises the same error. Otherwise, one task's `flush()` would save another task's half-finished work.
- **Cancelling a task doesn't stop a function that has already started.** Python can't interrupt a thread, so its writes are still saved.
- **Return plain results, not live ones.** `list(rows)` is fine. A query or an iterator that hasn't been read yet would run on the event loop, on the wrong thread.

It doesn't depend on the [lock proposal](https://github.com/kfkelvinng/sqlite-store/pull/67), because only one thread ever uses the connection.

## What it costs

| | Time |
|---|---|
| Handing work to the thread and back | about 0.25 ms |
| Reading one small value for each `run()` | about 0.4 ms |
| Reading 1,000 small values in one `run()` | 0.03 to 0.07 ms each |
| Storing one small value for each `run()`, saved each time | about 2 ms |

So put related work in one function, not one `run()` for each value. Programs that don't use asyncio pay nothing.

Measured with a throwaway prototype on one Windows PC, with Python 3.9, 3.11 and 3.14. Linux, macOS and other event loops such as uvloop weren't tested.

## Decisions to make

1. **Is it worth adding, or is the recipe enough?** The class saves about ten lines, and makes the safe way the easy one. A first step could be to put only the recipe in the README.
2. **Should each `run()` save by itself?** Recommended: yes. It differs from `Connection`, where nothing is saved until `flush()`, but tasks that share a connection can't tell whose writes they are saving.
3. **Is `run()` the right name?** `call()` is an alternative.
