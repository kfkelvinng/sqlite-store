# Using sqlite-store from asyncio

An asyncio program runs its tasks on one thread, the event loop. sqlite-store's calls are ordinary blocking ones, so while one waits for the disk or compresses a large value, every other task stops. `AsyncConnection` does the work on a thread of its own instead:

```python
import asyncio
from sqlite_shelve import AsyncConnection

def save(conn, url, html):               # an ordinary function, using the ordinary API
    conn.shelve("pages")[url] = html

def count(conn):
    return len(conn.shelve("pages"))

async def main():
    async with AsyncConnection("pages.db") as db:
        await asyncio.gather(*(db.run(save, f"/{i}", "<html>") for i in range(100)))
        print(await db.run(count))       # 100

asyncio.run(main())
```

It's new in 0.8.0. With earlier versions, use a `ThreadPoolExecutor` with one worker, and open, use and close the `Connection` only there.

- [How run() works](#how-run-works)
- [Put related steps in one function](#put-related-steps-in-one-function)
- [Things to watch](#things-to-watch)
- [What it costs](#what-it-costs)
- [Why it works this way](#why-it-works-this-way)

## How run() works

`AsyncConnection` takes the same arguments as [`Connection`](reference.md), and opens it when `async with` starts. It has one method:

**`await db.run(function, *args, **kwargs)`** calls `function(conn, *args, **kwargs)` on the connection's thread and returns its result. Shelves, documents, tables and joins all work inside the function as they do anywhere else, so sync and async programs can share the same functions.

| When | What happens |
|---|---|
| Several tasks call `run()` | The functions run one at a time, in order. |
| The function returns | Its writes are saved. There is no need to call `flush()`. |
| The function raises an error | Its writes are undone, and `await` raises the same error. Anything it saved itself with `conn.flush()` stays. |
| The function returns a shelf, a table, an iterator, or a query that hasn't been read | `TypeError`, and its writes are undone. It would do its work on the event loop. Return a finished result, such as `list(rows)`. |
| You pass an `async def` function | `TypeError` |
| You call `run()` outside `async with` | `RuntimeError` |

## Put related steps in one function

Nothing gets in between the steps of one function, so this counts correctly however many tasks call it:

```python
import asyncio
from sqlite_shelve import AsyncConnection

def add_visit(conn, url):
    visits = conn.shelve("visits")
    visits[url] = visits.get(url, 0) + 1

async def main():
    async with AsyncConnection() as db:      # in memory
        await asyncio.gather(*(db.run(add_visit, "/home") for _ in range(500)))
        print(await db.run(lambda conn: conn.shelve("visits")["/home"]))  # 500

asyncio.run(main())
```

Reading in one `run()` and writing in another would lose visits, because other tasks run in between.

That covers the tasks that share this `AsyncConnection`. Another process can still write between a function's read and its first write, as with any `Connection`.

## Things to watch

- **Cancelling a task doesn't stop a function that has started.** Python can't interrupt a thread, so the function finishes and its writes are saved. One that is still waiting its turn never runs. The same goes for a timeout, such as `asyncio.wait_for()`.
- **A slow function holds up the others.** That includes one waiting for another process to release the write lock, which takes up to `timeout` seconds (5 unless you set it). The event loop keeps running, but later `run()` calls wait.
- **Don't keep `conn` or a shelf for use outside the function.** They belong to that thread.
- **Don't use `asyncio.to_thread()` with a shared `Connection`.** It uses several threads, and [one connection isn't safe to share](reference.md#what-goes-wrong-when-threads-share-a-connection). In three test runs, 400 tasks that each stored a value and appended a row gave between 12 and 207 errors. In the worst one, more than half of the rows were missing.

## What it costs

The longest time that other tasks had to wait:

| What one task does | `Connection`, called directly | `AsyncConnection` |
|---|---|---|
| Stores five texts of 1.2 MB | about 0.5 s | 0.02 s |
| Writes while another process holds the write lock for 1 s | **1 s** | 0.02 s |

About 0.015 s is the shortest wait this test can see on Windows.

| | Time |
|---|---|
| Handing work to the thread and back | about 0.25 ms |
| Reading one small value for each `run()` | about 0.4 ms |
| Reading 1,000 small values in one `run()` | 0.03 to 0.07 ms each |
| Storing one small value for each `run()`, saved each time | about 2 ms |

So put related work in one function, not one `run()` for each value. Programs that don't use asyncio pay nothing: the library doesn't even import it.

Measured on one Windows PC, with Python 3.9, 3.11 and 3.14.

## Why it works this way

- **No async version of every method.** SQLite has no async mode, so every async SQLite library runs blocking calls on a thread. Methods such as `await pages.get(url)` would repeat the whole API, and other tasks could get in between two of them. Python also has no `await` for `pages[url] = html`.
- **One thread, not several.** A connection isn't safe to share between threads. It also means that in-memory databases work, and that reads take turns.
- **All the compressing happens on that thread too,** so more tasks don't store large values faster. In a test of the same design with ordinary threads, storing 60 texts of 294 KB from four of them took 0.97 s, against 0.43 s when each had its own `Connection`. If that matters more than sharing one connection, use [a connection for each thread](reference.md#threads), through `asyncio.to_thread()`.
- **Each `run()` saves by itself,** unlike `Connection`, where nothing is saved until `flush()`. Otherwise one task's `flush()` would save another task's half-finished work.
