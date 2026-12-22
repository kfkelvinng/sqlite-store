# WAL mode

`Connection` puts every file database in SQLite's [write-ahead log (WAL)](https://www.sqlite.org/wal.html) mode when it opens it. This page explains what that is, why sqlite-store does it, what it changes for you, and the decisions behind how it's done.

## What WAL is

SQLite can keep a database safe during a write in two ways:

- **Rollback journal** (SQLite's default). Before changing a page of the database file, SQLite copies the old page to a `-journal` file. A commit changes the database file in place. While that happens, nobody else may read it, so a writer has to wait for every reader to finish before it can commit.
- **Write-ahead log.** SQLite leaves the database file alone and appends changed pages to a `-wal` file. A commit is a marker at the end of that log. Readers keep reading the version that was committed when their read began, from the database file plus the log. From time to time, a *checkpoint* copies the log back into the database file.

So in WAL mode, readers don't block a writer, and a writer doesn't block readers. There is still only **one writer at a time**.

## Why sqlite-store uses it

sqlite-store is meant to let several processes share one file. That's the main point of `acquire()` ([acquire.md](acquire.md)): workers claim jobs in one file and save results as they go.

With a rollback journal, that broke down. Before 0.2.0, two connections on one file could lock each other out: a write failed with `database is locked`, and the failed write left a transaction open that then made the *other* connection's commit fail too ([COMPARISON.md](../COMPARISON.md#1-two-writers-can-lock-each-other-out)). [PR #4](https://github.com/kfkelvinng/sqlite-store/pull/4) fixed this with four changes together: WAL mode, a configurable `timeout`, rolling back a write that failed to start, and `acquire()` committing at once.

WAL is what lets a process keep reading, or iterating over a shelf, while another process commits. Each reader sees a consistent snapshot, and a commit is visible to the next read that starts after it.

## What it means for you

- **Two more files appear beside the database while it's open:** `store.db-wal` (the log) and `store.db-shm` (a small shared-memory index of the log). When the last connection closes cleanly, SQLite runs a last checkpoint and deletes both. They can be left behind if a process exits without closing; the next connection uses them and nothing is lost. To copy or back up the database, close every connection first, or copy all three files together. A copy of `store.db` alone can be missing recent commits.
- **Writers still take turns.** A second writer waits up to `timeout` seconds (default 5) for the first one's commit, then raises `sqlite3.OperationalError: database is locked`. Keep write transactions short: call `flush()` when a unit of work is done.
- **The mode is stored in the file.** Once a file is in WAL mode it stays there, for every connection, including ones from other programs. `wal=False` only skips switching the file to WAL; it doesn't switch an existing WAL file back. To go back to a rollback journal, run `PRAGMA journal_mode=DELETE` on a connection while no other connection has the file open.
- **Network drives:** WAL needs memory that every process using the file can share, which network file systems (SMB, NFS) don't provide. All processes must be on the same machine. For a file on a network drive, pass `wal=False` the first time you open it.
- **Read-only opens** (`mode="r"`) never change the journal mode. They can read a WAL file, but SQLite still needs its `-wal` and `-shm` files: they must already be there, or the directory must be writable so SQLite can create them. This needs SQLite 3.22 or later ([details](https://www.sqlite.org/wal.html#read_only_databases)).
- **In-memory databases** (`Connection()` with no path) are never switched. Only one connection can see them, so WAL would bring nothing.

## Decisions

### 1. WAL is on by default

**Decision:** every read-write `Connection` on a file switches it to WAL, unless `wal=False`.

**Why:** sharing one file between processes is a main use of sqlite-store. Most users never think about journal modes, and the default rollback journal fails in exactly the case they care about. Other libraries built for this, such as [diskcache](https://github.com/grantjenks/python-diskcache), also use WAL.

**Alternative rejected:** leaving the default and documenting WAL as an option. People would find out only when their workers failed with `database is locked`.

### 2. An opt-out flag, not detection

**Decision:** `wal=False` is the opt-out, for network drives and for files other programs need in rollback mode.

**Why:** SQLite can't reliably tell whether a file is on a network drive, and guessing wrong either loses the benefit or uses WAL where it doesn't work. The person opening the file knows.

### 3. Switch on every open, not only when creating the file

**Decision:** `Connection` checks the mode every time it opens a file.

**Why:** a file may have been made by an older version of sqlite-store, by another program, or with `wal=False` before. Checking costs one `PRAGMA journal_mode` query, and on a file already in WAL mode nothing more happens (see decision 5).

### 4. Opening retries the switch until `timeout` runs out

**Decision:** if switching to WAL fails with `database is locked`, `Connection` retries until `timeout` runs out ([PR #24](https://github.com/kfkelvinng/sqlite-store/pull/24)).

**The problem it fixes:** when several processes opened the same new file at once and began writing, one could fail while opening, at `PRAGMA journal_mode=WAL`, with `database is locked`. This happened even with `timeout=5.0`, and only while the file was still in rollback mode.

**Why the timeout didn't cover it:** switching to WAL rewrites the file's header, so it needs the write lock. SQLite asks for that lock while already holding a read lock on the file. If another connection holds the write lock at that moment, waiting could deadlock: that connection can't commit until this one drops its read lock, and this one would be waiting for that connection's write lock. So in that case SQLite returns `SQLITE_BUSY` at once without calling the busy handler that `timeout` sets. The [`sqlite3_busy_handler` docs](https://www.sqlite.org/c3ref/busy_handler.html) describe this case: when calling the busy handler could deadlock, SQLite returns `SQLITE_BUSY` instead, so the connection holding the read lock lets it go. Measured on SQLite 3.45.1: while another connection held a write lock on a rollback-mode file, `Connection(path, timeout=3)` failed after 1 ms.

Retrying after a short sleep is safe because by then this connection has given up its read lock, so the deadlock can't happen.

**Alternatives rejected:**

- *Create the file before starting the workers.* This worked, and was the workaround in the `acquire()` example. But every user had to know to do it, and it only helped when one process could set up the file before the others started.
- *A larger `timeout`.* It doesn't help: SQLite never waits in this case.
- *Ignore the error and carry on in rollback mode.* The connection would quietly lose what WAL gives it, and the file would end up in WAL mode anyway as soon as another process switched it.

### 5. Skip the switch when the file is already in WAL mode

**Decision:** `Connection` first asks `PRAGMA journal_mode` and does nothing more if the answer is `wal`.

**Why:** once one process has switched a file, the others don't need the write lock, so they can't hit the problem in decision 4. Opening an existing WAL file, which is the usual case, stays a single read.

### 6. How the retry waits

**Decision:** sleep 1 ms after the first failure, double the wait after each one up to 50 ms, and stop when the next sleep would pass `timeout`. Then raise the original `sqlite3.OperationalError`.

**Why:** the lock is usually held for one short write transaction, so the first retries come quickly. The 50 ms cap keeps a long wait from polling a busy file too often, while still opening soon after the lock is free. Honouring `timeout` means opening behaves like any other write: it waits up to `timeout` seconds, then fails with the error you'd expect. `timeout=0` still tries once.

### 7. Retry only on "database is locked", recognised by its message

**Decision:** only `OperationalError`s whose message contains `database is locked` (SQLite's `SQLITE_BUSY`) are retried. Any other error, such as a disk I/O error or a file that isn't a database, is raised at once.

**Why the message:** `sqlite3.OperationalError.sqlite_errorcode` exists only from Python 3.11, and sqlite-store supports Python 3.9 and later. SQLite's message for `SQLITE_BUSY`, which Python passes on, is `database is locked` in every version.

### 8. SQLite's own settings are left alone

**Decision:** sqlite-store doesn't change `synchronous` or checkpointing.

- `synchronous` stays at SQLite's default, `FULL` in the Python builds tested. In WAL mode, `NORMAL` would make commits faster, but a power cut could then lose the last few commits. sqlite-store promises that what you `flush()` is saved, so that a script can crash and pick up where it left off. That needs `FULL`.
- Checkpoints run automatically: SQLite copies the log back into the database once it passes 1,000 pages (about 4 MB), and when the last connection closes. A process that keeps a read open for a long time can stop the log from being reset, so long-lived readers should end their reads, by finishing an iteration, between units of work.
