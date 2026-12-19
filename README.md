# A Shelve and Document Store backed by Sqlite3

A typed, dict-like store on top of SQLite, with no external dependencies. Each shelve is a table, so one file can hold many.

## Install

Drop `sqlite_shelve.py` into your project (or add this repo as a git submodule), or install with pip:

```
pip install git+https://github.com/kfkelvinng/sqlite-store
```

## Usage

```python
from sqlite_shelve import Connection, SqliteShelve

# Writes are saved on flush(), close() or leaving the with block
with Connection("store.db") as conn:
    users: SqliteShelve[dict] = conn.shelve("users")  # one table per shelve
    users["alice"] = {"age": 30, "tags": ["admin"]}
    users.update(bob={"age": 25})

    print(users["alice"]["age"])          # 30
    print(users.get("carol", "missing"))  # missing
    print(sorted(users))                  # ['alice', 'bob']

    # acquire() inserts only if the key is absent and saves at once,
    # so exactly one process wins
    jobs = conn.shelve("jobs")
    if jobs.acquire("nightly-report", "worker-1"):
        print("worker-1 runs the report")

# Several processes can share the file; wait up to 30 s for another writer
with Connection("store.db", timeout=30) as conn:
    conn.shelve("users")["carol"] = {"age": 41}

with Connection("store.db", mode="r") as conn:
    print(len(conn.shelve("users", mode="r")))  # 3
```

## Documents

Document shelves store values as JSON text, so you can find documents by field. They work on every SQLite, using its JSON functions and indexes when available:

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

See [json.md](json.md) for queries, indexes and how it works without JSON support.

## Comparison

| Feature | sqlite-store | Yelp | stdlib `dbm.sqlite3` | sqlitedict | diskcache |
|---|---|---|---|---|---|
| Full dict API | ✅ | ✅ | ✅ (via `shelve`) | ✅ | ✅ |
| Typed values (`SqliteShelve[MyType]`) | ✅ | ❌ | ❌ | ❌ | ❌ |
| Several tables in one file | ✅ | ❌ | ❌ | ✅ | ❌ |
| Built-in compression | ✅ gzip | ❌ | ❌ | Do-it-yourself | ✅ (JSON + zlib option) |
| Pluggable serializer (JSON etc., not just pickle) | ❌ | ❌ | ❌ | ✅ | ✅ |
| Open modes `r` / `w` / `c` / `n` | Partial (`rw` or read-only) | ✅ | ✅ | ✅ | n/a |
| Choose per-write or batched commits | Batched only | Per-write only | Per-write only | ✅ either | Per-write, plus `transact()` |
| Safe with several threads | Shares one connection, no locking | ❌ | ❌ | ✅ (one background writer thread) | ✅ |
| Safe with several processes | ✅ Basic (WAL mode, configurable wait) | ❌ | Basic | Basic | ✅ (designed for it) |
| Atomic insert-if-absent | ✅ `acquire()` | ❌ | ❌ | ❌ | ✅ `add()` |
| Atomic counters (`incr` / `decr`) | ❌ | ❌ | ❌ | ❌ | ✅ |
| Locks and semaphores across processes | Partial (`acquire()` commits at once, so it works as a one-shot claim) | ❌ | ❌ | ❌ | ✅ `Lock`, `RLock`, `BoundedSemaphore` |
| Expiry, size limits, LRU/LFU eviction | ❌ | ❌ | ❌ | ❌ | ✅ |
| Memoize decorator, queues, ordered index | ❌ | ❌ | ❌ | ❌ | ✅ |
| Batch get by many keys | ❌ | ✅ `get_many` | ❌ | ❌ | ❌ |
| Fast bulk `update` / `clear` | ❌ (one row at a time) | ✅ | ✅ | ✅ | ✅ |
| Query by value (document store) | ✅ `documents().find()`, in SQL or with a Python fallback ([json.md](json.md)) | ❌ | ❌ | ❌ | Tags only |
| Tests | 82 (pytest, CI on Linux and Windows) | 49 | CPython's tests | ✅ | Extensive |
| Package installs code | ✅ | ✅ | Built in | ✅ | ✅ |

[Read more in COMPARISON.md](COMPARISON.md): what each library is, a detailed side-by-side with Yelp's sqlite3dbm, fixed problems, known gaps and the roadmap.
