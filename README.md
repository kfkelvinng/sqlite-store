# sqlite-store

[![PyPI](https://img.shields.io/pypi/v/sqlite-store)](https://pypi.org/project/sqlite-store/)
[![Python](https://img.shields.io/pypi/pyversions/sqlite-store)](https://pypi.org/project/sqlite-store/)
[![Tests](https://github.com/kfkelvinng/sqlite-store/actions/workflows/tests.yml/badge.svg)](https://github.com/kfkelvinng/sqlite-store/actions/workflows/tests.yml)

**Keep Python objects, JSON documents and queryable rows in one SQLite file.** For scripts, notebooks and data pipelines that need to save their work without setting up a database. Standard library only.

![conn.shelve() stores any Python object, compressed, conn.documents() stores JSON you search by field, and conn.table() stores rows you filter by any condition, all in one SQLite file, store.db, that is crash-safe, works across processes and needs no other packages](doc/overview.svg)

```
pip install sqlite-store
```

Or skip pip: copy the [`sqlite_shelve`](sqlite_shelve) folder into your project. It needs only Python 3.9 or later.

The package is `sqlite-store`; the module you import is `sqlite_shelve`:

```python
from sqlite_shelve import Connection

with Connection("store.db") as conn:      # saved when the block ends
    cache = conn.shelve("cache")          # a dict for any Python object
    cache["page-1"] = {"tags": {"new"}, "size": (3, 4)}
    print(cache["page-1"])                # {'tags': {'new'}, 'size': (3, 4)}

    people = conn.documents("people")     # a dict of JSON you can search
    people["bob"] = {"age": 25, "city": "LDN"}
    print(dict(people.find(city="LDN")))  # {'bob': {'age': 25, 'city': 'LDN'}}

    runs = conn.table("runs")             # rows you can query, no schema
    runs.append(model="a", loss=0.31)
    runs.append(model="b", loss=0.12)
    print({run["model"] for run in runs[runs.loss < 0.2]})  # {'b'}
```

## Which one do I use?

| | Shelf | Documents | Table |
|---|---|---|---|
| Open it with | `conn.shelve(name)` | `conn.documents(name)` | `conn.table(name)` |
| Works like | a dict | a dict | a list of rows |
| Holds | anything pickle can store: NumPy arrays, dataclasses, sets | JSON: dicts, lists, text, numbers | rows of plain values |
| Look things up by | key | key, or equal fields | any condition, such as `t.x > t.y` |
| Compressed | yes, gzip | no | no |
| Safe to open from someone else | **no**, it uses pickle | yes | yes |
| Good for | caching slow results, scraped pages | configs, API responses | logs, metrics, experiment results |
| Learn more | [example](#shelf-coming-from-pythons-shelve) | [example](#documents-query-json), [json.md](doc/json.md) | [example](#table-query-rows), [table.md](doc/table.md) |

One file can hold many of each, under different names.

## Is it right for you?

**Use it when** you have one machine and want to:
- save results as you go, so a script that crashes [picks up where it left off](doc/shelve_cache.md)
- work through [more data than fits in memory](#process-more-data-than-fits-in-memory), one item at a time
- store text-heavy data, such as HTML, in less space
- split jobs between a few [worker processes](doc/acquire.md)
- mix objects, JSON and rows without running a database server

**Look elsewhere when** you need:

| Need | Try |
|---|---|
| A cache with expiry or size limits, or one object shared by many threads | [diskcache](https://github.com/grantjenks/python-diskcache) |
| A plain persistent dict that writes large values as fast as possible | [sqlitedict](https://github.com/piskvorky/sqlitedict) |
| Foreign keys, migrations, grouping or full SQL | `sqlite3`, [sqlite-utils](https://github.com/simonw/sqlite-utils) or an ORM |
| Several machines writing at once | a database server, such as PostgreSQL |

**Know before you start:**
- **Nothing is saved until `flush()`,** `close()` or the end of a `with` block. A crash loses the writes since then.
- **Only open shelves you trust.** Shelf values are unpickled when they're read, and unpickling untrusted data can run arbitrary code, as with Python's own `shelve`. Documents and tables never unpickle.
- **It's thread-safe when each thread opens its own `Connection`.** Don't share one between threads: writes can be lost ([how to use threads](doc/reference.md#threads)). The same goes for processes, and all of them can use the same file on one machine. Call `flush()` soon after writing, because others wait to write until you do.
- **It's young.** The API can still change between 0.x releases; the [release notes](https://github.com/kfkelvinng/sqlite-store/releases) say when it does.

The rest are in [Limitations](doc/reference.md#limitations).

## Usage

### Shelf: coming from Python's `shelve`

The [example from Python's `shelve` docs](https://docs.python.org/3/library/shelve.html#example), line for line. The API is the same; the difference is on disk.

![Reading a value from a shelf gives a copy in memory; changing the copy does nothing on disk until you store it back](doc/images/shelf-copy.svg)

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

**How much smaller?** Every value is pickled, then gzip-compressed. What that saves depends on the data:

| Stored in a shelf | Pickled | File on disk | |
|---|---|---|---|
| Python source files (167 from the standard library) | 4.68 MB | 1.36 MB | **3.4x smaller** |
| Segmentation masks (100 synthetic, 512×512 `uint8`) | 26.2 MB | 0.42 MB | 62x smaller: large flat areas |
| Random bytes, like JPEG or PNG data (100 × 100 KB) | 10.0 MB | 10.1 MB | no change |
| Tiny dicts (10,000) | 0.59 MB | 1.00 MB | larger: each value is too small to compress |

That's gzip level 6, the default. `conn.shelve("cache", compresslevel=9)` makes files a little smaller but writes slower, and `compresslevel=0` skips compression, for data like JPEGs. Any shelf can read values stored at any level.

**Faster or smaller than gzip?** Choose another format when you open the shelf. Reading works out the format by itself:

![Bars comparing formats on HTML pages of 51 KB: gzip takes 15% of the pickled size, xz 11%, zstd 14%, lz4 23% and brotli 12%; lz4 and zstd are the fastest to store](doc/images/compression.svg)

```python
from sqlite_shelve import Connection

with Connection("store.db") as conn:
    archive = conn.shelve("archive", compression="xz")  # or "zlib", "bz2"; no other package needed
    archive["log"] = "GET /home 200\n" * 10_000

    # These need a package, such as: pip install "sqlite-store[zstd]"
    # conn.shelve("pages", compression="zstd")    about gzip's size, and much faster
    # conn.shelve("frames", compression="lz4")    the fastest, but larger
    # conn.shelve("html", compression="brotli")   smaller for text

    print(len(conn.shelve("archive")["log"]))  # 140000
```

[Which compression to choose](doc/compress_lib.md) compares them all. Versions up to 0.6.0 can read only gzip and bz2.

**Many small, similar values?** gzip compresses each one on its own, so it can't remove what they have in common. A shared dictionary can. Build one once the shelf has some values:

![Without a dictionary every record repeats the field names; after build_dictionary() they are stored once and each record keeps only its own values](doc/images/dictionary.svg)

```python
from sqlite_shelve import Connection

with Connection("store.db") as conn:
    members = conn.shelve("members")
    for i in range(1000):
        members[f"user-{i}"] = {"name": f"User {i}", "email": f"user{i}@example.com", "active": i % 3 == 0}

    members.build_dictionary()  # once per shelf; new values use it from now on

    for key in list(members):   # optional: store the older values again, so they use it too
        members[key] = members[key]
```

In tests, new values took about 74% less space for small records and about 50% less for short HTML pages, but only about 10% less for pages of 45 KB. Versions up to 0.6.0 can't read values stored this way. Run the loop while no other process is writing to the shelf. The file itself shrinks once you run SQLite's `VACUUM`. More in [compression.md](doc/compression.md).

**Type hints.** Annotate a shelve with its value type, and type checkers such as mypy check what you store and read:

![The type checker accepts the float 1.25 for a shelf of floats and flags the text "cheap"](doc/images/type-hints.svg)

```python
from sqlite_shelve import Connection, SqliteShelve

with Connection("store.db") as conn:
    prices: SqliteShelve[float] = conn.shelve("prices")
    prices["apple"] = 1.25
    print(prices["apple"] * 2)  # 2.5; a type checker knows prices["apple"] is a float
    # prices["pear"] = "cheap"  # a type checker flags this: a str isn't a float
```

The hint is only for type checkers: at runtime, any pickle-able value is stored.

### Shelf: share work between processes

`acquire(key, value)` stores the value only if the key isn't there yet, and saves at once. It returns `True` for exactly one caller, even across processes, so workers can claim jobs from a shared file and skip the ones already taken.

![Two workers try to acquire job-1 in one file: worker A gets True and does it, worker B gets False and skips it](doc/images/acquire.svg)

```python
from sqlite_shelve import Connection

# Two connections to one file, as two worker processes would have
with Connection("store.db") as a, Connection("store.db") as b:
    claims_a, claims_b = a.shelve("claims"), b.shelve("claims")

    print(claims_a.acquire("job-1", "worker A"))  # True: A claimed job-1, saved at once
    print(claims_b.acquire("job-1", "worker B"))  # False: already claimed, so B skips it
    print(claims_b["job-1"])                      # worker A: B sees A's claim at once

    del claims_a["job-1"]  # release the claim...
    a.flush()              # ...and save that, so the job can be claimed again
```

More in [acquire.md](doc/acquire.md): four worker processes sharing a job list, and what happens when a worker crashes.

### Process more data than fits in memory

Values stay on disk until you ask for them, and loops load one at a time. So your data can be as large as your disk, not your memory:

![1,000 pages stay on disk, one page at a time is loaded into memory, and a table keeps the counts, from which SQLite picks the three largest](doc/images/larger-than-memory.svg)

```python
from sqlite_shelve import Connection

def download():                             # stands in for your data: yields one item at a time
    for i in range(1000):
        yield f"page-{i}", f"<html>{'word ' * (i * 37 % 1000)}</html>"

with Connection("big.db") as conn:
    pages = conn.shelve("pages")
    pages.update(download())                # stores each page as it arrives

    words = conn.table("words")
    words[words.id > 0].delete()            # start again if this is run twice
    for name, html in pages.items():        # loads one page at a time
        words.append(page=name, count=html.count("word"))

    top = words.order_by(words.count, desc=True).limit(3)  # SQLite sorts, not Python
    print([(row["page"], row["count"]) for row in top])    # [('page-27', 999), ('page-54', 998), ('page-81', 997)]
```

The most memory the whole program used, on Windows with Python 3.11 (the 1 GB was stored with `compresslevel=0`):

| Task | Data | Peak memory |
|---|---|---|
| Store, read, or process 1,000 values of 1 MB | 1 GB | **22 MB** |
| Search or loop over 300,000 documents | 313 MB | **15 MB** |
| Sort 1,000,000 rows | 128 MB | **17 MB** |
| The same rows, loaded with `list(table)` | 128 MB | 505 MB |

- **Loop, don't collect.** `list(pages.values())` or `dict(pages)` loads everything.
- **Each single value has to fit in memory,** so store a large file or array in pieces.
- **You can replace values as you loop.** Each key is visited once:

  ```python
  with Connection("big.db") as conn:
      pages = conn.shelve("pages")
      for name, html in pages.items():
          pages[name] = html.replace("word", "term")
  ```

- **Don't add keys to a shelf while looping over its own `items()` or `values()`:** the loop may reach them too, and never end. Write to another shelf, or loop over `list(pages)`, which loads only the keys.

### Use it from asyncio

`AsyncConnection` works on a thread of its own, so the event loop keeps running. Write ordinary functions that take a connection, and `run()` them:

![Calls to db.run() wait their turn for one thread, which runs them one at a time and saves each, while the event loop keeps running](doc/images/asyncio.svg)

```python
import asyncio
from sqlite_shelve import AsyncConnection

def add_visit(conn, url):                # an ordinary function, using the ordinary API
    visits = conn.shelve("visits")
    visits[url] = visits.get(url, 0) + 1
    return visits[url]

async def main():
    async with AsyncConnection("store.db") as db:
        await asyncio.gather(*(db.run(add_visit, "/home") for _ in range(100)))
        print(await db.run(add_visit, "/home"))  # 101 the first time

asyncio.run(main())
```

Each `run()` is saved when the function returns, and undone if it raises an error. Nothing gets in between its steps, so no visit is lost. Return finished results, such as `list(rows)`. More in [asyncio.md](doc/asyncio.md).

### Documents: query JSON

Document shelves store values as JSON text, so you can find them by field. They use SQLite's JSON functions and indexes when available, and filter in Python when not.

![find(age=30) matches the document alice, and searching address.city for LDN matches the document bob](doc/images/documents.svg)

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

### Table: query rows

Tables store rows of named columns, and you query them with NumPy-style expressions that run as SQL. There's no schema to declare: a column appears the first time a row uses it.

![Three small tables: a query picks the matching row, an update adds a checked column to the matching rows, and a delete removes a row](doc/images/table.svg)

```python
from sqlite_shelve import Connection

with Connection() as conn:  # in memory, so each run starts empty
    t = conn.table("points")  # no schema: a column appears the first time a row uses it
    t.append(x=5, y=2)        # add one row
    t.extend([{"x": 1, "y": 9}, {"x": 7, "label": "a"}])  # or several, as dicts

    print(list(t[(t.x > t.y) & (t.x > 3)]))        # [{'id': 1, 'x': 5, 'y': 2, 'label': None}]
    print(len(t[t.label.isnull()]))                # 2
    print([row["x"] for row in t[t.x.between(2, 8)]])  # [5, 7]
    print(t.max("x"), t[t.x > 3].mean("x"))         # 7 6.0, each one SQL query
    print([row["x"] for row in t.order_by(t.x, desc=True).limit(2)])  # [7, 5], the two largest

    t[t.x > 4].checked = True       # update the matching rows, adding a "checked" column
    t[t.x > 6] = {"checked": False, "label": "b"}  # or several columns at once
    del t[t.y > 8]                  # delete the matching rows
    t.create_index("x")             # queries on x can use the index; explain() shows if they do
    print(t.columns, len(t))        # ['x', 'y', 'label', 'checked'] 2
```

Wrap each comparison in parentheses and combine them with `&`, `|` and `~`, as in NumPy and pandas. More in [table.md](doc/table.md): every operation, how missing values behave, and indexes.

**Rows from your own classes.** `append()` and `extend()` also take dataclass objects and namedtuples; each field is a column:

![Three Point objects become three rows, with a column for each field](doc/images/dataclass-rows.svg)

```python
from dataclasses import dataclass
from sqlite_shelve import Connection

@dataclass
class Point:
    x: int
    y: int = None
    label: str = None

with Connection() as conn:
    t = conn.table("points")
    t.extend([Point(5, 2), Point(1, 9), Point(7, label="a")])
    print(t[3])  # {'id': 3, 'x': 7, 'y': None, 'label': 'a'}
```

### Join tables, shelves and documents

`(a @ b)[condition]` matches the rows of two tables. Each result is a pair of rows:

![Orders and users with the same user id are paired; the order of u9 has no user, and is kept only with how="left"](doc/images/join.svg)

```python
from sqlite_shelve import Connection

with Connection() as conn:
    users, orders = conn.table("users"), conn.table("orders")
    users.append(uid="u1", city="HK")
    users.append(uid="u2", city="LDN")
    orders.append(user="u1", total=30)
    orders.append(user="u2", total=80)
    orders.append(user="u9", total=5)

    sales = (orders @ users)[orders.user == users.uid]
    for order, user in sales[users.city == "HK"]:
        print(order["total"], user["city"])  # 30 HK
    print(list(sales.select(orders.total, users.city)))  # [(30, 'HK'), (80, 'LDN')]

    # join() does the same, and how="left" also keeps rows with no match, paired with None
    sales = orders.join(users, orders.user == users.uid)
    everything = orders.join(users, orders.user == users.uid, how="left")
    print([order["user"] for order, user in everything if user is None])  # ['u9']

    users.create_index("uid")    # index both sides of the match,
    orders.create_index("user")  # so filtered joins stay fast
```

The condition has to say how the rows match. Using `orders @ users` without one raises `TypeError`.

**Shelves and documents.** A table can also be joined to a shelf by its keys, or to documents by any field. The second item is then the stored value:

![Hits are matched to pages by the key of the shelf, with /new still to do, and logins are matched to people by the email field](doc/images/join-shelf-documents.svg)

```python
from sqlite_shelve import Connection

with Connection() as conn:
    pages = conn.shelve("pages")  # any Python objects
    pages["/home"] = {"html": "<h1>Hi</h1>"}
    hits = conn.table("hits")
    hits.append(url="/home", ms=12)
    hits.append(url="/new", ms=340)

    for hit, page in (hits @ pages)[hits.url == pages.key]:
        print(hit["ms"], page["html"])  # 12 <h1>Hi</h1>

    # rows with nothing stored yet: the work still to do
    todo = hits.join(pages, hits.url == pages.key, how="left")[pages.key == None]
    print([hit["url"] for hit, _ in todo])  # ['/new']

    people = conn.documents("people")  # JSON, matched by any field
    people["p1"] = {"email": "ann@example.com", "address": {"city": "HK"}}
    logins = conn.table("logins")
    logins.append(email="ann@example.com", day=1)

    seen = (logins @ people)[logins.email == people.field("email")]
    for login, person in seen[people.field("address.city") == "HK"]:
        print(login["day"], person["address"]["city"])  # 1 HK
    print(list(seen.select(logins.day, people.key)))  # [(1, 'p1')]
```

**More than two.** Each `@` adds an item to the result. Combine the conditions with `&`, each in its own parentheses:

![An order, a user and a note with the same user id are joined into one result](doc/images/join-three.svg)

```python
from sqlite_shelve import Connection

with Connection() as conn:
    users, orders = conn.table("users"), conn.table("orders")
    users.append(uid="u1", city="HK")
    orders.append(user="u1", total=30)
    notes = conn.shelve("notes")
    notes["u1"] = ["pays late"]

    matches = (orders @ users @ notes)[(orders.user == users.uid) & (users.uid == notes.key)]
    for order, user, note in matches:
        print(order["total"], user["city"], note)  # 30 HK ['pays late']
```

A filtered join on indexed columns is much faster than a Python loop. To read everything, a loop over a dict is faster. More in [table.md](doc/table.md#joins).

### See the SQL behind a query

`explain()` shows the SQL a query runs and whether SQLite uses an index, without running it. `conn.trace()` records every statement a block of code runs.

![A query on x becomes SQL, which uses the index on x to go straight to the 100 matching rows of 1,000](doc/images/explain.svg)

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
        t[t.x == 9].flag = True
    print(statements.sql[-1])  # UPDATE "points" SET "flag" = 1 WHERE ("x" = 9)
```

`trace()` also logs each statement with Python's `logging`, and `trace(explain=True)` adds each query's plan. More in [table.md](doc/table.md#seeing-the-sql-that-runs).

## Reference

[reference.md](doc/reference.md) has the `Connection` options, how names and `mode="r"` work, the errors to expect, the requirements and every limitation.

## Comparison

How sqlite-store compares with Yelp's sqlite3dbm, Python's `dbm.sqlite3`, sqlitedict and diskcache:

| Feature | sqlite-store | Yelp | stdlib `dbm.sqlite3` | sqlitedict | diskcache |
|---|---|---|---|---|---|
| Full dict API | ✅ | ✅ | ✅ (via `shelve`) | ✅ | ✅ |
| Typed values (`SqliteShelve[MyType]`) | ✅ | ❌ | ❌ | ❌ | ❌ |
| Several tables in one file | ✅ | ❌ | ❌ | ✅ | ❌ |
| Built-in compression | ✅ gzip and [six others](doc/compress_lib.md), with [shared dictionaries](doc/compression.md) | ❌ | ❌ | Do-it-yourself | ✅ (JSON + zlib option) |
| Choose per-write or batched commits | Batched only | Per-write only | Per-write only | ✅ either | Per-write, plus `transact()` |
| Safe with several threads | ✅ With one connection per thread | ❌ | ✅ With one connection per thread | ✅ (one background writer thread) | ✅ |
| Safe with several processes | ✅ Basic (WAL mode, configurable wait) | ❌ | Basic | Basic | ✅ (designed for it) |
| Atomic insert-if-absent | ✅ `acquire()` | ❌ | ❌ | ❌ | ✅ `add()` |
| Query by value | ✅ `table()`: comparisons, `&` `\|` `~`, arithmetic, ranges ([table.md](doc/table.md)); `documents().find()`: equality on JSON fields ([json.md](doc/json.md)) | ❌ | ❌ | ❌ | Tags only |

[Read more in COMPARISON.md](COMPARISON.md): the full feature table, including what the others have and sqlite-store doesn't, what each library is, a detailed side-by-side with Yelp's sqlite3dbm, fixed problems, known gaps and the roadmap.

## License

Apache-2.0; see [LICENSE](LICENSE). Release notes are on the [Releases page](https://github.com/kfkelvinng/sqlite-store/releases).
