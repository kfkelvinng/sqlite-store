# JSON documents

Document shelves store each value as JSON text, so you can look documents up by their fields. They work on every SQLite: when SQLite's JSON functions are available, queries run in SQL and can use indexes; when they aren't, the same queries filter in Python. Background and design discussion: [issue #7](https://github.com/kfkelvinng/sqlite-store/issues/7).

## Usage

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

## Supported operations

`docs` below is a document shelve from `conn.documents()`. Every operation works the same whether queries run in SQL or in Python, except `create_index()` and `docs.field()`, which need SQLite's JSON functions.

### Opening

| Operation | What it does |
|---|---|
| `Connection(path, sql_json=None)` | Open a store. `sql_json`: `None` auto-detects JSON support (default), `False` always filters in Python, `True` requires JSON and raises `JsonUnavailableError` if it's missing. Also takes `mode`, `timeout` and `wal`, as for pickled shelves. |
| `conn.documents(name=None)` | Open, or create, a document shelve stored in table `name` (default `DOCUMENTS`). `mode="r"` opens an existing one read-only: writes raise `sqlite3.OperationalError`, and a missing table raises `TableNotFoundError`. Use it on a read-only connection too. |
| `conn.sql_json` | `True` if `find()` runs in SQL on this connection, `False` if it filters in Python. |
| `conn.sqlite_has_json()` | `True` if this SQLite has JSON functions, whatever `sql_json` is set to. |

### Reading and writing (dict API)

| Operation | What it does |
|---|---|
| `docs[name] = doc` | Store a JSON-serializable value, replacing any existing one. Sets, other objects, `NaN` and `Infinity` raise `TypeError` or `ValueError`. |
| `docs[name]` | Return the stored value; `KeyError` if it's absent. |
| `docs.get(name, default=None)` | Return the value, or `default` if absent. |
| `name in docs` | `True` if the name is stored. |
| `len(docs)` | Number of documents. |
| `del docs[name]` | Delete a document; `KeyError` if it's absent, as with a dict. |
| `docs.pop(name[, default])` | Remove and return a value; `KeyError` if absent and no default is given. |
| `docs.popitem()` | Remove and return some `(name, doc)` pair; `KeyError` if empty. |
| `docs.setdefault(name, doc)` | Return the existing value, or store and return `doc`. |
| `docs.update(other, **more)` | Store every pair from a mapping, an iterable of pairs, or keyword arguments. Faster than storing them one by one. |
| `docs.clear()` | Delete every document, in one SQL statement. |
| `iter(docs)`, `docs.keys()` | Iterate over names. |
| `docs.values()`, `docs.items()` | Iterate over documents, or `(name, doc)` pairs. These are one-pass iterators, not reusable views like a dict's. |
| `docs == {...}` | Compare with any mapping by contents. |

### Documents

| Operation | What it does |
|---|---|
| `docs.find(field=value, ...)` | Yield `(name, doc)` for documents where every field equals its value. Values must be `str`, `int`, `float`, `bool` or `None`. |
| `docs.find({"address.city": "HK"})` | Same, with dotted names for nested fields. Can be combined with keyword fields. |
| `docs.find()` | No conditions: yield every document. |
| `docs.key`, `docs.field("a.b")` | The key, or a field, for joining a table to these documents: `t.join(docs, t.email == docs.field("email"))`. See [table.md](table.md#joins-to-shelves-and-documents). `docs.field()` needs SQL JSON: otherwise raises `JsonUnavailableError`. `docs.key` always works. |
| `docs.create_index(field)` | Index a field, dotted names included, so `find()` on it skips the full scan. Returns the index name (`<table>__<field>`); calling it again is harmless. Needs SQL JSON: otherwise raises `JsonUnavailableError`. |

### Saving and locking

| Operation | What it does |
|---|---|
| `docs.acquire(name, doc)` | Store `doc` only if `name` is absent, and save at once. Returns `True` for the one caller that stored it, even across processes. |
| `with docs: ...` | Save this connection's writes when the block ends. |
| `conn.flush()` | Save this connection's writes now. |
| `with Connection(...) as conn:` / `conn.close()` | Save and close. |

### Errors

| Error | When |
|---|---|
| `KeyError` | Reading, `del`, `pop()` or `popitem()` with no such document. |
| `TypeError` / `ValueError` from storing | The value isn't valid JSON. |
| `TypeError` from `find()` | A condition's value is a dict, list or other non-scalar. |
| `ValueError` from `find()` / `create_index()` / `field()` | A field name is empty, or contains `'`, `"`, `\` or an empty part like `a..b`. |
| `JsonUnavailableError` | `create_index()` or `field()` without SQL JSON, or `Connection(sql_json=True)` on an SQLite without JSON. The message says why and what to do. |
| `sqlite3.OperationalError: database is locked` | Another connection held the write lock for longer than `timeout`. |

## How it works

- **Storage.** `conn.documents(name)` returns a `JsonShelve`: the same dict API as `conn.shelve()`, but values are stored as JSON text (default table `DOCUMENTS`). Values must be JSON-serializable; sets, arbitrary objects, `NaN` and `Infinity` raise an error. Dict keys become strings and tuples become lists, as with `json.dumps`. Pickled shelves and document shelves can share one file.
- **Queries.** `find(age=30)` or `find({"address.city": "HK"})` yields `(name, document)` pairs where every given field equals its value.
  - Values must be a single `str`, `int`, `float`, `bool` or `None`.
  - `None` matches a field that is present and `null`, not a missing field.
  - Numbers compare as in Python: `30 == 30.0`, and JSON `true` equals `1`. A string never matches a number, an object or an array.
  - Field names are dot-separated and can't contain `.`, quotes or backslashes.
- **Choosing SQL or Python.** `Connection(sql_json=None)` (the default) checks whether SQLite has JSON functions and uses them if so. `sql_json=False` always filters in Python. `sql_json=True` requires them and raises `JsonUnavailableError` otherwise. `conn.sql_json` says which mode is in use. `find()` returns the same results in both modes: SQL narrows the search down, and Python checks each document it finds, because older versions of SQLite read a few values inexactly. The tests run every query both ways.
- **Indexes.** `create_index("address.city")` adds an index on `json_extract(DATA, '$."address"."city"')`, which `find()` on that field uses. Characters outside ASCII are written as JSON escapes (`\u00e9`) where SQLite needs that to find them. It needs SQLite's JSON functions. Without them it raises `JsonUnavailableError` rather than indexing a Python function, which would break writes from any connection that lacks it.
- **Caveat.** Once a table has a JSON index, writing to it needs an SQLite with JSON functions.
- **Joins on decimal numbers.** Older versions of SQLite (seen on 3.37 and 3.42) can get the last digit of a 16–17 digit number in a document slightly wrong. `find()` corrects for this, but a join on `docs.field()` compares in SQL only, so it can miss such numbers. Text, whole numbers and numbers with few decimals aren't affected.
- **Null characters in field names.** Newer versions of SQLite compare field names only up to a null character. If one document has both `"a"` and `"a\u0000b"`, `find()` in SQL may miss it when searching for either. Null characters in values are fine.
- **Speed.** Without JSON functions, or for fields without an index, `find()` reads every document in the shelve.

## Background

### Multiple tables vs. guaranteeing JSON support

**Recommendation:** don't ship or load a `json1` extension. Use SQLite's built-in JSON functions for document shelves, detect them at startup, and fall back to filtering in Python when they're missing. Use extra tables only if documents must stay pickled.

#### How often is JSON actually missing?

- Since SQLite 3.38 (2022), JSON is part of SQLite itself; there is no separate `json1` library left to load.
- Before 3.38 it was a compile option, but most builds turned it on (Debian/Ubuntu, Fedora, Homebrew, and recent python.org installers for Windows and macOS).
- It is mainly missing on old enterprise Linux, such as CentOS/RHEL 7 and Amazon Linux 2, which ship SQLite 3.7.17.
- sqlite-store already needs a newer SQLite than that: `acquire()` uses `ON CONFLICT DO NOTHING` (3.24+), and read-only mode uses `sqlite_schema` (3.33+). Almost every SQLite that can run sqlite-store fully already has JSON.

#### The options

| | Load a `json1` extension | Bundle a newer SQLite (`sqlean.py`, `pysqlite3-binary`, `apsw`) | Python `json_extract` fallback | Multiple tables |
|---|---|---|---|---|
| Works without JSON in SQLite | Only if extension loading is enabled | ✅ | ✅ | ✅ |
| External dependencies | A compiled `.so`/`.dll` per platform | A pip package | None | None |
| Indexed queries | ✅ | ✅ | ⚠️ breaks the file (below) | ✅ |
| Speed of unindexed queries | Native | Native | ~4x slower (prototype) | Native, via joins |
| Values can stay pickled | ❌ (must be JSON text) | ❌ | ❌ | ✅ |
| Ad-hoc queries on any field | ✅ | ✅ | ✅ | Only on declared fields |
| Extra storage / write cost | None | None | None | ~1.5x file size, ~6x insert time (prototype) |

**Loading a `json1` extension** is the most fragile option. Python can be built without extension loading (`enable_load_extension` is then missing). You'd also need a compiled binary for each OS and CPU. And on SQLite 3.38+ there's nothing to load.

**Bundling a newer SQLite** guarantees JSON, but it adds a dependency, which goes against "no external dependencies". `pysqlite3-binary` is also Linux-only.

**A Python `json_extract` fallback** (`conn.create_function(..., deterministic=True)`) works for queries, but it can't be used safely in an index. In the prototype, after creating an index on the Python function `jx`, a second connection that hadn't registered it failed on every write (`unknown function: jx()`) and every query that used it. Any tool that opens the file, like the `sqlite3` CLI or a DB browser, would hit the same errors. It is fine as a query-only fallback that never appears in the schema.

**Multiple tables** store each declared field in a side table `(NAME, FIELD, VALUE)` with a primary key on `(FIELD, VALUE, NAME)`. The document itself can stay pickled and compressed, so any Python object works, not only JSON. It works on any SQLite, and indexed lookups were the fastest in the prototype. The cost: fields must be declared up front, every write touches more rows, and multi-field queries need joins.

#### Prototype numbers

Python 3.11.9 / SQLite 3.45.1, 50,000 documents:

| | Python fallback with expression index | Multiple tables |
|---|---|---|
| Insert all | 0.15 s | 0.86 s |
| Indexed lookup (`age = 42`, 556 rows) | 4.1 ms | 0.7 ms |
| Unindexed scan (`city = 'HK'`) | 241 ms (built-in `json_extract`: 62 ms) | n/a (declared fields only) |
| Two-field query | – | 10 ms |
| File size | 3.2 MB | 4.7 MB |

#### Plan

1. ~~Add a document shelve that stores values as JSON text, separate from today's pickled shelves.~~ Done: `Connection.documents()`.
2. ~~On connect, check for `json_extract`. When it exists, run queries in SQL and allow indexes.~~ Done: expression indexes via `create_index()`.
3. ~~When it's missing, run the same queries by loading and filtering in Python, and refuse to create indexes, with a clear error.~~ Done.
4. Offer declared-field side tables later, for pickled shelves that need indexed lookups. Not started.
