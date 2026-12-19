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

## How it works

- **Storage.** `conn.documents(name)` returns a `JsonShelve`: the same dict API as `conn.shelve()`, but values are stored as JSON text (default table `DOCUMENTS`). Values must be JSON-serializable; sets, arbitrary objects, `NaN` and `Infinity` raise an error. Dict keys become strings and tuples become lists, as with `json.dumps`. Pickled shelves and document shelves can share one file.
- **Queries.** `find(age=30)` or `find({"address.city": "HK"})` yields `(name, document)` pairs where every given field equals its value.
  - Values must be a single `str`, `int`, `float`, `bool` or `None`.
  - `None` matches a field that is present and `null`, not a missing field.
  - Numbers compare as in Python: `30 == 30.0`, and JSON `true` equals `1`. A string never matches a number, an object or an array.
  - Field names are dot-separated and can't contain `.`, quotes or backslashes.
- **Choosing SQL or Python.** `Connection(sql_json=None)` (the default) checks whether SQLite has JSON functions and uses them if so. `sql_json=False` always filters in Python. `sql_json=True` requires them and raises `JsonUnavailableError` otherwise. `conn.sql_json` says which mode is in use. Both modes return the same results; the tests run every query both ways.
- **Indexes.** `create_index("address.city")` adds an index on `json_extract(DATA, '$."address"."city"')`, which `find()` on that field uses. It needs SQLite's JSON functions. Without them it raises `JsonUnavailableError` rather than indexing a Python function, which would break writes from any connection that lacks it.
- **Caveat.** Once a table has a JSON index, writing to it needs an SQLite with JSON functions.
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
