# Tables

`conn.table()` stores rows of named columns and queries them with NumPy-style expressions, which run as SQL. No schema is needed: a column is added the first time a row uses it. Design discussion: [issue #11](https://github.com/kfkelvinng/sqlite-store/issues/11).

## Usage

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

**Rows from your own classes.** `append()` and `extend()` also take dataclass objects and namedtuples; each field is a column:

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

## Supported operations

`t` below is a table from `conn.table()`.

### Opening

| Operation | What it does |
|---|---|
| `conn.table(name=None)` | Open, or create, a table (default name `ROWS`). `mode="r"` opens an existing one read-only: writes raise `sqlite3.OperationalError`, and a missing table raises `TableNotFoundError`. Use it on a read-only connection too. |
| `t.columns` | Column names in the order they were added, without `id`. |
| `len(t)`, `iter(t)` | Number of rows; every row as a dict, in `id` order. |

### Writing

| Operation | What it does |
|---|---|
| `t.append(x=5, y=2)` | Add a row and return its integer `id`. Names not seen before become new columns. |
| `t.append(row)` | The same from a dict, a dataclass object or a namedtuple. Use a dict for column names that aren't valid Python names. `t.append(row, day=3)` adds columns to the row, and they win over the row's own. |
| `t.extend(rows)` | Add several rows, each a dict, a dataclass object or a namedtuple; returns their ids. Much faster than calling `append` for each. |
| `t[condition].col = value` | Set one column on every matching row; a new name becomes a new column. Runs one `UPDATE` straight away. |
| `t[condition] = {"a": 1, "b": 2}` | Set several columns in one `UPDATE`. Also for column names that aren't valid Python names or that clash with a selection's methods, like `max`. |
| `t[row_id] = {...}` | Update one row; `KeyError` if there's no such id. |
| `del t[condition]` | Delete every matching row. |
| `del t[row_id]` | Delete one row; `KeyError` if there's no such id. |
| `with t: ...` | Save this connection's writes when the block ends. |

Values must be `int`, `float`, `str`, `bytes`, `bool` or `None`; anything else raises `TypeError`, so store other objects in a shelve. `id` is set by the table and can't be written.

### Reading

| Operation | What it does |
|---|---|
| `t[condition]` | A `Selection` of the matching rows. It's lazy: the query runs each time you use it, so it sees rows added later. |
| `t[row_id]` | One row as a dict; `KeyError` if there's no such id. |
| `list(sel)`, `for row in sel` | Matching rows as dicts with `id` and every column; columns a row never set are `None`. |
| `len(sel)` | Number of matching rows, counted in SQL. |
| `sel[condition]` | Narrow a selection further (both conditions must match). |
| `sel[["x", "y"]]` | Only those columns in each row. |
| `sel.order_by(t.x)`, `sel.order_by(t.x, t.y, desc=True)` | The rows sorted by columns (or their names) or expressions, instead of by `id`. `desc=True` applies to all of them. Ties are in `id` order, reversed with `desc`. Missing values count as smallest. |
| `sel.limit(10)` | The first 10 rows. Everything done with the result, such as `len()`, `sum()`, filtering, updating or deleting, covers only those rows. |
| `t.order_by(...)`, `t.limit(...)` | The same over the whole table. |
| `sel.max("x")`, `sel.min("x")` | Largest or smallest value in the matching rows, skipping missing values; `None` if there are none. One `SELECT MAX(...)` query, which reads a single index entry when the column is indexed. |
| `sel.sum("x")`, `sel.mean("x")` | Total (`0` if there are no values) or average (`None` if there are none), skipping missing values. |
| `t.max("x")`, `t.min`, `t.sum`, `t.mean` | The same over the whole table. Each takes a column name or an expression, like `t.max(t.x + t.y)`. |
| `sel.update({...})`, `sel.delete()` | Same as assigning or deleting `t[condition]`; return the number of rows changed. |

### Building conditions

| Expression | SQL |
|---|---|
| `t.x`, `t["x"]` | The column `x`. Use `t["..."]` for names that aren't valid Python names or that clash with a method, like `t["append"]`. |
| `t.x == 5`, `!=`, `<`, `<=`, `>`, `>=` | Comparisons, against a value or another column. |
| `t.x == None`, `t.x != None` | `IS NULL`, `IS NOT NULL`. |
| `(a) & (b)`, `(a) \| (b)`, `~(a)` | `AND`, `OR`, `NOT`. Each comparison needs its own parentheses. |
| `t.x + t.y`, `-`, `*`, `/`, `-t.x` | Arithmetic. `/` is true division, as in Python, so `7 / 2` is `3.5`. |
| `t.x.isin([1, 2])` | `IN`. An empty list matches nothing. |
| `t.x.between(1, 5)` | `BETWEEN`, inclusive at both ends. |
| `t.x.isnull()`, `t.x.notnull()` | `IS NULL`, `IS NOT NULL`. |

### Indexes

| Operation | What it does |
|---|---|
| `t.create_index("x")` | Index a column so conditions on it needn't read every row (check with `explain()`); returns the index name (`<table>__x`). Calling it again is harmless. |
| `t.create_index("x", "y")` | One index over several columns. |

### Joins

```python
from sqlite_shelve import Connection

with Connection() as conn:
    users, orders = conn.table("users"), conn.table("orders")
    users.append(uid="u1", city="HK")
    users.append(uid="u2", city="LDN")
    orders.append(user="u1", total=30)
    orders.append(user="u2", total=80)
    orders.append(user="u9", total=5)

    sales = orders.join(users, orders.user == users.uid)
    for order, user in sales[users.city == "HK"]:
        print(order["total"], user["city"])  # 30 HK
    print(list(sales.select(orders.total, users.city)))  # [(30, 'HK'), (80, 'LDN')]

    # how="left" keeps rows with no match, paired with None
    everything = orders.join(users, orders.user == users.uid, how="left")
    print([order["user"] for order, user in everything if user is None])  # ['u9']

    users.create_index("uid")    # index both sides of the match,
    orders.create_index("user")  # so filtered joins stay fast
```

| Operation | What it does |
|---|---|
| `a.join(b, a.x == b.y)` | The pairs of rows where the condition is true, as `(row of a, row of b)`. Any condition works, but only `==` can use an index well. |
| `a.join(b, on, how="left")` | Also keeps rows of `a` with no match, as `(row, None)`. |
| `(a @ b)[a.x == b.y]` | The same pairs as `a.join(b, a.x == b.y)`. `(a @ b @ c)[...]` matches more tables, and shelves or documents work too. |
| `j.join(c, on)` | Match one more table, which adds an item to each tuple. Join every table before filtering. |
| `j[condition]` | Only the matches where the condition is true. It can use columns from every table. After a left join, a condition on `b`'s columns also drops rows with no match, unless it is `b.id == None`. |
| `for x, y in j`, `len(j)` | The matches in `id` order of the first table, then the second; how many there are. |
| `j.select(a.x, b.y)` | Only those columns or expressions, as plain tuples. Faster than building whole rows. |
| `j.sql`, `j.explain()` | As for a selection, below. |

- **Index both sides of the match,** and filtered joins read only what they need: 100,000 orders joined to 10,000 users and filtered to 552 pairs took about 4 ms, against about 300 ms for a Python loop and 100 ms with only one side indexed. `j.explain()` shows what SQLite does; `AUTOMATIC` in a plan means it built a temporary index because one is missing.
- **To read everything, use a loop.** With no filter, building a dict of one side and looping over the other was about twice as fast.
- **Rows arrive once all matches are found,** because they are sorted at the end.
- **`@` needs a condition that mentions every table added with it;** until then, using the join raises `TypeError`, because each row would be paired with every row of the other table. It can't tell whether the condition matches the tables with each other: `(orders @ users)[users.city == "HK"]` pairs every order with every user in Hong Kong.
- **`@` has no left join.** Use `join(..., how="left")`. The two can be combined, as in `(a @ b).join(c, a.z == c.z, how="left")[a.x == b.y]`.
- **Keep the brackets around `a @ b`.** `a @ b[...]` would filter `b` first, and raises an error.
- **Use the same objects throughout.** `a.x` belongs to the object `a`, so a column from another `conn.table("a")` raises `ValueError`. That is how to join a table to itself: `staff, bosses = conn.table("emp"), conn.table("emp")`, then `staff.join(bosses, staff.boss == bosses.id)`.
- **Types must match.** The number `5` doesn't equal the text `"5"`, except when one side is `id`.
- **Joins only read.** Setting a column on one raises `AttributeError`. All of its stores must come from the same `Connection`.

### Joins to shelves and documents

```python
from sqlite_shelve import Connection

with Connection() as conn:
    pages = conn.shelve("pages")  # any Python objects
    pages["/home"] = {"html": "<h1>Hi</h1>"}
    hits = conn.table("hits")
    hits.append(url="/home", ms=12)
    hits.append(url="/new", ms=340)

    for hit, page in hits.join(pages, hits.url == pages.key):
        print(hit["ms"], page["html"])  # 12 <h1>Hi</h1>

    # rows with nothing stored yet: the work still to do
    todo = hits.join(pages, hits.url == pages.key, how="left")[pages.key == None]
    print([hit["url"] for hit, _ in todo])  # ['/new']

    people = conn.documents("people")  # JSON, matched by any field
    people["p1"] = {"email": "ann@example.com", "address": {"city": "HK"}}
    logins = conn.table("logins")
    logins.append(email="ann@example.com", day=1)

    seen = logins.join(people, logins.email == people.field("email"))
    for login, person in seen[people.field("address.city") == "HK"]:
        print(login["day"], person["address"]["city"])  # 1 HK
    print(list(seen.select(logins.day, people.key)))  # [(1, 'p1')]
```

| Operation | What it does |
|---|---|
| `t.join(shelf, t.x == shelf.key)` | Pairs of `(row, stored value)`. `shelf.key` works for documents too. |
| `t.join(docs, t.x == docs.field("a.b"))` | Match on a field of the documents, dotted if nested. Uses the index from `docs.create_index("a.b")`. |
| `j.select(t.x, shelf.key)` | Get the key as well, or avoid loading the stored values. A field holding an object or array comes back as JSON text. |

- **Keys are text.** The number `5` in a table doesn't match the key `"5"`, so store keys as text. Comparing `id` with a key raises `TypeError`, because SQLite would compare them as numbers and match `2` with `"02"`.
- **You can't filter on what's inside a shelf value,** because SQLite can't read pickles. Use documents, or copy the field into a table column.
- **Each match loads its own copy of the stored value,** even when several rows share a key. Values are loaded one at a time as you loop, so large ones don't fill memory. If you delete a value while looping, matches not reached yet that need it are skipped.
- **To filter joined documents, index all three:** the table's column, the matched field and the filtered field. In one test that took 2 ms, against 29 ms with no indexes. Indexing only the two document fields took 289 ms, because SQLite then read the whole table once for each document.
- **Objects and arrays match nothing** when a field is compared with `==` or `isin()`.
- **`docs.field()` needs SQLite's JSON functions** and raises `JsonUnavailableError` without them. `docs.key` always works.
- **The first store is always a table.**

### Seeing the SQL

| Operation | What it does |
|---|---|
| `sel.sql` | The `SELECT` that iterating `sel` runs, with its values written in. Nothing is run. |
| `sel.explain()` | That SQL and SQLite's plan for it, without running it. `print()` it, or read `.sql`, `.plan` (a list of steps) and `.uses_index`. |
| `with conn.trace() as statements:` | Record every statement the connection runs inside the block, in order: reads, writes, column changes, commits, and shelve and document operations too. `statements.sql` lists just the SQL. |
| `conn.trace(explain=True)` | Also add each query's plan when the block ends. |
| `Connection(log_sql=True)` | Log every statement the connection ever runs. |

`trace()` and `log_sql` log each statement to the `sqlite_shelve` logger at `DEBUG` level, so `logging.basicConfig(level=logging.DEBUG)` prints them. Tracing is off unless you ask for it, because it slows small queries a little.

## Seeing the SQL that runs

```python
import logging
from sqlite_shelve import Connection

with Connection() as conn:  # in memory, so each run starts empty
    t = conn.table("points")
    t.extend([{"x": i % 10, "y": i % 7} for i in range(1000)])
    sel = t[(t.x > t.y) & (t.x == 4)]

    print(sel.explain())  # the SQL and SQLite's plan, without running the query
    # SELECT "id", "x", "y" FROM "points" WHERE (("x" > "y") AND ("x" = 4)) ORDER BY "id"
    #   SCAN points
    t.create_index("x")
    print(sel.explain().plan)  # ['SEARCH points USING INDEX points__x (x=?)']

    with conn.trace() as statements:  # record every statement the block runs
        rows = list(sel)
        t[t.x == 9].flag = True
    print(statements.sql[-1])  # UPDATE "points" SET "flag" = 1 WHERE ("x" = 9)

    logging.basicConfig(level=logging.DEBUG)  # trace() also logs each statement here
    with conn.trace(explain=True) as statements:  # and adds each query's plan when it ends
        del t[t.y == 0]
    print(statements[-1].plan)  # ['SCAN points']
```

In a plan, `SEARCH ... USING INDEX` reads only the matching rows, and `SCAN` reads every row.

## How it works

- **Storage.** Each table is an SQLite table with an `"id" INTEGER PRIMARY KEY` column. Appending a row with a new key runs `ALTER TABLE ... ADD COLUMN`, without a type.
- **Queries.** Expressions build a tree that becomes SQL when the query runs. Values are always bound as parameters, and names are always quoted, so neither can inject SQL.
- **Columns that don't exist yet** read as `NULL`. So `t[t.missing > 1]` returns no rows instead of raising, and a query made before a column existed still works once it does.
- **Several connections and processes** can share a table, as with shelves. Columns are looked up each time a query runs, so they see columns other connections added.

## Things to watch

- **Parentheses.** `t[t.x > t.y & t.x > 3]` raises `TypeError`, because Python reads it as the chained comparison `t.x > (t.y & t.x) > 3`. Write `t[(t.x > t.y) & (t.x > 3)]`. Python's `and`, `or` and `not` raise the same error; use `&`, `|` and `~`.
- **Use only the table's own columns.** `orders[orders.user == users.uid]` raises `ValueError`, because `orders[...]` reads one table. Use a [join](#joins) to match two. Up to 0.8.1, the other table's columns counted as missing with no error, so `del orders[users.uid == None]` deleted every row.
- **Missing values match nothing.** A comparison involving `None` is neither true nor false in SQL, so a row without `y` is in neither `t[t.y > 3]` nor `t[~(t.y > 3)]`. Use `isnull()` to find those rows.
- **Booleans come back as integers.** `True` is stored and read back as `1`.
- **`list(sel)` counts first.** Python's `list()` asks for `len()` before reading the rows, so it runs a `SELECT COUNT(*)` as well. `list(iter(sel))` and `for row in sel` run only the `SELECT`.
- **One-sided ranges may not use an index.** Rows come back in `id` order, so for a condition like `t.x > 8` SQLite reads the table in that order instead of using an index on `x`. Sort by the column instead, `t[t.x > 8].order_by(t.x)`, and it can use the index. Equality, `between()` and `max()` / `min()` / `sum()` / `mean()` (which need no order) use the index. `explain()` and `trace(explain=True)` show which you get.
- **A selection is looked up again for each assignment.** After `sel = t[t.x > 4]`, setting `sel.x = 0` means `sel` no longer matches those rows, so a following `sel.checked = True` misses them. Set both at once instead: `t[t.x > 4] = {"x": 0, "checked": True}`.
- **Assign to a selection, not to a table or a row.** `t.checked = True` raises `AttributeError`, because it doesn't say which rows to change. `t[5]` is a plain dict, so use `t[5] = {"checked": True}` for one row.
- **Use `sel.max("x")`, not `max(...)`.** Python's own `max()` and `min()` read every matching row into Python to compare them, and `max(sel)` raises `TypeError`, because rows are dicts.
- **`order_by(...).limit(10)` is fastest with an index** on the first column: SQLite then reads 10 rows instead of sorting them all.
- **`max`, `min`, `sum`, `mean`, `order_by`, `limit` and `join` are table methods,** so a column with one of those names needs `t["max"]`, as with `t["append"]`.
- **Mixed types.** Columns have no type, and SQLite ranks numbers below all text, so `'7'` (text) counts as greater than `3`. Keep each column to one type.
