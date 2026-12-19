# Tables

`conn.table()` stores rows of named columns and queries them with NumPy-style expressions, which run as SQL. No schema is needed: a column is added the first time a row uses it. Design discussion: [issue #11](https://github.com/kfkelvinng/sqlite-store/issues/11).

## Usage

```python
from sqlite_shelve import Connection

with Connection("store.db") as conn:
    t = conn.table("points")  # no schema: a column appears the first time a row uses it
    t.extend([{"x": 5, "y": 2}, {"x": 1, "y": 9}, {"x": 7, "label": "a"}])

    print(list(t[(t.x > t.y) & (t.x > 3)]))        # [{'id': 1, 'x': 5, 'y': 2, 'label': None}]
    print(len(t[t.label.isnull()]))                # 2
    print([row["x"] for row in t[t.x.between(2, 8)]])  # [5, 7]

    t[t.x > 4] = {"checked": True}  # update the matching rows, adding a "checked" column
    del t[t.y > 8]                  # delete the matching rows
    t.create_index("x")             # queries on x no longer scan every row
    print(t.columns, len(t))        # ['x', 'y', 'label', 'checked'] 2
```

## Supported operations

`t` below is a table from `conn.table()`.

### Opening

| Operation | What it does |
|---|---|
| `conn.table(name=None)` | Open, or create, a table (default name `ROWS`). Pass `mode="r"` on a read-only connection; it asserts that the table exists. |
| `t.columns` | Column names in the order they were added, without `id`. |
| `len(t)`, `iter(t)` | Number of rows; every row as a dict, in `id` order. |

### Writing

| Operation | What it does |
|---|---|
| `t.append(row)` | Add a row from a dict and return its integer `id`. Keys not seen before become new columns. |
| `t.extend(rows)` | Add several rows; returns their ids. |
| `t[condition] = {"col": value}` | Update every matching row; new keys become new columns. |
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
| `t.create_index("x")` | Index a column so conditions on it don't scan every row; returns the index name (`<table>__x`). Calling it again is harmless. |
| `t.create_index("x", "y")` | One index over several columns. |

## How it works

- **Storage.** Each table is an SQLite table with an `"id" INTEGER PRIMARY KEY` column. Appending a row with a new key runs `ALTER TABLE ... ADD COLUMN`, without a type.
- **Queries.** Expressions build a tree that becomes SQL when the query runs. Values are always bound as parameters, and names are always quoted, so neither can inject SQL.
- **Columns that don't exist yet** read as `NULL`. So `t[t.missing > 1]` returns no rows instead of raising, and a query made before a column existed still works once it does.
- **Several connections and processes** can share a table, as with shelves. Columns are looked up each time a query runs, so they see columns other connections added.

## Things to watch

- **Parentheses.** `t[t.x > t.y & t.x > 3]` raises `TypeError`, because Python reads it as the chained comparison `t.x > (t.y & t.x) > 3`. Write `t[(t.x > t.y) & (t.x > 3)]`. Python's `and`, `or` and `not` raise the same error; use `&`, `|` and `~`.
- **Missing values match nothing.** A comparison involving `None` is neither true nor false in SQL, so a row without `y` is in neither `t[t.y > 3]` nor `t[~(t.y > 3)]`. Use `isnull()` to find those rows.
- **Booleans come back as integers.** `True` is stored and read back as `1`.
- **Mixed types.** Columns have no type, and SQLite ranks numbers below all text, so `'7'` (text) counts as greater than `3`. Keep each column to one type.
