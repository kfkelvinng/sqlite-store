# Proposal: joins and better use of indexes

**Status: built.** See [table.md](table.md#joins) for how it works now; this page is the original proposal, kept for its reasons and measurements, so it still describes the work as something to do. The examples use the 0.5.0 table syntax and ran against a throwaway prototype.

Tables can already be indexed and filtered, but combining two stores means writing a Python loop. This proposes:

1. **`table.join(other, on)`**, where `other` is another table, a shelf (`conn.shelve`) or documents (`conn.documents`).
2. **`order_by()` and `limit()`** on table queries, so indexes also help with ranges and "top 10" queries.

## What it would look like

```python
from sqlite_shelve import Connection

conn = Connection()  # in memory
orders, users = conn.table("orders"), conn.table("users")
users.append(uid="u1", city="HK")
users.append(uid="u2", city="LDN")
orders.append(user="u1", total=30)
orders.append(user="u2", total=80)
orders.append(user="u9", total=5)

# table to table: each result is a pair of rows
sales = orders.join(users, orders.user == users.uid)
for order, user in sales[users.city == "HK"]:
    print(order["total"], user["city"])  # 30 HK
```

**Table to shelf.** `shelf.key` stands for the shelf's keys. The second item is the stored object, unpickled:

```python
pages = conn.shelve("pages")
pages["/home"] = {"html": "<h1>Hi</h1>"}
hits = conn.table("hits")
hits.append(url="/home", ms=12)
hits.append(url="/new", ms=340)

for hit, page in hits.join(pages, hits.url == pages.key):
    print(hit["ms"], page["html"])  # 12 <h1>Hi</h1>

# how="left" keeps rows with no match, so this finds the work still to do
todo = hits.join(pages, hits.url == pages.key, how="left")[pages.key == None]
print([hit["url"] for hit, _ in todo])  # ['/new']
```

**Table to documents.** Join on the document's key, or on a field with `docs.field()`. Dotted names work as in `find()`:

```python
people = conn.documents("people")
people["p1"] = {"email": "ann@example.com", "address": {"city": "HK"}}
logins = conn.table("logins")
logins.append(email="ann@example.com", day=1)

seen = logins.join(people, logins.email == people.field("email"))
for login, person in seen[people.field("address.city") == "HK"]:
    print(login["day"], person["address"]["city"])  # 1 HK
```

**Choosing columns.** `select()` returns plain tuples, so you name the values yourself instead of writing `order["total"]`. It never loads the shelf values:

```python
for total, city in sales.select(orders.total, users.city):
    print(total, city)  # 30 HK, then 80 LDN

print(list(seen.select(logins.day, people.key)))  # [(1, 'p1')]
```

**Index order.** `order_by()` and `limit()` work on a table or a selection. Like `max()`, `order_by()` takes a column or its name:

```python
orders.create_index("total")
print([o["total"] for o in orders.order_by(orders.total, desc=True).limit(2)])  # [80, 30]
```

## Is it worth it?

Yes for filtered joins, no for reading everything. Times are from the prototype, in memory, with Python 3.11 and SQLite 3.45 on Windows.

| Task | Python loop | Join | Join, indexed |
|---|---|---|---|
| 100,000 orders × 10,000 users, all pairs | **256 ms** | 596 ms | 591 ms |
| Same, filtered to 552 pairs | 254 ms | 202 ms | **3.9 ms** |
| 20,000 rows × 5,000 documents, all pairs | **65 ms** | 180 ms | 139 ms |
| Same, filtered to 192 pairs | 62 ms | 37 ms | **1.5 ms** |
| 987 rows × 200 shelf values of about 17 KB | 149 ms | n/a | **74 ms** |

- The Python loops load one side into a dict first, except the shelf one, which reads `pages[key]` for each row.
- "Indexed" means both sides of the `on` condition, plus the filtered field for documents. Shelf and document keys are always indexed.
- Joining everything is slower than a dict because it builds two dicts for every pair.

The other gain is that a join never loads a whole side into memory just to look rows up.

## Indexes

`create_index()` stays as it is. Three findings shape this proposal:

**1. Index both sides of `on`.** SQLite picks which table to read first, and the best choice depends on the filter. With both indexed, it can start from the smaller side. Indexing only some of the columns can be worse than none: the filtered documents join took 244 ms with both document fields indexed but not the table's column, against 37 ms with no indexes and 1.5 ms with all three. With no index, SQLite builds a temporary one for every query, and today's `explain().uses_index` would report that as `True`. It should be `False`, so people can see an index is missing.

**2. Sorting by `id` can defeat an index.** Table queries return rows in `id` order, so SQLite may prefer reading in that order to using an index:

| Filtered join, both sides indexed | Time |
|---|---|
| `ORDER BY a.id, b.id` | 96 ms |
| `ORDER BY +a.id, +b.id` | 2.8 ms |
| no order | 2.5 ms |

These run the SQL directly, so they leave out the time to build Python dicts.

The `+` tells SQLite not to plan around the sort. Rows come back in the same order, but are sorted after matching. SQLite 3.37 gives the same result. The cost is that no row arrives until all are matched: joining all 100,000 took 425 ms instead of 359 ms, with the first row after 152 ms.

**3. The same trick is wrong for single tables.** It helps when a range matches few rows (7.9 → 2.3 ms for 1%) and hurts when it matches many (72 → 124 ms for 50%). So single-table queries keep their order, and `order_by(orders.total)` lets you ask for the index's order instead: 2.2 ms for the 1% range, and well under 0.1 ms for the top 10.

## Rules

| Case | Behaviour |
|---|---|
| Result | One tuple per match: a row dict for a table, the stored value for a shelf or documents. Joining again adds another item. |
| No match | Left out. With `how="left"`, the other side is `None`. |
| Order | By the first store's `id`, then the second's. |
| Filtering | `join[condition]`, using columns from either side. After a left join, a filter on the other side also drops unmatched rows, as in SQL. |
| Reading | Iterating, `len()`, `select()`, `.sql` and `.explain()`. |
| Writing | Not supported through a join. `sales.paid = True` raises `AttributeError`, because it doesn't say which table to change. Assign to a selection of one table instead: `orders[condition].paid = True`. |
| Joining a table to itself | Open it twice: `a, b = conn.table("emp"), conn.table("emp")`. Using one object for both raises `ValueError`. |
| A column from a table that isn't in the join | `ValueError` naming the table. |
| Stores from different connections | `ValueError`. |
| `docs.field()` without SQLite's JSON functions | `JsonUnavailableError`. Joining on `docs.key` still works. |

## Things to watch

- **Types must match.** The number `5` doesn't match the key `"5"`, because shelf keys are text. Store keys as text in the table.
- **Don't join `id` to a shelf key.** SQLite converts the key to a number there, so `id` 2 matches both `"2"` and `"02"`. `join()` should raise `TypeError` for that comparison.
- **Objects in fields.** SQLite returns a nested object as JSON text, so it could match a string holding the same text. `find()` guards against this, and `join()` should too.
- **Repeated shelf values are unpickled each time.** Remembering all 200 values cut the shelf join from 74 to 26 ms, but the rows would then share one object, so changing one would change the others. Left out for now.
- **Large shelf values are sorted along with the rows.** That could use a lot of memory or temporary disk space, and hasn't been measured. If it matters, the fix is to sort only the keys and load each value as it's needed.
- **New names.** `join`, `order_by` and `limit` become table methods, so a column with one of those names needs `t["join"]`. Selections get `order_by` and `limit` too, so setting a column called `limit` needs `t[condition] = {"limit": 5}`. Both would break code that uses those names as columns today.

## How it would work

- Today `t.x` only knows the name `x`. It would also remember its table, so a join can tell `orders.id` from `users.id`. Single-table queries ignore that, so existing code behaves the same.
- `shelf.key` and `docs.field("a.b")` are two new expressions. The second writes the same SQL as `docs.create_index("a.b")`, so SQLite can use that index.
- Each join is one `SELECT`. Values are bound and names quoted, as now.
- The file format doesn't change.

## Left out

- **Grouping** (`GROUP BY`): useful, but a separate feature.
- **Right and full joins:** these need SQLite 3.39. For a right join between tables, swap the two sides.
- **Starting from a shelf or documents:** the first store is always a table.
- **Conditions on what's inside a shelf value:** SQLite can't read pickles. Use documents, or copy the field into a table column.

## Decisions to make

The suggestions were all adopted.

| Question | Suggestion | Alternative |
|---|---|---|
| What does each result look like? | A tuple, `(order, user)` | One merged dict, but both sides have an `id`, so names would clash |
| Should joins promise an order? | Yes, like other table queries | No order: rows start arriving at once, but the order can change when an index is added |
| Do shelf and document results include the key? | No; use `select(..., pages.key)` | Give `(row, key, value)` |

## Plan

All three are done, in 0.6.0. One PR each, with tests and docs, and usage examples in the README:

1. `order_by()` and `limit()`.
2. Table-to-table `join()`, `select()`, and the `uses_index` fix.
3. Joins to shelves and documents.
