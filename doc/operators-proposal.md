# Proposal: more Pythonic joins and other SQL operators

**Status: partly built, the rest undecided.** For [#71](https://github.com/kfkelvinng/sqlite-store/issues/71). Updated for 0.9.0.

- **Built:** `@` for joins, in 0.9.0 ([#81](https://github.com/kfkelvinng/sqlite-store/pull/81)), and an error for another table's columns, in 0.8.2 ([#79](https://github.com/kfkelvinng/sqlite-store/pull/79)). See [table.md](table.md#joins) for how joins work now.
- **Undecided:** everything else on this page, such as subqueries, text matching and `group_by()`. None of it is built, and the way to write it needs more thought.

| Idea in #71 | Verdict | Write instead |
|---|---|---|
| `orders[orders.user == users.uid]` | ❌ Unclear what it returns. Raises an error [since 0.8.2](#fixed-another-tables-columns) | `(orders @ users)[...]` |
| `(orders @ users)[orders.user == users.uid]` | ✅ **Built in 0.9.0** | – |
| `... \| (users.uid == None)` for a left join | ❌ Already means something else | `join(..., how="left")`, as now |
| `users.uid is None` | ❌ Python doesn't let a library change `is` | `users.uid == None` |
| `orders.user in users[...].uid` | ❌ Python turns the result of `in` into `True` or `False` | `orders.user.isin(users[...].uid)` |
| `users.name.like("A*")` | ✅ But `*` belongs to `GLOB`; `LIKE` uses `%` | `glob("A*")` or `startswith("A")` |

With the recommended parts, a program would look like this. Only the join works today:

```python
from sqlite_shelve import Connection

with Connection() as conn:
    users, orders = conn.table("users"), conn.table("orders")
    users.extend([{"uid": "u1", "name": "Ann", "city": "HK"}, {"uid": "u2", "name": "Bob", "city": "LDN"}])
    orders.extend([{"user": "u1", "total": 30}, {"user": "u2", "total": 80}, {"user": "u1", "total": 7}])

    # join: works since 0.9.0
    sales = (orders @ users)[orders.user == users.uid]
    print([(order["total"], user["name"]) for order, user in sales])  # [(30, 'Ann'), (80, 'Bob'), (7, 'Ann')]

    # subquery: proposed
    from_a = orders[orders.user.isin(users[users.name.startswith("A")].uid)]
    print([order["total"] for order in from_a])  # [30, 7]

    # totals for each group: proposed
    print(list(sales.group_by(users.city).select(users.city, orders.total.sum())))  # [('HK', 37), ('LDN', 80)]
```

- [Fixed: another table's columns](#fixed-another-tables-columns)
- [Joins](#joins)
- [Left joins](#left-joins)
- [Subqueries](#subqueries)
- [Other SQL operators](#other-sql-operators)
- [Speed](#speed)
- [Decisions to make](#decisions-to-make)
- [Plan](#plan)

## Fixed: another table's columns

Writing this proposal turned up a bug. Up to 0.8.1, `orders[...]` ignored which table a column belongs to, and looked up its name in `orders`. A column that `orders` doesn't have counted as missing:

| Code | Up to 0.8.1 |
|---|---|
| `orders[orders.user == users.uid]` | No rows and no error, whatever the data |
| `orders[users.uid == None]` | **Every** row |
| `del orders[users.uid == None]` | **Deleted every row** |

Since 0.8.2 all three raise `ValueError` and suggest `join()`. A column from another object for the *same* table, such as a second `conn.table("orders")`, still works.

## Joins

### `orders[orders.user == users.uid]`

- **For:** the shortest, and nothing new to learn.
- **Against:**
  - `orders[...]` gives rows of `orders`, as dicts. Here it would have to give pairs, so the type of the result would depend on what's inside the condition.
  - It could just as well mean "orders that have a user", with each order once. That's a [subquery](#subqueries).
  - `orders[...].total = 0` and `del orders[...]` work on a selection, but a join can't be written to.
  - One wrong name, such as `users.total` for `orders.total`, would turn a filter into a join instead of raising an error.

**Not recommended.**

### `(orders @ users)[orders.user == users.uid]`

**Built in 0.9.0.** These were the reasons:

- **For:**
  - `@` shows that the result is pairs, and in which order.
  - It extends to more tables, `(a @ b @ c)[...]`, and to shelves and documents, `(hits @ pages)[hits.url == pages.key]`.
  - It was a small addition: it builds the same `Join` as `join()`, so `len()`, `select()`, `.sql` and `explain()` all work.
- **Against:**
  - `@` means matrix multiplication in NumPy, so readers have to learn it. `*` would suit "every combination" better, but looks like arithmetic.
  - It's a second way to do what `join()` does.
  - The brackets around `orders @ users` are needed: `orders @ users[...]` filters `users` first.
  - **Without a condition it means every combination.** 100,000 orders and 10,000 users would give a billion pairs.

**So it has a safeguard:** using it raises `TypeError` until the condition mentions every table added with `@`. That catches a forgotten condition, though not every bad one: `(orders @ users)[users.city == "HK"]` mentions `users` but doesn't match it with `orders`. `join()` stays, for left joins and for anyone who finds it clearer.

## Left joins

The suggestion was `(orders @ users)[(orders.user == users.uid) | (users.uid == None)]`.

**It can't be `is None`.** Python doesn't let objects change what `is` does, so `users.uid is None` is simply `False` before the library sees it. No error is possible either: the left join would quietly become an ordinary one.

**`== None` works in Python, but already has a meaning:** "or the user has no `uid`". With orders for `u1`, `u2` and `u9`, and users Ann (`u1`), Bob (`u2`) and Al, who has no `uid`:

| | Result |
|---|---|
| A left join | `u1` Ann, `u2` Bob, **`u9` None** |
| The condition as SQL | `u1` Ann, `u1` **Al**, `u2` Bob, `u2` **Al**, `u9` **Al** |

The library could recognise this pattern and run a left join instead. Then adding or rearranging part of a condition could change its meaning, and the literal question could no longer be asked.

| Other spellings | For | Against |
|---|---|---|
| `orders.join(users, on, how="left")` | Exists, clear, and the same word as in pandas | Longer |
| `(orders @ users.optional())[on]` | Short, and matches `@` | Unclear whether a second condition is part of the match or a filter, which matters in a left join |
| `orders.left_join(users, on)` | Clear | Another name for something that exists |

**Recommended: keep `how="left"`.** A left join needs to know which conditions are for matching and which filter the result. `join(on)[filter]` keeps them apart. To find rows with *no* match, a subquery is shorter: `orders[~orders.user.isin(users.uid)]`.

## Subqueries

**`in` can't work.** Python converts the result of `x in y` to `True` or `False`, so there is no query left to run. Today it raises an unhelpful `TypeError`, or gives `False` if the selection is empty. It should always raise one that suggests `isin()`.

There is a trick: `__contains__` could remember the query, return `True`, and leave `orders[...]` to pick it up. But `not in` would look the same as `in`, and combining it with `&` or `|` could give wrong results without an error. **Not recommended.** pandas has `isin()` and SQLAlchemy has `in_()` because `in` can't do this.

**Recommended: let `isin()` take a column of a selection or table.** It takes only a list of values today.

```python
orders[orders.user.isin(users[users.city == "HK"].uid)]   # orders from Hong Kong
orders[~orders.user.isin(users.uid)]                      # orders whose user doesn't exist
orders[orders.user.isin(users[users.city == "HK"].uid)].flag = 1   # and update them
```

- **For:**
  - It reads almost like the suggestion, and each order appears once, however many users match.
  - The result is an ordinary selection, so it can be updated, deleted, sorted and limited.
  - It has no limit on size. `isin()` with a list of 33,000 values fails today with `too many SQL variables`.
- **Against:**
  - `users[...].uid` is new. Setting `users[...].uid = 1` works today, so reading it is a natural partner, but it gives a column to use in a query and not the values.
  - A column named like a method, such as `max`, needs `users[...]["max"]`, as with tables.

**Missing values need care.** In SQL, `NOT IN` matches nothing at all if the list contains a single `NULL`. So the subquery should leave out missing values, and the second example then does what it says. The prototype does this.

## Other SQL operators

### Worth adding

| SQL | Proposed | Notes |
|---|---|---|
| `GROUP BY` | `orders.group_by(orders.user).select(orders.user, orders.total.sum())` | The biggest gap: today it takes a Python loop over every row. Also works on a join. Columns gain `sum()`, `mean()`, `min()`, `max()` and `count()`. |
| `HAVING` | `orders.group_by(orders.user)[orders.total.sum() > 50]` | A condition on groups, in brackets like any other |
| `GLOB` | `users.name.glob("A*")` | `*` and `?`, as with file names. Case matters. Can use an index. |
| `GLOB 'A*'` | `users.name.startswith("A")` | The same as the `str` method, with `*` and `?` in the text taken literally |
| `LIKE` | `users.name.like("a%")` | `%` and `_`. Ignores case, but only for A–Z. **Didn't use an ordinary index** in the test. |
| `\|\|` | `users.first.concat(" ", users.last)` | `+` on text silently gives `0` today, because SQL adds numbers only. It can't be switched automatically, as columns have no type. |
| `COALESCE` | `users.city.fillna("?")` | The pandas name |
| `DISTINCT` | `users.unique("city")` | Different values, as in pandas |
| `OFFSET` | `orders.order_by("total")[10:20]` | A slice, as with a list. Only for whole numbers from 0 up. |
| `ORDER BY`, `LIMIT` | `sales.order_by(orders.total).limit(10)` | They exist for tables but not for joins |
| `ORDER BY a DESC, b` | `orders.order_by(orders.day.desc(), orders.total)` | `desc=True` applies to every column today |

### Possible, but SQL and Python disagree

| Python | Problem |
|---|---|
| `t.x % 3` | `-5 % 3` is `1` in Python and `-2` in SQLite |
| `t.x // 2` | `-7 // 2` is `-4` in Python and `-3` in SQLite |
| `round(t.x)` | `2.5` becomes `2` in Python and `3` in SQLite |
| `t.x ** 2` | SQLite only has `pow()` in some builds: it was missing with Python 3.9 here |

`/` already follows Python and not SQL, so these should too. `%` and `//` can, with a longer expression. **Recommended: wait until someone asks.**

### Not recommended

| SQL | Why not |
|---|---|
| `UNION`, `INTERSECT`, `EXCEPT` | For one table, `t[a \| b]`, `t[a & b]` and `t[a & ~b]` do the same. Two tables rarely have the same columns here. |
| `RIGHT JOIN`, `FULL JOIN` | Swap the tables for a right join. Both need SQLite 3.39, newer than the 3.37 in Python 3.9 here. |
| `EXISTS` | `isin()` covers the usual case |
| `CASE`, window functions, `WITH` | Python versions would be harder to read than the SQL |

## Speed

100,000 orders and 10,000 users, on Python 3.11. Measured with a prototype, before 0.9.0. The last column is a loop or a second query in Python.

| Query | No index | With indexes | Without the new feature |
|---|---|---|---|
| Join with `@`, one city (built) | 144 ms | 6.4 ms | `join()`: 141 ms, and 6.7 ms with indexes |
| Subquery, one city (4,948 orders) | 61 ms | 15 ms | Two queries: 58 ms, and 16 ms with indexes |
| Total for each user | 97 ms | 74 ms | Python loop: 260 ms |

So `@` and subqueries are about convenience. In this test they were about as fast as what you can write today. `group_by()` was about 3 times faster.

The prototype covered `@`, `isin()` with a subquery, `glob()`, `like()`, `startswith()` and `group_by()`. It ran on Python 3.9 and 3.11 on one Windows PC. The rest of the operators above haven't been tried.haven't been tried.

## Decisions to make

Decided: `@` is worth having next to `join()`, and it needs a condition.

Still open:

1. **How should a subquery be written?** There's no safe way to make `in` work. Recommended: `isin()` with a column of a selection. The new part to be comfortable with is that `users[...].uid` means a column to use in a query, not the values.
2. **`group_by().select()`, or a dict such as `{"HK": 37}`?** Recommended: `select()`, which allows several columns and matches joins.
3. **Which of the smaller operators are worth it?** Each is one more thing to learn and to keep working.

## Plan

Done:

- An error for columns of another table (0.8.2).
- `@` (0.9.0).

If the rest goes ahead, one PR each, with tests, docs and usage examples in the README, most useful first:

1. `isin()` with a subquery, a helpful error for `in`, and `glob()`, `startswith()` and `like()`.
2. `group_by()`, with conditions on groups.
3. `order_by()` and `limit()` on joins, then the smaller items: `concat()`, `fillna()`, `unique()`, slices and `desc()`.
