# Proposal: more Pythonic joins and other SQL operators

**Status: proposal, not built.** For [#71](https://github.com/kfkelvinng/sqlite-store/issues/71). It builds on the joins described in [table.md](table.md#joins).

| Idea in #71 | Verdict | Write instead |
|---|---|---|
| `orders[orders.user == users.uid]` | ❌ Unclear what it returns. Today it's worse: [it gives wrong results silently](#a-problem-to-fix-first) | `(orders @ users)[...]` |
| `(orders @ users)[orders.user == users.uid]` | ✅ Works well, with one safeguard | – |
| `... \| (users.uid == None)` for a left join | ❌ Already means something else | `join(..., how="left")`, as now |
| `users.uid is None` | ❌ Python doesn't let a library change `is` | `users.uid == None` |
| `orders.user in users[...].uid` | ❌ Python turns the result of `in` into `True` or `False` | `orders.user.isin(users[...].uid)` |
| `users.name.like("A*")` | ✅ But `*` belongs to `GLOB`; `LIKE` uses `%` | `glob("A*")` or `startswith("A")` |

With the recommended parts, a program would look like this:

```python
from sqlite_shelve import Connection

with Connection() as conn:
    users, orders = conn.table("users"), conn.table("orders")
    users.extend([{"uid": "u1", "name": "Ann", "city": "HK"}, {"uid": "u2", "name": "Bob", "city": "LDN"}])
    orders.extend([{"user": "u1", "total": 30}, {"user": "u2", "total": 80}, {"user": "u1", "total": 7}])

    # join
    sales = (orders @ users)[orders.user == users.uid]
    print([(order["total"], user["name"]) for order, user in sales])  # [(30, 'Ann'), (80, 'Bob'), (7, 'Ann')]

    # subquery
    from_a = orders[orders.user.isin(users[users.name.startswith("A")].uid)]
    print([order["total"] for order in from_a])  # [30, 7]

    # totals for each group
    print(list(sales.group_by(users.city).select(users.city, orders.total.sum())))  # [('HK', 37), ('LDN', 80)]
```

- [A problem to fix first](#a-problem-to-fix-first)
- [Joins](#joins)
- [Left joins](#left-joins)
- [Subqueries](#subqueries)
- [Other SQL operators](#other-sql-operators)
- [Speed](#speed)
- [Decisions to make](#decisions-to-make)
- [Plan](#plan)

## A problem to fix first

`orders[...]` ignores which table a column belongs to, and looks up its name in `orders`. A column that `orders` doesn't have counts as missing. So in 0.8.1:

| Code | What happens |
|---|---|
| `orders[orders.user == users.uid]` | No rows and no error, whatever the data |
| `orders[users.uid == None]` | **Every** row |
| `del orders[users.uid == None]` | **Deletes every row** |

These should raise `ValueError` and suggest the join. This is worth doing whatever happens to the rest. A column from another object for the *same* table, such as a second `conn.table("orders")`, should keep working.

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

- **For:**
  - `@` shows that the result is pairs, and in which order.
  - It extends to more tables, `(a @ b @ c)[...]`, and to shelves and documents, `(hits @ pages)[hits.url == pages.key]`.
  - It's a small addition: it builds the same `Join` as `join()`, so `len()`, `select()`, `.sql` and `explain()` all work.
- **Against:**
  - `@` means matrix multiplication in NumPy, so readers have to learn it. `*` would suit "every combination" better, but looks like arithmetic.
  - It's a second way to do what `join()` does.
  - The brackets are needed: `orders @ users[...]` filters `users` first.
  - **Without a condition it means every combination.** 100,000 orders and 10,000 users would give a billion pairs.

**Recommended, with a safeguard:** using it raises `TypeError` until the condition mentions every table added with `@`. That catches a forgotten condition, though not every bad one: `(orders @ users)[users.city == "HK"]` mentions `users` but doesn't match it with `orders`. `join()` stays, for left joins and for anyone who finds it clearer.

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
| `(orders @ users.optional())[on]` | Short | Unclear whether a second condition is part of the match or a filter, which matters in a left join |
| `orders.left_join(users, on)` | Clear | Another name for something that exists |

**Recommended: keep `how="left"`.** A left join needs to know which conditions are for matching and which filter the result. `join(on)[filter]` keeps them apart. To find rows with *no* match, a subquery is shorter: `orders[~orders.user.isin(users.uid)]`.

## Subqueries

**`in` can't work.** Python converts the result of `x in y` to `True` or `False`, so there is no query left to run. Today it raises an unhelpful `TypeError`, or gives `False` if the selection is empty. It should always raise one that suggests `isin()`.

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

100,000 orders and 10,000 users, on Python 3.11 with the prototype. The last column is a loop or a second query in Python.

| Query | No index | With indexes | Without the new feature |
|---|---|---|---|
| Join with `@`, one city | 144 ms | 6.4 ms | `join()`: 141 ms, and 6.7 ms with indexes |
| Subquery, one city (4,948 orders) | 61 ms | 15 ms | Two queries: 58 ms, and 16 ms with indexes |
| Total for each user | 97 ms | 74 ms | Python loop: 260 ms |

So `@` and subqueries are about convenience. In this test they were about as fast as what you can write today. `group_by()` was about 3 times faster.

The prototype covers `@`, `isin()` with a subquery, `glob()`, `like()`, `startswith()`, `group_by()` and the error for another table's columns. It ran on Python 3.9 and 3.11 on one Windows PC. On 3.11, 126 of the 127 existing table and join tests pass. The other one expects `TypeError` when a shelf's key is used on a table alone, where the prototype raises `ValueError`; the real version should keep `TypeError`. The rest of the operators above haven't been tried.

## Decisions to make

1. **Is `@` worth having next to `join()`?** Recommended: yes. It's short and adds little code, but it isn't faster and does nothing that `join()` can't.
2. **Should `(orders @ users)` with no condition raise an error?** Recommended: yes. Every combination is rarely what someone wants.
3. **Is `isin()` fine instead of `in`?** There's no way to make `in` work, so the choice is between `isin()` and a new name.
4. **`group_by().select()`, or a dict such as `{"HK": 37}`?** Recommended: `select()`, which allows several columns and matches joins.

## Plan

One PR each, with tests, docs and usage examples in the README, most useful first:

1. An error for columns of another table, and a helpful one for `in`.
2. `isin()` with a subquery, `glob()`, `startswith()` and `like()`.
3. `group_by()`, with conditions on groups.
4. `@`.
5. `order_by()` and `limit()` on joins, then the smaller items: `concat()`, `fillna()`, `unique()`, slices and `desc()`.
