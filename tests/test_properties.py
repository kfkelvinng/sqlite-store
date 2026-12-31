"""Property-based tests: random operations on a store have to match a plain Python model.

Hypothesis makes up the operations and, when one breaks a rule, shrinks it to a
short example. A store is compared with a dict, a list of rows or a nested loop,
whose behaviour is obvious, instead of with expected values written by hand.

    python -m pytest tests/test_properties.py --hypothesis-show-statistics
"""
import json
import operator
import os
import tempfile

import pytest

import sqlite_shelve as ss

pytest.importorskip("hypothesis", reason="these tests need: pip install hypothesis")

from hypothesis import HealthCheck, given, settings, strategies as st  # noqa: E402
from hypothesis.stateful import (  # noqa: E402
    RuleBasedStateMachine, initialize, invariant, precondition, rule)

# deadline=None: a slow disk isn't a bug. On CI, Hypothesis picks the same examples every time.
MACHINES = settings(max_examples=60, stateful_step_count=30, deadline=None,
                    suppress_health_check=[HealthCheck.too_slow])
QUERIES = settings(max_examples=300, deadline=None, suppress_health_check=[HealthCheck.too_slow])

with ss.Connection() as _conn:
    HAS_JSON = _conn.sqlite_has_json()

INT64 = st.integers(-2 ** 63, 2 ** 63 - 1)
FLOATS = st.floats(allow_nan=False, allow_infinity=False)
KEYS = st.sampled_from(["a", "b", "c", "A", "", "1", "a.b", "é", "x\x00y"]) | st.text(max_size=5)


# --- a shelf is a dict that survives a crash, up to the last flush ------------

PICKLED = st.recursive(
    st.none() | st.booleans() | st.integers() | FLOATS | st.text(max_size=20) | st.binary(max_size=20),
    lambda inner: st.lists(inner, max_size=3) | st.tuples(inner, inner)
    | st.dictionaries(st.text(max_size=3) | st.integers(), inner, max_size=3),
    max_leaves=8) | st.frozensets(st.integers()) | st.integers(0, 5000).map(lambda n: "abc " * n)

FORMATS = st.sampled_from([
    {}, {"compresslevel": 0}, {"compresslevel": 9}, {"compression": "zlib"}, {"compression": "bz2"},
    {"compression": "xz", "compresslevel": 0}])


class ShelfMachine(RuleBasedStateMachine):
    """self.now is what this connection should see, and self.saved what a crash would leave."""

    def __init__(self):
        super().__init__()
        self.folder = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.folder.name, "store.db")
        self.now, self.saved = {}, {}
        self.other = None

    @initialize(options=FORMATS)
    def open(self, options):
        self.conn = ss.Connection(self.path)
        self.shelf = self.conn.shelve("s", **options)
        self.other = ss.Connection(self.path)

    def teardown(self):
        if self.other is not None:
            self.other.close()
            self.conn.close()
        self.folder.cleanup()

    @rule(key=KEYS, value=PICKLED)
    def store(self, key, value):
        self.shelf[key] = value
        self.now[key] = value

    @rule(pairs=st.lists(st.tuples(KEYS, PICKLED), max_size=5))
    def update(self, pairs):
        self.shelf.update(pairs)
        self.now.update(pairs)

    @rule(key=KEYS)
    def delete(self, key):
        if key in self.now:
            del self.shelf[key]
            del self.now[key]
        else:
            with pytest.raises(KeyError):
                del self.shelf[key]

    @rule(key=KEYS, value=PICKLED)
    def setdefault(self, key, value):
        assert self.shelf.setdefault(key, value) == self.now.setdefault(key, value)

    @rule(key=KEYS)
    def pop(self, key):
        assert self.shelf.pop(key, "nothing") == self.now.pop(key, "nothing")

    @rule()
    def clear(self):
        self.shelf.clear()
        self.now.clear()

    @rule(key=KEYS, value=PICKLED)
    def acquire(self, key, value):
        assert self.shelf.acquire(key, value) == (key not in self.now)
        self.now.setdefault(key, value)
        self.saved = dict(self.now)  # it saves at once, with everything before it

    @rule()
    def replace_while_looping(self):
        seen = []
        for key, value in self.shelf.items():
            seen.append(key)
            self.shelf[key] = [value]
            self.now[key] = [self.now[key]]
        assert seen == list(self.now)

    @rule(n=st.integers(20, 40))
    def add_similar_values_and_build_a_dictionary(self, n):
        if self.shelf._compression not in ("gzip", "zlib") or self.shelf._compresslevel == 0:
            return
        records = {f"user-{i}": {"name": f"User {i}", "email": f"user{i}@example.com"} for i in range(n)}
        self.shelf.update(records)
        self.now.update(records)
        if self.shelf.build_dictionary() > 0:
            self.saved = dict(self.now)

    @rule()
    def flush(self):
        self.conn.flush()
        self.saved = dict(self.now)

    @rule(options=FORMATS)
    def close_and_reopen(self, options):
        self.conn.close()
        self.saved = dict(self.now)
        self.reopen(options)

    @rule(options=FORMATS)
    def crash_and_reopen(self, options):
        self.conn._conn.close()  # SQLite's own close: what wasn't flushed is lost, as when a process dies
        self.now = dict(self.saved)
        self.reopen(options)

    def reopen(self, options):
        self.conn = ss.Connection(self.path)
        self.shelf = self.conn.shelve("s", **options)

    @invariant()
    def matches_the_dict(self):
        if self.other is None:
            return
        assert list(self.shelf.items()) == list(self.now.items())  # in the same order, too
        assert sorted(self.shelf) == sorted(self.now)
        assert len(self.shelf) == len(self.now)
        for key in ("a", "A", "", "missing"):
            assert (key in self.shelf) == (key in self.now)
            assert self.shelf.get(key) == self.now.get(key)

    @invariant()
    def another_connection_sees_only_what_was_saved(self):
        if self.other is not None:
            assert dict(self.other.shelve("s", mode="r").items()) == self.saved


TestShelf = ShelfMachine.TestCase
TestShelf.settings = MACHINES


# --- documents: SQL, SQL with an index and Python all find the same -----------

# Only text without a null character: see test_known_differences_between_sql_and_python
TEXT = st.text(st.characters(codec="utf-8", exclude_characters="\0"), max_size=5)
FIELDS = st.sampled_from(["a", "b", "a b", "é", "$", "0"])
SCALARS = (st.none() | st.booleans() | st.integers(-3, 3) | st.sampled_from([0.5, 1.0, -0.0, "", "1", "a", "null", "é", "[]"])
           | INT64 | FLOATS | TEXT)
VALUES = st.recursive(SCALARS, lambda inner: st.lists(inner, max_size=2)
                      | st.dictionaries(FIELDS, inner, max_size=3), max_leaves=5)
DOCUMENTS = st.dictionaries(FIELDS, VALUES, max_size=4) | VALUES
MISSING = object()


def field_of(doc, field):
    for part in field.split("."):
        if not isinstance(doc, dict) or part not in doc:
            return MISSING
        doc = doc[part]
    return doc


def fields_of(doc, prefix=""):
    """Every (dotted name, value) in a document, to look for with find()."""
    for name, value in doc.items() if isinstance(doc, dict) else ():
        if isinstance(value, dict):
            yield from fields_of(value, f"{prefix}{name}.")
        if isinstance(value, (dict, list)):
            value = json.dumps(value, separators=(",", ":"))  # this text must not find the object itself
        yield prefix + name, value


def known_difference(field, value):
    """Searches that find() gets wrong in SQL: test_known_differences_between_sql_and_python has them."""
    return not (field.isascii() and field.isprintable()) or (
        isinstance(value, float) and value != 0 and not (1e-5 < abs(value) < 1e15 and float(f"{value:.15g}") == value))


def equal(found, wanted):
    """find()'s rule, from json.md: as in Python, but only for single values."""
    if found is MISSING or isinstance(found, (list, dict)):
        return False
    return found is None if wanted is None else found == wanted


@QUERIES
@given(data=st.data(), docs=st.dictionaries(KEYS, DOCUMENTS, max_size=5))
def test_find_matches_python(data, docs):
    # mostly look for what the documents have, or almost every search would find nothing
    present = [pair for doc in docs.values() for pair in fields_of(doc) if not known_difference(*pair)]
    pairs = st.tuples(st.lists(FIELDS, min_size=1, max_size=2).map(".".join), SCALARS).filter(
        lambda pair: not known_difference(*pair))
    if present:
        pairs = st.sampled_from(present) | st.sampled_from(present) | pairs
    where = dict(data.draw(st.lists(pairs, max_size=2), label="where"))
    expected = {k: d for k, d in docs.items() if all(equal(field_of(d, f), v) for f, v in where.items())}

    for sql_json, index in [(False, False)] + [(True, False), (True, True)] * HAS_JSON:
        with ss.Connection(sql_json=sql_json) as conn:
            stored = conn.documents("d")
            stored.update(docs)
            for field in where if index else ():
                stored.create_index(field)
            assert dict(stored.items()) == docs
            assert dict(stored.find(where)) == expected, f"sql_json={sql_json}, index={index}"


@pytest.mark.skipif(not HAS_JSON, reason="needs SQLite's JSON functions")
@pytest.mark.xfail(raises=(AssertionError, OverflowError),
                   reason="find() in SQL differs from Python here, on this version of SQLite")
@pytest.mark.parametrize("doc, where, found", [
    ({"é": 1}, {"é": 1}, True),
    ({"a\tb": 1}, {"a\tb": 1}, True),
    ({"a": 14.455526098472493}, {"a": 14.455526098472493}, True),
    ({"a": "x\0y"}, {"a": "x\0y"}, True),
    ({"a": "x\0y"}, {"a": "x"}, False),
    ({"a": 2 ** 64}, {"a": 2 ** 64}, True),
], ids=["accented field", "field with a tab", "17-digit number", "null character", "text before a null character",
        "number over 64 bits"])
def test_known_differences_between_sql_and_python(doc, where, found):
    """Bugs these tests have found that aren't fixed. A newer SQLite may not have them all."""
    with ss.Connection(sql_json=False) as conn:
        docs = conn.documents()
        docs["k"] = doc
        if bool(list(docs.find(where))) != found:
            raise RuntimeError("find() in Python is wrong too")
    with ss.Connection(sql_json=True) as conn:
        docs = conn.documents()
        docs["k"] = doc
        assert bool(list(docs.find(where))) == found


# --- a table is a list of rows ------------------------------------------------

COLUMNS = ("x", "y", "z")
CELLS = (st.none() | st.integers(0, 2) | st.booleans() | st.integers(-3, 3) | st.sampled_from([0.5, 1.0, "", "1", "a", "B", "é", b"", b"a"])
         | INT64 | FLOATS | st.text(max_size=3))
NUMBERS = st.integers(-3, 3) | st.sampled_from([0.5, -1.5, 2.0])
ROWS = st.dictionaries(st.sampled_from(COLUMNS), CELLS, max_size=3)


def rank(value):
    """SQLite's order: missing, then numbers, then text, then bytes."""
    if value is None:
        return 0, 0
    return (1, value) if isinstance(value, (int, float)) else (2 if isinstance(value, str) else 3, value)


def compare(op):
    """A comparison with a missing value is neither true nor false, which is None here."""
    return lambda a, b: None if a is None or b is None else op(rank(a), rank(b))


def and_(a, b):
    return False if a is False or b is False else None if a is None or b is None else True


def not_(a):
    return None if a is None else not a


COMPARISONS = [operator.eq, operator.ne, operator.lt, operator.le, operator.gt, operator.ge]


@st.composite
def conditions(draw, depth=2):
    """A condition twice: a function from a table to its query, and one from a row to True, False or None."""
    kind = draw(st.sampled_from(["value", "columns", "sum", "null", "isin", "between", "id"]
                                + ["and", "or", "not"] * (depth > 0)))
    x, y = draw(st.sampled_from(COLUMNS)), draw(st.sampled_from(COLUMNS))
    op = draw(st.sampled_from(COMPARISONS))
    if kind in ("and", "or"):
        (q, f), (r, g) = draw(conditions(depth - 1)), draw(conditions(depth - 1))
        if kind == "and":
            return lambda t: q(t) & r(t), lambda row: and_(f(row), g(row))
        return lambda t: q(t) | r(t), lambda row: not_(and_(not_(f(row)), not_(g(row))))
    if kind == "not":
        q, f = draw(conditions(depth - 1))
        return lambda t: ~q(t), lambda row: not_(f(row))
    if kind == "columns":
        return lambda t: op(t[x], t[y]), lambda row: compare(op)(row[x], row[y])
    if kind == "null":
        q = draw(st.sampled_from([lambda c: c == None, lambda c: c.isnull(), lambda c: ~c.notnull()]))  # noqa: E711
        return lambda t: q(t[x]), lambda row: row[x] is None
    if kind == "isin":
        values = draw(st.lists(CELLS.filter(lambda v: v is not None), max_size=3))
        return (lambda t: t[x].isin(values),
                lambda row: False if not values else None if row[x] is None
                else any(rank(row[x]) == rank(v) for v in values))
    if kind == "id":
        n = draw(st.integers(0, 8))
        return lambda t: op(t.id, n), lambda row: op(row["id"], n)
    low, high = (draw(CELLS.filter(lambda v: v is not None)) for _ in range(2))
    if kind == "between":
        return (lambda t: t[x].between(low, high),
                lambda row: and_(compare(operator.ge)(row[x], low), compare(operator.le)(row[x], high)))
    if kind == "sum":  # arithmetic, on the row's id: it is always a small number
        a, b, half = draw(NUMBERS), draw(NUMBERS), draw(st.integers(-4, 8)) / 2
        return lambda t: op((-t.id * a + b) / 2, half), lambda row: op((-row["id"] * a + b) / 2, half)
    return lambda t: op(t[x], low), lambda row: compare(op)(row[x], low)


@st.composite
def selections(draw):
    """Some rows, twice: a function from a table to a Selection, and one from the list of rows to a list."""
    steps = draw(st.lists(st.one_of(
        conditions().map(lambda c: ("where", c)),
        st.tuples(st.just("order"), st.lists(st.sampled_from(COLUMNS), min_size=1, max_size=2), st.booleans()),
        st.integers(0, 6).map(lambda n: ("limit", n))), min_size=1, max_size=4))

    def query(t):
        s = t
        for step in steps:
            if step[0] == "where":
                s = s[step[1][0](t)]
            elif step[0] == "order":
                s = s.order_by(*step[1], desc=step[2])
            else:
                s = s.limit(step[1])
        return s

    def model(rows):
        for step in steps:
            if step[0] == "where":
                rows = [row for row in rows if step[1][1](row)]
            elif step[0] == "order":
                rows = sorted(rows, key=lambda row: ([rank(row[c]) for c in step[1]], row["id"]), reverse=step[2])
            else:
                rows = rows[:step[1]]
        return rows
    return query, model


class TableMachine(RuleBasedStateMachine):
    def __init__(self):
        super().__init__()
        self.conn = ss.Connection()
        self.table = self.conn.table("t")
        self.rows = []

    @initialize(rows=st.lists(ROWS, min_size=3, max_size=6))
    def start_with_some_rows(self, rows):
        self.extend(rows)

    def teardown(self):
        self.conn.close()

    def new_row(self, row):
        # like SQLite, the next id follows the largest one in the table
        self.rows.append({"id": max((r["id"] for r in self.rows), default=0) + 1, **dict.fromkeys(COLUMNS), **row})
        return self.rows[-1]["id"]

    @rule(row=ROWS)
    def append(self, row):
        assert self.table.append(row) == self.new_row(row)

    @rule(rows=st.lists(ROWS, max_size=5))
    def extend(self, rows):
        assert self.table.extend(rows) == [self.new_row(row) for row in rows]

    @rule(selection=selections())
    def select(self, selection):
        query, model = selection
        found, expected = query(self.table), model(self.rows)
        assert [self.whole(row) for row in found] == expected
        assert len(found) == len(expected)

    @rule(selection=selections(), column=st.sampled_from(COLUMNS))
    def aggregate(self, selection, column):
        query, model = selection
        found, rows = query(self.table), model(self.rows)
        values = sorted((row[column] for row in rows if row[column] is not None), key=rank)
        assert found.max(column) == (values[-1] if values else None)
        assert found.min(column) == (values[0] if values else None)
        ids = [row["id"] for row in rows]
        assert found.sum("id") == sum(ids)
        assert found.mean("id") == (pytest.approx(sum(ids) / len(ids)) if ids else None)

    @rule(selection=selections(), values=ROWS)
    def update(self, selection, values):
        query, model = selection
        changed = model(self.rows)
        assert query(self.table).update(values) == (len(changed) if values else 0)
        for row in changed:
            row.update(values)

    @rule(selection=selections())
    def delete(self, selection):
        query, model = selection
        gone = [row["id"] for row in model(self.rows)]
        assert query(self.table).delete() == len(gone)
        self.rows = [row for row in self.rows if row["id"] not in gone]

    @rule(row_id=st.integers(1, 8), values=ROWS)
    def one_row(self, row_id, values):
        row = next((row for row in self.rows if row["id"] == row_id), None)
        if row is None:
            with pytest.raises(KeyError):
                self.table[row_id]
            with pytest.raises(KeyError):
                del self.table[row_id]
        elif values:
            self.table[row_id] = values
            row.update(values)
            assert self.whole(self.table[row_id]) == row

    @rule(columns=st.lists(st.sampled_from(COLUMNS), min_size=1, max_size=2, unique=True))
    def create_index(self, columns):
        self.table.create_index(*columns)  # it may change how rows are found, but not which

    @staticmethod
    def whole(row):
        """The row with every column, as a column doesn't exist until a row sets it."""
        return {"id": None, **dict.fromkeys(COLUMNS), **row}

    @invariant()
    def matches_the_list(self):
        assert [self.whole(row) for row in self.table] == self.rows
        assert len(self.table) == len(self.rows)


TestTable = TableMachine.TestCase
TestTable.settings = MACHINES


@QUERIES
@given(x=st.none() | NUMBERS, y=st.none() | NUMBERS,
       op=st.sampled_from([operator.add, operator.sub, operator.mul, operator.truediv]))
def test_arithmetic_matches_python(x, y, op):
    if x is None or y is None or (op is operator.truediv and y == 0):
        expected = None  # nothing can be worked out, so the result is missing
    else:
        expected = pytest.approx(op(x, y))
    with ss.Connection() as conn:
        t = conn.table("t")
        t.append(x=x, y=y)
        assert t.max(op(t.x, t.y)) == expected
        if y is not None:
            assert t.max(op(t.x, y)) == expected
        if x is not None:
            assert t.max(op(x, t.y)) == expected
        assert t.max(-t.x) == (None if x is None else -x)


# --- a join is a nested loop --------------------------------------------------

SMALL = st.dictionaries(st.sampled_from(COLUMNS), st.none() | st.integers(0, 2) | st.sampled_from(["0", "a", 1.0]),
                        max_size=3)


@QUERIES
@given(left=st.lists(SMALL, max_size=5), right=st.lists(SMALL, max_size=5), where=conditions(1), index=st.booleans(),
       on=st.tuples(st.sampled_from(COLUMNS), st.sampled_from(COMPARISONS), st.sampled_from(COLUMNS)))
def test_join_matches_a_nested_loop(left, right, where, index, on):
    x, op, y = on
    query, model = where

    def matches(a, b):
        return compare(op)(a[x], b[y]) is True

    with ss.Connection() as conn:
        a, b = conn.table("a"), conn.table("b")
        a.extend(left)
        b.extend(right)
        if index:
            a.create_index(x)
            b.create_index(y)
        whole = TableMachine.whole
        rows_a, rows_b = [whole(row) for row in a], [whole(row) for row in b]
        inner = [(p, q) for p in rows_a for q in rows_b if matches(p, q)]
        outer = [pair for p in rows_a for pair in ([(p, q) for q in rows_b if matches(p, q)] or [(p, None)])]

        def found(join):
            return [(whole(p), q and whole(q)) for p, q in join]

        assert found(a.join(b, op(a[x], b[y]))) == inner
        assert found((a @ b)[op(a[x], b[y])]) == inner
        assert found(a.join(b, op(a[x], b[y]), how="left")) == outer
        filtered = a.join(b, op(a[x], b[y]))[query(b)]
        assert found(filtered) == [(p, q) for p, q in inner if model(q)]
        assert len(filtered) == len(found(filtered))
