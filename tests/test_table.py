import collections
import dataclasses
import sqlite3

import pytest

import sqlite_shelve as ss

ROWS = [
    {"x": 5, "y": 2},
    {"x": 1, "y": 9},
    {"x": 7, "label": "a"},
    {"x": 4, "y": 4, "label": "b"},
]


@pytest.fixture
def t():
    with ss.Connection() as conn:
        table = conn.table("points")
        table.extend(ROWS)
        yield table


def ids(selection):
    return [row["id"] for row in selection]


# --- schema-less writes -------------------------------------------------------

def test_append_returns_ids_and_adds_columns(t):
    assert t.columns == ["x", "y", "label"]
    assert t.append({"z": 1.5}) == 5
    assert t.columns == ["x", "y", "label", "z"]
    assert t.append({}) == 6
    assert len(t) == 6


def test_rows_read_back_as_dicts_with_missing_columns_as_none(t):
    assert t[3] == {"id": 3, "x": 7, "y": None, "label": "a"}
    assert list(t)[0] == {"id": 1, "x": 5, "y": 2, "label": None}
    with pytest.raises(KeyError):
        t[99]


@pytest.mark.parametrize("value", [1, 2.5, "s", b"\x00\x01", None])
def test_sql_values_round_trip(t, value):
    row_id = t.append({"v": value})
    assert t[row_id]["v"] == value


def test_bool_is_stored_as_integer(t):
    row_id = t.append({"flag": True})
    assert t[row_id]["flag"] == 1
    assert ids(t[t.flag == True]) == [row_id]  # noqa: E712


@pytest.mark.parametrize("bad", [[1], {"a": 1}, {1, 2}, object()])
def test_non_sql_values_are_rejected(t, bad):
    with pytest.raises(TypeError, match="store other objects in a shelve"):
        t.append({"v": bad})
    assert "v" not in t.columns


def test_id_is_reserved(t):
    with pytest.raises(ValueError):
        t.append({"id": 1})
    with pytest.raises(ValueError):
        t[t.x > 0] = {"id": 1}


def test_any_column_name_is_quoted_safely(t):
    weird = 'a "quoted"; DROP TABLE points; --'
    row_id = t.append({weird: 1, "with space": 2, "append": 3})
    assert t[row_id][weird] == 1
    assert ids(t[t[weird] == 1]) == [row_id]
    assert ids(t[t["append"] == 3]) == [row_id]  # clashes with a method, so use t["..."]
    assert len(t) == 5


def test_table_names_are_quoted_and_separate():
    with ss.Connection() as conn:
        a, b = conn.table("my table"), conn.table('odd"name')
        a.append({"x": 1})
        assert len(a) == 1 and len(b) == 0
        assert conn.table().table_name == "ROWS"


# --- queries ------------------------------------------------------------------

def test_issue_example_with_parentheses(t):
    assert ids(t[(t.x > t.y) & (t.x > 3)]) == [1]


def test_unparenthesised_and_python_logic_raise_clear_error(t):
    with pytest.raises(TypeError, match="parentheses"):
        t[t.x > t.y & t.x > 3]
    with pytest.raises(TypeError, match="parentheses"):
        t[(t.x > 1) and (t.y > 1)]
    with pytest.raises(TypeError):
        bool(t.x > 1)


@pytest.mark.parametrize("make, expected", [
    (lambda t: t.x == 5, [1]),
    (lambda t: t.x != 5, [2, 3, 4]),
    (lambda t: t.x < 4, [2]),
    (lambda t: t.x <= 4, [2, 4]),
    (lambda t: t.x >= 5, [1, 3]),
    (lambda t: 5 < t.x, [3]),
    (lambda t: (t.x > 4) | (t.y > 8), [1, 2, 3]),
    (lambda t: ~(t.x > 4), [2, 4]),
    (lambda t: t.x.isin([1, 7]), [2, 3]),
    (lambda t: t.x.isin([]), []),
    (lambda t: t.x.between(4, 5), [1, 4]),
    (lambda t: t.label.isnull(), [1, 2]),
    (lambda t: t.label.notnull(), [3, 4]),
    (lambda t: t.label == None, [1, 2]),  # noqa: E711
    (lambda t: t.label != None, [3, 4]),  # noqa: E711
    (lambda t: t.label == "a", [3]),
    (lambda t: (t.x + t.y) * 2 > 10, [1, 2, 4]),
    (lambda t: t.x - t.y == 3, [1]),
    (lambda t: 10 - t.x == 9, [2]),
    (lambda t: -t.x < -4, [1, 3]),
    (lambda t: t.x / 2 == 3.5, [3]),  # true division, unlike SQLite's integer /
    (lambda t: 1 / t.y == 0.5, [1]),
    (lambda t: t.missing > 1, []),
    (lambda t: t.missing.isnull(), [1, 2, 3, 4]),
])
def test_operators(t, make, expected):
    assert ids(t[make(t)]) == expected


def test_null_matches_neither_a_condition_nor_its_negation(t):
    assert ids(t[t.y > 3]) == [2, 4]
    assert ids(t[~(t.y > 3)]) == [1]  # row 3 has no y, so it's in neither


def test_selection_is_lazy_and_narrows(t):
    sel = t[t.x > 3]
    t.append({"x": 10})
    assert len(sel) == 4  # sees rows added after it was made
    assert ids(sel[t.label == "b"]) == [4]
    assert "4 rows" in repr(sel)


def test_selection_projection(t):
    assert list(t[t.x > 4][["x", "label"]]) == [{"x": 5, "label": None}, {"x": 7, "label": "a"}]
    assert list(t[t.x == 1][["id", "nope"]]) == [{"id": 2, "nope": None}]


def test_query_values_are_bound_not_inlined(t):
    t.append({"label": "x' OR '1'='1"})
    assert ids(t[t.label == "x' OR '1'='1"]) == [5]
    assert len(t[t.label == "' OR 1=1 --"]) == 0
    tricky = 'it\'s "quoted" \\ ; --'  # both quote kinds and a backslash
    row_id = t.append({"label": tricky})
    assert ids(t[t.label == tricky]) == [row_id]
    assert ids(t[t.label.isin([tricky, "zzz"])]) == [row_id]


def test_bad_query_values_are_rejected(t):
    with pytest.raises(TypeError):
        t[t.x == [1, 2]]
    with pytest.raises(TypeError):
        t.x.isin([[1]])
    with pytest.raises(TypeError):
        t[3.5]


# --- updates and deletes ------------------------------------------------------

def test_update_matching_rows_can_add_a_column(t):
    t[t.x > 4] = {"flag": True, "y": 0}
    assert [(r["id"], r["flag"], r["y"]) for r in t] == [(1, 1, 0), (2, None, 9), (3, 1, 0), (4, None, 4)]
    assert t[t.x > 100].update({"y": 1}) == 0


def test_update_and_delete_by_id(t):
    t[2] = {"y": 100}
    assert t[2]["y"] == 100
    del t[2]
    assert 2 not in ids(t)
    with pytest.raises(KeyError):
        t[2] = {"y": 1}
    with pytest.raises(KeyError):
        del t[2]


def test_delete_matching_rows(t):
    del t[t.x < 5]
    assert ids(t) == [1, 3]
    assert t[t.x > 100].delete() == 0


# --- indexes, persistence, concurrency ----------------------------------------

def test_create_index_is_used(t):
    name = t.create_index("x")
    assert name == "points__x"
    assert t.create_index("x") == name
    plan = t._conn.execute('EXPLAIN QUERY PLAN SELECT * FROM "points" WHERE ("x" > ?)', [3]).fetchall()
    assert name in str(plan)
    assert t.create_index("x", "y") == "points__x__y"


def test_create_index_on_new_column_adds_it(t):
    t.create_index("later")
    assert "later" in t.columns


def test_table_persists_and_reopens_read_only(tmp_path):
    path = str(tmp_path / "t.db")
    with ss.Connection(path) as conn:
        conn.table("t").extend(ROWS)
    with ss.Connection(path, mode="r") as ro:
        t = ro.table("t", mode="r")
        assert ids(t[t.x > 4]) == [1, 3]
        with pytest.raises(sqlite3.OperationalError):
            t.append({"x": 1})
        with pytest.raises(AssertionError):
            ro.table("missing", mode="r")


def test_other_connection_sees_columns_added_later(tmp_path):
    path = str(tmp_path / "t.db")
    with ss.Connection(path) as a, ss.Connection(path) as b:
        ta, tb = a.table("t"), b.table("t")
        a.flush()
        ta.append({"x": 1})
        a.flush()
        assert ids(tb[tb.x == 1]) == [1]  # columns are looked up when the query runs
        ta.append({"new": 2})
        a.flush()
        assert ids(tb[tb.new == 2]) == [2]


def test_tables_and_shelves_share_a_file():
    with ss.Connection() as conn:
        conn.shelve("objects")["k"] = {1, 2}
        t = conn.table("rows")
        t.append({"x": 1})
        assert conn.shelve("objects")["k"] == {1, 2}
        assert ids(t[t.x == 1]) == [1]


def test_with_block_flushes(tmp_path):
    path = str(tmp_path / "t.db")
    conn = ss.Connection(path)
    with conn.table("t") as t:
        t.append({"x": 1})
    assert not conn._conn.in_transaction
    conn.close()


# --- aggregates ---------------------------------------------------------------

def test_aggregates_over_the_whole_table(t):
    assert (t.max("x"), t.min("x"), t.sum("x"), t.mean("x")) == (7, 1, 17, 4.25)


def test_aggregates_over_a_selection(t):
    sel = t[t.x > 3]
    assert (sel.max("x"), sel.min("x"), sel.sum("x"), sel.mean("x")) == (7, 4, 16, 16 / 3)
    assert sel[t.label.notnull()].max("x") == 7


def test_aggregates_skip_missing_values(t):
    assert (t.max("y"), t.min("y"), t.sum("y"), t.mean("y")) == (9, 2, 15, 5.0)  # row 3 has no y


def test_aggregates_with_nothing_to_aggregate(t):
    empty = t[t.x > 100]
    assert (empty.max("x"), empty.min("x"), empty.sum("x"), empty.mean("x")) == (None, None, 0, None)
    assert (t.max("nope"), t.sum("nope"), t.mean("nope")) == (None, 0, None)


def test_aggregates_of_expressions(t):
    assert t.max(t.x + t.y) == 10  # 5+2, 1+9, 4+4; row 3 has no y
    assert t[t.x > 3].sum(t.x * 2) == 32
    assert t.mean(t.x / 2) == 2.125
    assert t.max(t["x"]) == 7


def test_aggregate_rejects_other_arguments(t):
    with pytest.raises(TypeError):
        t.max(3)
    with pytest.raises(ValueError):
        t.max("")


def test_aggregate_names_shadow_columns(t):
    row_id = t.append({"max": 1})
    assert ids(t[t["max"] == 1]) == [row_id]
    assert t.max("max") == 1


# --- extend() ------------------------------------------------------------------

def test_extend_mixes_rows_with_different_keys():
    with ss.Connection() as conn:
        t = conn.table()
        ids = t.extend([{"x": 1}, {}, {"y": 2, "x": 3}, {"x": 4, "y": 5}, {"x": 6}, {"z": 7}])
        assert ids == [1, 2, 3, 4, 5, 6]
        assert t.columns == ["x", "y", "z"]
        assert [(r["x"], r["y"], r["z"]) for r in iter(t)] == [
            (1, None, None), (None, None, None), (3, 2, None), (4, 5, None), (6, None, None), (None, None, 7)]
        assert t.extend([]) == []
        assert t.extend({"x": i} for i in range(3)) == [7, 8, 9]


def test_extend_returns_the_real_ids_when_they_are_not_consecutive():
    with ss.Connection() as conn:
        t = conn.table()
        conn._conn.execute(f'INSERT INTO "ROWS" ("id") VALUES ({2**63 - 1})')  # SQLite now picks random free ids
        ids = t.extend([{"x": i} for i in range(5)])
        assert [t[i]["x"] for i in ids] == [0, 1, 2, 3, 4]


def test_extend_looks_columns_up_once():
    with ss.Connection() as conn:
        t = conn.table()
        with conn.trace() as statements:
            t.extend([{"x": i, "y": i} if i % 2 else {"x": i} for i in range(100)])
        assert sum(s.startswith("PRAGMA table_info") for s in statements.sql) <= 2
        assert sum(s.startswith("INSERT") for s in statements.sql) == 100


@pytest.mark.parametrize("bad", [{"x": [1]}, {"id": 5}, {"": 1}, {"x": 2**70}])
def test_extend_keeps_rows_added_before_a_bad_one(bad):
    with ss.Connection() as conn:
        t = conn.table()
        with pytest.raises((TypeError, ValueError, OverflowError)):
            t.extend([{"x": 1}, {"x": 2}, bad, {"x": 3}])
        assert [r["x"] for r in iter(t)] == [1, 2]


def test_extend_from_a_generator_that_uses_the_table():
    with ss.Connection() as conn:
        t = conn.table()

        def rows():
            yield {"x": 1}
            t.append({"new": 5})  # adds a column while extend() is running
            yield {"x": t.max("x") + 1, "new": 6}
        t.extend(rows())
        assert [(r["x"], r["new"]) for r in iter(t)] == [(1, None), (None, 5), (2, 6)]


# --- t[condition].column = value ------------------------------------------------

@pytest.fixture
def abc():
    with ss.Connection() as conn:
        t = conn.table("t")
        t.extend([{"x": 1}, {"x": 5}, {"x": 7}])
        yield conn, t


def test_assigning_an_attribute_updates_matching_rows(abc):
    conn, t = abc
    where = t[t.x > 4]
    where.checked = True
    where.something_else = 123
    assert [(r["x"], r["checked"], r["something_else"]) for r in t] == [(1, None, None), (5, 1, 123), (7, 1, 123)]
    where[t.x < 6].x = None  # a narrowed selection, and an existing column
    assert [r["x"] for r in t] == [1, None, 7]


def test_attribute_assignment_runs_the_same_sql_as_a_dict(abc):
    conn, t = abc
    t[t.x > 4].flag = 0  # adds the column
    with conn.trace() as a:
        t[t.x > 4].flag = 1
    with conn.trace() as b:
        t[t.x > 4] = {"flag": 1}
    assert a.sql == b.sql and any("UPDATE" in s for s in a.sql)


def test_each_assignment_matches_rows_again(abc):
    conn, t = abc
    where = t[t.x > 4]
    where.x = 0
    where.late = True
    assert [r["late"] for r in t] == [None, None, None]


@pytest.mark.parametrize("name", ["max", "update", "sql", "explain", "limit"])
def test_selection_names_cannot_be_assigned(abc, name):
    conn, t = abc
    with pytest.raises(AttributeError, match="update"):
        setattr(t[t.x > 4], name, 1)
    assert t.columns == ["x"]
    t[t.x > 4].update({name: 1})
    assert t.columns == ["x", name]


def test_attribute_assignment_checks_values_and_id(abc):
    conn, t = abc
    with pytest.raises(TypeError):
        t[t.x > 4].tags = ["a"]
    with pytest.raises(ValueError):
        t[t.x > 4].id = 9
    assert t.columns == ["x"]
    with pytest.raises(sqlite3.OperationalError, match="read-only"):
        ro = conn.table("t", mode="r")
        ro[ro.x > 4].x = 1


def test_assigning_to_the_whole_table_is_refused(abc):
    conn, t = abc
    with pytest.raises(AttributeError, match="which rows"):
        t.x = 1
    assert [r["x"] for r in t[t.x > 4]] == [5, 7]  # t.x is still the column


# --- rows from keywords, dataclasses and namedtuples ------------------------------

@dataclasses.dataclass
class Point:
    x: int
    y: int = None


Pair = collections.namedtuple("Pair", "x y")


@pytest.fixture
def empty():
    with ss.Connection() as conn:
        yield conn.table("t")


def test_append_takes_columns_as_keywords(empty):
    assert empty.append(x=5, y=2) == 1
    assert empty.append(x=7, label="a") == 2
    assert list(empty) == [{"id": 1, "x": 5, "y": 2, "label": None}, {"id": 2, "x": 7, "y": None, "label": "a"}]


def test_any_name_works_as_a_keyword(empty):
    empty.append(row=1, self=2, columns=3)
    assert empty[1] == {"id": 1, "row": 1, "self": 2, "columns": 3}


def test_keywords_add_to_a_row_and_win(empty):
    row = {"x": 1, "y": 1}
    empty.append(row, y=2, z=3)
    empty.append(Point(4), y=5)
    assert [(r["x"], r["y"], r["z"]) for r in empty] == [(1, 2, 3), (4, 5, None)]
    assert row == {"x": 1, "y": 1}


def test_dataclasses_namedtuples_and_dicts_mix(empty):
    assert empty.extend([Point(5, 2), Pair(1, 9), {"x": 3}, Point(7)]) == [1, 2, 3, 4]
    assert [(r["x"], r["y"]) for r in empty] == [(5, 2), (1, 9), (3, None), (7, None)]
    assert empty.columns == ["x", "y"]


@pytest.mark.parametrize("row", [(1, 2), [1, 2], 5, "x", object(), Point, None])
def test_other_objects_are_not_rows(empty, row):
    with pytest.raises(TypeError, match="row"):
        empty.extend([row])
    with pytest.raises(TypeError, match="row"):
        empty.append(row)
    assert len(empty) == 0 and empty.columns == []


def test_nested_fields_and_id_are_refused(empty):
    with pytest.raises(TypeError):
        empty.append(Point(Point(1)))
    with pytest.raises(TypeError, match="needs a row"):
        empty.append()
    with pytest.raises(ValueError, match="id"):
        empty.append(id=1)
    assert empty.append({}) == 1


# --- order_by() and limit() -------------------------------------------------------

@pytest.fixture
def nums():
    with ss.Connection() as conn:
        t = conn.table("t")
        t.extend([{"x": 3, "y": 1}, {"x": 1, "y": 2}, {"y": 3}, {"x": 3, "y": 4}, {"x": 2, "y": 5}])
        yield conn, t


def test_order_by(nums):
    conn, t = nums
    assert ids(t.order_by(t.x)) == [3, 2, 5, 1, 4]  # missing first, ties by id
    assert ids(t.order_by("x", desc=True)) == [4, 1, 5, 2, 3]
    assert ids(t.order_by(t.x, -t.y)) == [3, 2, 5, 4, 1]
    assert ids(t.order_by(t.x * 10 + t.y, desc=True)) == [4, 1, 5, 2, 3]
    assert ids(t[t.x > 1].order_by(t.y, desc=True)) == [5, 4, 1]
    assert ids(t.order_by(t.x).order_by(t.y)) == [1, 2, 3, 4, 5]  # the last one counts
    assert ids(t.order_by(t.unknown, desc=True)) == [5, 4, 3, 2, 1]
    assert ids(t.order_by("id", desc=True)) == [5, 4, 3, 2, 1]


def test_order_by_and_limit_stay_when_narrowing(nums):
    conn, t = nums
    assert ids(t.order_by(t.x, desc=True)[t.y > 1]) == [4, 5, 2, 3]
    assert list(t.order_by(t.y, desc=True).limit(2)[["y"]]) == [{"y": 5}, {"y": 4}]


def test_limit_applies_before_what_follows_it(nums):
    conn, t = nums
    top = t.order_by(t.y, desc=True).limit(3)  # ids 5, 4, 3
    assert ids(top) == [5, 4, 3] and len(top) == 3
    assert (top.sum("y"), top.min("y"), top.max(t.y), top.mean("y")) == (12, 3, 5, 4)
    assert ids(top[t.x > 2]) == [4]
    assert ids(top.order_by(t.y)) == [3, 4, 5]
    assert ids(top.limit(2)) == [5, 4] and ids(top.limit(9)) == [5, 4, 3]
    assert ids(top[t.y < 5].limit(1)) == [4]
    assert ids(t.limit(0)) == [] and len(t.limit(0)) == 0 and len(t.limit(99)) == 5


def test_limited_rows_can_be_changed_and_deleted(nums):
    conn, t = nums
    top = t.order_by(t.y, desc=True).limit(2)
    top.best = True
    assert ids(t[t.best == True]) == [4, 5]  # noqa: E712
    t.limit(2)[t.x == 1].x = 100
    assert [r["x"] for r in t] == [3, 100, None, 3, 2]
    assert top.delete() == 2
    assert ids(t) == [1, 2, 3]


def test_sql_of_a_limited_filter_shows_its_values(nums):
    conn, t = nums
    sel = t[t.y > 1].order_by(t.x + 1).limit(2)[t.x == 1]
    assert ids(sel) == [2]
    assert "?" not in sel.sql and "LIMIT 2" in sel.sql
    assert [r[0] for r in conn._conn.execute(sel.sql)] == [2]


def test_order_by_uses_an_index(nums):
    conn, t = nums
    t.create_index("x")
    for desc in (False, True):
        for sel in (t.order_by(t.x, desc=desc).limit(2), t[t.x > 2].order_by(t.x, desc=desc)):
            assert sel.explain().uses_index and "TEMP B-TREE" not in str(sel.explain())


@pytest.mark.parametrize("bad", [-1, 1.5, "2", None, True])
def test_bad_limits(nums, bad):
    with pytest.raises(ValueError, match="limit"):
        nums[1].limit(bad)


def test_bad_order_by(nums):
    with pytest.raises(TypeError, match="needs a column"):
        nums[1].order_by()
    with pytest.raises(TypeError, match="column name"):
        nums[1].order_by(3)


@pytest.mark.parametrize("use", [
    lambda orders, users: orders[orders.user == users.uid],
    lambda orders, users: orders[users.uid == None],  # noqa: E711
    lambda orders, users: orders[(orders.total > 1) & ~(users.uid.isin(["u1"]))],
    lambda orders, users: orders[orders.total > 1][users.uid == "u1"],
    lambda orders, users: orders.limit(1)[users.uid == "u1"],
    lambda orders, users: orders.order_by(users.uid),
    lambda orders, users: orders[orders.total > 1].order_by("total", users["uid"]),
    lambda orders, users: orders.sum(users.uid),
    lambda orders, users: orders[orders.total > 1].max(orders.total + users.uid),
    lambda orders, users: orders.__delitem__(users.uid == None),  # noqa: E711
    lambda orders, users: orders.__setitem__(users.uid == None, {"total": 0}),  # noqa: E711
    lambda orders, users: setattr(orders[users.id == 1], "total", 0),  # both tables have this column
])
def test_another_tables_column_is_refused(use):
    with ss.Connection() as conn:
        orders, users = conn.table("orders"), conn.table("users")
        orders.extend([{"user": "u1", "total": 5}, {"user": "u2", "total": 7}])
        users.append(uid="u1")
        before = list(orders)
        with pytest.raises(ValueError, match="belongs to the table 'users'.*join"):
            use(orders, users)
        assert list(orders) == before


def test_another_object_for_the_same_table_works():
    with ss.Connection() as conn:
        a, b, c = conn.table("points"), conn.table("points"), conn.table("POINTS")
        a.extend([{"x": 1}, {"x": 2}])
        assert [r["x"] for r in a[b.x > 1]] == [r["x"] for r in a[c.x > 1]] == [2]
        assert a.order_by(b.x, desc=True).max(c.x) == 2
        del a[b.x == 1]
        assert len(a) == 1
