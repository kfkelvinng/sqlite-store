import logging

import pytest

import sqlite_shelve as ss


@pytest.fixture
def conn():
    with ss.Connection() as conn:
        yield conn


@pytest.fixture
def t(conn):
    table = conn.table("points")
    table.extend([{"x": i % 10, "y": i % 7} for i in range(200)])
    return table


# --- sel.sql and sel.explain() ------------------------------------------------

def test_sql_shows_the_query_with_values_written_in(t):
    sel = t[(t.x > t.y) & (t.x > 3)]
    assert sel.sql == 'SELECT "id", "x", "y" FROM "points" WHERE (("x" > "y") AND ("x" > 3)) ORDER BY "id"'
    assert t[t.x == 1][["x"]].sql == 'SELECT "x" FROM "points" WHERE ("x" = 1) ORDER BY "id"'
    assert t[t.nope == 1].sql.endswith('WHERE (NULL = 1) ORDER BY "id"')


@pytest.mark.parametrize("value", [0, -5, 2.5, 1e300, True, "plain", "it's \"both\" \\", "", b"\x00\xff\x10"])
def test_sql_runs_and_matches_the_real_query(t, value):
    t.append({"v": value})
    sel = t[t.v == value]
    rows = list(iter(sel))
    assert len(rows) == 1
    assert [dict(zip(["id", "x", "y", "v"], r)) for r in t._conn.execute(sel.sql)] == rows


def test_explain_shows_whether_an_index_is_used(t):
    sel = t[(t.x > t.y) & (t.x == 4)]
    plan = sel.explain()
    assert plan.sql == sel.sql
    assert plan.plan == ["SCAN points"]
    assert not plan.uses_index
    t.create_index("x")
    plan = sel.explain()
    assert plan.uses_index
    assert any("points__x" in step for step in plan.plan)
    assert str(plan).splitlines() == [sel.sql] + ["  " + step for step in plan.plan]


def test_one_sided_range_scans_to_keep_id_order(t):
    # rows come back in id order, so SQLite reads them in that order instead of using the index
    t.create_index("x")
    assert not t[t.x > 8].explain().uses_index
    assert t[t.x.between(8, 9)].explain().uses_index


def test_lookup_by_id_counts_as_index_use(t):
    assert t[t.id == 3].explain().uses_index


def test_explain_does_not_run_the_query(conn, t):
    sel = t[t.x > 3]
    with conn.trace() as statements:
        sel.explain()
        sel.sql
    assert all(s.sql.startswith("PRAGMA table_info") for s in statements)


# --- conn.trace() -------------------------------------------------------------

def test_trace_records_every_statement_in_order(conn, t):
    with conn.trace() as statements:
        list(iter(t[t.x == 1]))
        t[t.x == 9] = {"flag": True}
        del t[t.x == 0]
        conn.shelve("objects")["k"] = {1, 2}
    sql = statements.sql
    assert 'SELECT "id", "x", "y" FROM "points" WHERE ("x" = 1) ORDER BY "id"' in sql
    assert 'ALTER TABLE "points" ADD COLUMN "flag"' in sql
    assert 'UPDATE "points" SET "flag" = 1 WHERE ("x" = 9)' in sql
    assert 'DELETE FROM "points" WHERE ("x" = 0)' in sql
    assert any(s.startswith('INSERT INTO "objects"') for s in sql)
    assert sql.index('ALTER TABLE "points" ADD COLUMN "flag"') < sql.index(
        'UPDATE "points" SET "flag" = 1 WHERE ("x" = 9)')
    assert all(s.plan is None for s in statements)
    assert statements[0] == statements[0].sql  # a Statement compares equal to its SQL


def test_trace_shows_that_list_counts_first(conn, t):
    sel = t[t.x == 1]
    with conn.trace() as statements:
        list(sel)
    assert any(s.startswith("SELECT COUNT(*)") for s in statements.sql)
    with conn.trace() as statements:
        list(iter(sel))
    assert not any(s.startswith("SELECT COUNT(*)") for s in statements.sql)


def test_columns_are_looked_up_once_per_query(conn, t):
    with conn.trace() as statements:
        list(iter(t[(t.x > t.y) & (t.x > 3)]))
    assert sum(s.startswith("PRAGMA table_info") for s in statements.sql) == 1
    with conn.trace() as statements:
        t[3]
    assert len(statements) == 2  # one column lookup, one SELECT, no COUNT


def test_trace_with_explain_adds_plans(conn, t):
    t.create_index("x")
    with conn.trace(explain=True) as statements:
        list(iter(t[t.x == 1]))
        t[t.y == 2] = {"z": 1}
        conn.flush()
    plans = {s.sql.split()[0]: s for s in statements}
    assert plans["SELECT"].uses_index
    assert plans["UPDATE"].plan == ["SCAN points"]
    assert plans["PRAGMA"].plan is None
    assert plans["COMMIT"].plan is None
    assert "  SEARCH points USING INDEX points__x" in str(statements)


def test_explaining_a_dropped_table_gives_no_plan(conn):
    t = conn.table("gone")
    t.append({"x": 1})
    with conn.trace(explain=True) as statements:
        list(iter(t[t.x == 1]))
        conn._conn.execute('DROP TABLE "gone"')
    assert [s.plan for s in statements if s.sql.startswith("SELECT")] == [None]


def test_tracing_stops_after_the_block_even_on_error(conn, t):
    with pytest.raises(ZeroDivisionError):
        with conn.trace() as statements:
            len(t)
            1 / 0
    count = len(statements)
    len(t)
    assert len(statements) == count
    assert conn._tracers == []


def test_nested_traces_both_record(conn, t):
    with conn.trace() as outer:
        len(t)
        with conn.trace() as inner:
            len(t[t.x == 1])
        len(t[t.x == 2])
    assert [s for s in inner.sql if s.startswith("SELECT")] == ['SELECT COUNT(*) FROM "points" WHERE ("x" = 1)']
    assert [s for s in outer.sql if s.startswith("SELECT")] == [
        'SELECT COUNT(*) FROM "points"',
        'SELECT COUNT(*) FROM "points" WHERE ("x" = 1)',
        'SELECT COUNT(*) FROM "points" WHERE ("x" = 2)']


def test_trace_covers_documents(conn):
    docs = conn.documents("people")
    docs["a"] = {"name": "Ann"}
    with conn.trace() as statements:
        list(docs.find(name="Ann"))
    assert any("people" in s and s.startswith("SELECT") for s in statements.sql)


# --- logging ------------------------------------------------------------------

def test_trace_logs_at_debug(conn, t, caplog):
    with caplog.at_level(logging.DEBUG, logger="sqlite_shelve"):
        with conn.trace():
            len(t)
        len(t[t.x == 1])  # outside the block: not logged
    messages = [r.getMessage() for r in caplog.records if r.name == "sqlite_shelve"]
    assert 'SELECT COUNT(*) FROM "points"' in messages
    assert not any("WHERE" in m for m in messages)


def test_log_sql_logs_everything_without_a_trace(caplog):
    with caplog.at_level(logging.DEBUG, logger="sqlite_shelve"):
        with ss.Connection(log_sql=True) as conn:
            t = conn.table("p")
            t.append({"a": 1})
            len(t[t.a == 1])
            with conn.trace() as statements:
                len(t)
    messages = [r.getMessage() for r in caplog.records if r.name == "sqlite_shelve"]
    assert 'INSERT INTO "p" ("a") VALUES (1)' in messages
    assert 'SELECT COUNT(*) FROM "p" WHERE ("a" = 1)' in messages
    assert 'SELECT COUNT(*) FROM "p"' in statements.sql
    assert "COMMIT" in messages


def test_nothing_is_logged_by_default(conn, t, caplog):
    with caplog.at_level(logging.DEBUG, logger="sqlite_shelve"):
        len(t)
    assert not [r for r in caplog.records if r.name == "sqlite_shelve"]


def test_aggregates_run_one_query_that_can_use_an_index(conn, t):
    t.create_index("x")
    with conn.trace(explain=True) as statements:
        assert t.max("x") == 9
        assert t[t.x > 8].min("x") == 9
    queries = [s for s in statements if s.sql.startswith("SELECT")]
    assert [s.sql for s in queries] == ['SELECT MAX("x") FROM "points"',
                                        'SELECT MIN("x") FROM "points" WHERE ("x" > 8)']
    assert all(s.uses_index for s in queries)  # no ORDER BY, so even a one-sided range uses it
