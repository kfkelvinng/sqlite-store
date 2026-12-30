import bz2
import itertools
import multiprocessing
import pickle
import sqlite3
import threading
import time

import pytest

import sqlite_shelve as ss


@pytest.fixture
def db(tmp_path):
    return str(tmp_path / "store.db")


@pytest.fixture
def shelf():
    with ss.Connection() as conn:
        yield conn.shelve("t")


# --- dict behaviour -----------------------------------------------------------

def test_set_get_overwrite(shelf):
    shelf["a"] = {"nested": [1, 2, 3]}
    assert shelf["a"] == {"nested": [1, 2, 3]}
    shelf["a"] = "replaced"
    assert shelf["a"] == "replaced"
    assert len(shelf) == 1


def test_missing_key_raises_key_error(shelf):
    with pytest.raises(KeyError):
        shelf["missing"]


def test_contains_len_and_iteration(shelf):
    shelf["a"] = 1
    shelf["b"] = 2
    assert "a" in shelf and "zz" not in shelf
    assert len(shelf) == 2
    assert sorted(shelf) == ["a", "b"]
    assert sorted(shelf.keys()) == ["a", "b"]
    assert sorted(shelf.values()) == [1, 2]
    assert dict(shelf.items()) == {"a": 1, "b": 2}
    assert dict(shelf) == {"a": 1, "b": 2}


def test_mutable_mapping_methods(shelf):
    shelf["a"] = 1
    assert shelf.get("a") == 1
    assert shelf.get("zz", "default") == "default"
    assert shelf.setdefault("b", 2) == 2
    assert shelf.setdefault("b", 99) == 2
    assert shelf.pop("b") == 2
    assert shelf.pop("zz", None) is None
    with pytest.raises(KeyError):
        shelf.pop("zz")
    shelf.update({"c": 3}, d=4)
    assert dict(shelf) == {"a": 1, "c": 3, "d": 4}
    key, value = shelf.popitem()
    assert key not in shelf and len(shelf) == 2
    remaining = next(iter(shelf))
    del shelf[remaining]
    assert remaining not in shelf and len(shelf) == 1
    shelf.clear()
    assert len(shelf) == 0


def test_values_are_gzip_and_legacy_bz2_is_readable(shelf):
    shelf["a"] = [1, 2]
    blob, = shelf._conn.execute("SELECT DATA FROM t WHERE NAME='a'").fetchone()
    assert blob[:2] == b"\x1f\x8b"
    shelf._conn.execute("INSERT INTO t VALUES ('old', ?)", [bz2.compress(pickle.dumps("legacy"))])
    assert shelf["old"] == "legacy"


def test_shelves_in_one_file_are_separate():
    with ss.Connection() as conn:
        one, two = conn.shelve("one"), conn.shelve("two")
        one["k"] = 1
        two["k"] = 2
        assert (one["k"], two["k"]) == (1, 2)
        assert conn.shelve().table_name == "SHELVE"


def test_table_info(shelf):
    columns = [row[1] for row in shelf._conn_sh.table_info("t")]
    assert columns == ["NAME", "DATA"]


# --- persistence and modes ----------------------------------------------------

def test_data_persists_after_close(db):
    with ss.Connection(db) as conn:
        conn.shelve("t")["a"] = 1
    with ss.Connection(db) as conn:
        assert conn.shelve("t")["a"] == 1


def test_shelve_with_block_flushes(db):
    conn = ss.Connection(db)
    with conn.shelve("t") as shelf:
        shelf["a"] = 1
    assert not conn._conn.in_transaction
    conn.close()


def test_unflushed_writes_are_invisible_to_other_connections(db):
    with ss.Connection(db) as a, ss.Connection(db) as b:
        sa, sb = a.shelve("t"), b.shelve("t")
        sa["a"] = 1
        assert "a" not in sb
        a.flush()
        assert "a" in sb


def test_read_only_mode(db):
    with ss.Connection(db) as conn:
        conn.shelve("t")["a"] = 1
    with ss.Connection(db, mode="r") as ro:
        shelf = ro.shelve("t", mode="r")
        assert shelf["a"] == 1
        with pytest.raises(sqlite3.OperationalError):
            shelf["b"] = 2
        with pytest.raises(ss.TableNotFoundError):
            ro.shelve("missing", mode="r")


def test_close_is_idempotent(db):
    conn = ss.Connection(db)
    conn.close()
    conn.close()


# --- concurrency --------------------------------------------------------------

def test_file_databases_use_wal_by_default(db):
    with ss.Connection(db) as conn:
        assert conn._conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"


def test_wal_can_be_turned_off(tmp_path):
    with ss.Connection(str(tmp_path / "plain.db"), wal=False) as conn:
        assert conn._conn.execute("PRAGMA journal_mode").fetchone()[0] == "delete"


def test_opening_waits_for_a_writer_before_switching_to_wal(db):
    # A rollback-journal writer holds the write lock. Switching the file to WAL
    # needs that lock, and SQLite reports busy at once there instead of waiting
    # out the timeout, so opening must wait for the writer itself.
    other = sqlite3.connect(db, isolation_level=None, check_same_thread=False)
    other.execute("BEGIN IMMEDIATE")
    other.execute("CREATE TABLE t (x)")
    release = threading.Timer(0.3, other.execute, args=("COMMIT",))
    release.start()
    try:
        with ss.Connection(db, timeout=5) as conn:
            assert conn._conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    finally:
        release.join()
        other.close()


def test_opening_still_gives_up_after_timeout(db):
    other = sqlite3.connect(db, isolation_level=None, check_same_thread=False)
    other.execute("BEGIN IMMEDIATE")
    other.execute("CREATE TABLE t (x)")
    try:
        started = time.monotonic()
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            ss.Connection(db, timeout=0.3)
        assert 0.2 < time.monotonic() - started < 3
    finally:
        other.close()


def _open_and_write(path, worker, ready, go, results):
    ready.put(worker)
    go.wait()
    try:
        with ss.Connection(path) as conn:
            claims = conn.shelve("claims")
            for job in range(5):
                claims.acquire(f"job-{job}", worker)
                conn.flush()
        results.put((worker, None))
    except Exception as e:
        results.put((worker, repr(e)))


def test_many_processes_can_open_one_new_file_at_once(tmp_path):
    # Each round starts all workers at the same moment on a file that doesn't
    # exist yet, so they race to create it and switch it to WAL.
    workers, rounds = 8, 6
    for round_ in range(rounds):
        path = str(tmp_path / f"new-{round_}.db")
        ready, go, results = multiprocessing.Queue(), multiprocessing.Event(), multiprocessing.Queue()
        procs = [multiprocessing.Process(target=_open_and_write, args=(path, i, ready, go, results))
                 for i in range(workers)]
        for p in procs:
            p.start()
        for _ in procs:
            ready.get(timeout=60)
        go.set()
        outcomes = [results.get(timeout=60) for _ in procs]
        for p in procs:
            p.join(timeout=60)
        errors = [f"worker {w}: {e}" for w, e in outcomes if e]
        assert not errors, f"round {round_}: {errors}"
        with ss.Connection(path) as conn:
            assert len(conn.shelve("claims")) == 5


def test_blocked_writer_fails_cleanly_and_recovers(db):
    with ss.Connection(db, timeout=0.2) as a, ss.Connection(db, timeout=0.2) as b:
        sa, sb = a.shelve("t"), b.shelve("t")
        sa["x"] = 1  # A now holds the write lock

        started = time.monotonic()
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            sb["y"] = 2
        assert time.monotonic() - started < 5
        assert not b._conn.in_transaction  # failed transaction was rolled back

        a.flush()  # used to fail with "database is locked"
        assert sb["x"] == 1
        sb["y"] = 2
        b.flush()
        assert sa["y"] == 2


def test_acquire_claims_once_and_commits(db):
    with ss.Connection(db) as a, ss.Connection(db) as b:
        sa, sb = a.shelve("locks"), b.shelve("locks")
        assert sa.acquire("job", "a") is True
        assert sa.acquire("job", "other") is False
        assert sa["job"] == "a"
        assert not a._conn.in_transaction
        assert sb["job"] == "a"  # visible to other connections without flush()
        assert sb.acquire("job", "b") is False


def _claim(path, worker, results):
    with ss.Connection(path, timeout=30) as conn:
        results.put((worker, conn.shelve("locks").acquire("job", worker)))


def test_acquire_has_one_winner_across_processes(db):
    ss.Connection(db).close()
    results = multiprocessing.Queue()
    workers = [multiprocessing.Process(target=_claim, args=(db, i, results)) for i in range(8)]
    for p in workers:
        p.start()
    outcomes = [results.get(timeout=60) for _ in workers]
    for p in workers:
        p.join(timeout=60)
    winners = [worker for worker, won in outcomes if won]
    assert len(winners) == 1
    with ss.Connection(db) as conn:
        assert conn.shelve("locks")["job"] == winners[0]


# --- deleting a missing key ---------------------------------------------------

def test_del_missing_key_raises_key_error(shelf):
    shelf["a"] = 1
    with pytest.raises(KeyError):
        del shelf["missing"]
    del shelf["a"]
    assert "a" not in shelf


def test_del_missing_key_keeps_earlier_unflushed_writes(db):
    with ss.Connection(db) as a, ss.Connection(db) as b:
        sa = a.shelve("t")
        sa["kept"] = 1  # not flushed yet
        with pytest.raises(KeyError):
            del sa["missing"]
        a.flush()
        assert b.shelve("t")["kept"] == 1


def test_del_missing_key_does_not_hold_the_write_lock(db):
    with ss.Connection(db, timeout=0.2) as a, ss.Connection(db, timeout=0.2) as b:
        sa, sb = a.shelve("t"), b.shelve("t")
        a.flush()
        with pytest.raises(KeyError):
            del sa["missing"]
        assert not a._conn.in_transaction
        sb["x"] = 1  # would raise "database is locked" if A still held the lock
        b.flush()


@pytest.mark.parametrize("kind, default", [("shelve", "SHELVE"), ("documents", "DOCUMENTS"), ("table", "ROWS")])
def test_read_only_open_without_a_name_uses_the_default_table(tmp_path, kind, default):
    db = str(tmp_path / "store.db")
    with ss.Connection(db) as conn:
        store = getattr(conn, kind)()
        if kind == "table":
            store.append({"x": 1})
        else:
            store["k"] = {"v": 1}
    with ss.Connection(db, mode="r") as ro:
        store = getattr(ro, kind)(mode="r")
        assert store.table_name == default
        assert len(store) == 1


@pytest.mark.parametrize("kind", ["shelve", "documents", "table"])
def test_read_only_open_of_a_missing_table_says_which(tmp_path, kind):
    db = str(tmp_path / "store.db")
    with ss.Connection(db) as conn:
        conn.shelve("other")["k"] = 1
    with ss.Connection(db, mode="r") as ro:
        with pytest.raises(ss.TableNotFoundError, match="no table .* mode='r'"):
            getattr(ro, kind)(mode="r")  # default table was never created
        with pytest.raises(ss.TableNotFoundError, match="'missing'"):
            getattr(ro, kind)("missing", mode="r")


def test_read_only_open_does_not_mistake_an_index_for_a_table(tmp_path):
    db = str(tmp_path / "store.db")
    with ss.Connection(db) as conn:
        name = conn.table("points").create_index("x")
    with ss.Connection(db, mode="r") as ro:
        ro.table("points", mode="r")
        with pytest.raises(AssertionError):
            ro.table(name, mode="r")


# --- names --------------------------------------------------------------------

AWKWARD_NAMES = ["my-data", "order", "a b", "2024", "a.b", 'say "hi"', "it's", "a]b", "数据",
                 "victim; DROP TABLE victim; --"]


@pytest.mark.parametrize("name", AWKWARD_NAMES)
@pytest.mark.parametrize("kind", ["shelve", "documents"])
def test_any_name_works_for_every_operation(db, kind, name):
    with ss.Connection(db) as conn:
        victim = getattr(conn, kind)("victim")
        victim["keep"] = 1
        s = getattr(conn, kind)(name)
        assert s.table_name == name
        s["a"] = {"x": 1}
        s.update({"b": {"x": 2}, "c": {"x": 3}})
        assert s["a"] == {"x": 1}
        assert "a" in s and "zz" not in s and len(s) == 3
        assert sorted(s) == sorted(s.keys()) == ["a", "b", "c"]
        assert sorted(v["x"] for v in s.values()) == [1, 2, 3]
        assert dict(s.items())["b"] == {"x": 2}
        assert s.acquire("a", {}) is False and s.acquire("d", {"x": 4}) is True
        del s["d"]
        assert [row[1] for row in conn.table_info(name)] == ["NAME", "DATA"]
        assert dict(victim) == {"keep": 1}
    with ss.Connection(db, mode="r") as ro:
        assert len(getattr(ro, kind)(name, mode="r")) == 3


@pytest.mark.parametrize("name", AWKWARD_NAMES)
def test_any_name_works_for_document_queries(name):
    with ss.Connection() as conn:
        docs = conn.documents(name)
        docs["a"], docs["b"] = {"x": 1}, {"x": 2}
        assert [k for k, _ in docs.find(x=2)] == ["b"]
        if conn.sql_json:
            assert docs.create_index("x") == f"{name}__x"
            assert [k for k, _ in docs.find(x=2)] == ["b"]


@pytest.mark.parametrize("name", ["", 5])
def test_names_that_are_not_text_are_rejected(name):
    with ss.Connection() as conn:
        with pytest.raises(ValueError, match="non-empty strings"):
            conn.shelve(name)


def test_shelf_made_before_names_were_quoted_still_opens(db):
    old = sqlite3.connect(db)
    old.execute("CREATE TABLE IF NOT EXISTS Prices (NAME TEXT PRIMARY KEY ON CONFLICT REPLACE, DATA BLOB)")
    old.execute("INSERT INTO Prices (NAME, DATA) VALUES (?,?)", ["a", bz2.compress(pickle.dumps(1))])
    old.commit()
    old.close()
    with ss.Connection(db) as conn:
        assert dict(conn.shelve("Prices")) == {"a": 1}
        assert dict(conn.shelve("prices")) == {"a": 1}  # SQLite ignores case in table names, quoted or not


# --- mode="r" on a shelf or table ----------------------------------------------

SHELF_WRITES = {
    "set": lambda s: s.__setitem__("b", {"x": 2}),
    "overwrite": lambda s: s.__setitem__("a", {"x": 2}),
    "delete": lambda s: s.__delitem__("a"),
    "delete missing": lambda s: s.__delitem__("zz"),
    "update": lambda s: s.update(b={"x": 2}),
    "setdefault": lambda s: s.setdefault("b", {}),
    "pop": lambda s: s.pop("a"),
    "popitem": lambda s: s.popitem(),
    "clear": lambda s: s.clear(),
    "acquire": lambda s: s.acquire("b", {}),
    "acquire taken": lambda s: s.acquire("a", {}),
}
TABLE_WRITES = {
    "append": lambda t: t.append({"x": 2}),
    "append empty": lambda t: t.append({}),
    "append new column": lambda t: t.append({"new": 2}),
    "extend": lambda t: t.extend([{"x": 2}]),
    "set rows": lambda t: t.__setitem__(t.x == 1, {"x": 2}),
    "set new column": lambda t: t.__setitem__(t.x == 1, {"new": 2}),
    "set row id": lambda t: t.__setitem__(1, {"x": 2}),
    "delete rows": lambda t: t.__delitem__(t.x == 1),
    "delete row id": lambda t: t.__delitem__(1),
    "selection update": lambda t: t[t.x == 1].update({"x": 2}),
    "selection delete": lambda t: t[t.x == 1].delete(),
    "create_index": lambda t: t.create_index("x"),
}
READ_ONLY_CASES = ([(kind, name, op) for kind in ("shelve", "documents") for name, op in SHELF_WRITES.items()]
                   + [("table", name, op) for name, op in TABLE_WRITES.items()])


def fill(conn):
    conn.shelve()["a"] = {"x": 1}
    conn.documents()["a"] = {"x": 1}
    conn.table().append({"x": 1})
    conn.flush()


@pytest.mark.parametrize("kind, name, op", READ_ONLY_CASES, ids=lambda v: v if isinstance(v, str) else "")
def test_mode_r_blocks_every_write(kind, name, op):
    with ss.Connection() as conn:  # the connection itself can write
        fill(conn)
        before = list(conn._conn.iterdump())
        with pytest.raises(sqlite3.OperationalError, match="read-only with mode='r'"):
            op(getattr(conn, kind)(mode="r"))
        assert not conn._conn.in_transaction
        assert list(conn._conn.iterdump()) == before


def test_mode_r_blocks_document_indexes():
    with ss.Connection() as conn:
        fill(conn)
        if not conn.sql_json:
            pytest.skip("no JSON functions")
        with pytest.raises(sqlite3.OperationalError, match="read-only"):
            conn.documents(mode="r").create_index("x")


def test_mode_r_reads_and_leaves_other_handles_writable():
    with ss.Connection() as conn:
        fill(conn)
        shelf, docs, t = conn.shelve(mode="r"), conn.documents(mode="r"), conn.table(mode="r")
        assert dict(shelf) == dict(docs) == {"a": {"x": 1}}
        assert shelf.get("zz") is None and shelf.setdefault("a") == {"x": 1}
        assert [k for k, _ in docs.find(x=1)] == ["a"]
        assert t[1] == {"id": 1, "x": 1} and t.max("x") == 1 and t[t.x == 1].explain().sql

        conn.shelve()["b"] = 2  # another handle on the same shelf can still write
        assert shelf["b"] == 2


def test_mode_r_ignores_case_in_names_as_sqlite_does():
    with ss.Connection() as conn:
        conn.shelve("Prices")["a"] = 1
        assert dict(conn.shelve("prices", mode="r")) == {"a": 1}


# --- clear() -------------------------------------------------------------------

@pytest.mark.parametrize("kind", ["shelve", "documents"])
def test_clear_is_one_statement_and_leaves_other_shelves(kind):
    with ss.Connection() as conn:
        s, other = getattr(conn, kind)("s"), getattr(conn, kind)("other")
        s.update({str(i): i for i in range(50)})
        other["keep"] = 1
        with conn.trace() as statements:
            assert s.clear() is None
        assert [q for q in statements.sql if not q.startswith("BEGIN")] == ['DELETE FROM "s"']
        assert len(s) == 0 and dict(other) == {"keep": 1}
        s["a"] = 1  # still usable
        assert dict(s) == {"a": 1}


def test_clear_is_saved_by_flush_like_other_writes(db):
    with ss.Connection(db) as a, ss.Connection(db) as b:
        sa, sb = a.shelve(), b.shelve()
        sa["k"] = 1
        a.flush()
        sa.clear()
        assert len(sa) == 0 and len(sb) == 1
        a.flush()
        assert len(sb) == 0


def test_clear_on_an_empty_shelf_releases_the_write_lock(db):
    with ss.Connection(db) as a, ss.Connection(db, timeout=0) as b:
        sa, sb = a.shelve("a"), b.shelve("b")
        sa.clear()
        assert not a._conn.in_transaction
        sb["k"] = 1  # would raise "database is locked" if a still held the lock


def test_clear_on_an_empty_shelf_keeps_earlier_unsaved_writes():
    with ss.Connection() as conn:
        conn.shelve("other")["k"] = 1
        conn.shelve("empty").clear()
        assert conn.shelve("other")["k"] == 1


def test_clear_on_an_empty_shelf_opened_read_only_raises():
    with ss.Connection() as conn:
        conn.shelve()
        with pytest.raises(sqlite3.OperationalError, match="read-only"):
            conn.shelve(mode="r").clear()


# --- update() ------------------------------------------------------------------

@pytest.mark.parametrize("kind", ["shelve", "documents"])
def test_update_takes_what_dict_update_takes(kind):
    class HasKeys:
        def keys(self):
            return ["k"]

        def __getitem__(self, key):
            return key * 2

    with ss.Connection() as conn:
        s = getattr(conn, kind)()
        assert s.update({"a": 1}, b=2) is None
        s.update([("c", 3), ("c", 4)])  # the last value for a key wins
        s.update(((k, 5) for k in "de"), e=6)
        s.update(HasKeys())
        s.update(other=7, self=8)
        s.update({})
        s.update()
        assert dict(s) == {"a": 1, "b": 2, "c": 4, "d": 5, "e": 6, "k": "kk", "other": 7, "self": 8}
        copy = getattr(conn, kind)("copy")
        copy.update(s)
        copy.update(copy)
        assert dict(copy) == dict(s)
        with pytest.raises(TypeError):
            s.update(5)
        with pytest.raises(ValueError):
            s.update([("too", "many", "values")])


@pytest.mark.parametrize("bad", [("bad", lambda: None), ((1, 2), "bad key")])
def test_update_keeps_what_was_stored_before_a_bad_item(shelf, bad):
    with pytest.raises(Exception):
        shelf.update([("a", 1), ("b", 2), bad, ("c", 3)])
    assert dict(shelf) == {"a": 1, "b": 2}


def test_update_from_a_generator_that_reads_the_shelf(shelf):
    def pairs():
        yield "0", 1
        for i in range(1, 10):
            yield str(i), shelf[str(i - 1)] * 2
    shelf.update(pairs())
    assert shelf["9"] == 512


def test_update_from_a_generator_that_flushes(db):
    with ss.Connection(db) as a, ss.Connection(db) as b:
        sa, sb = a.shelve(), b.shelve()

        def pairs():
            for i in range(6):
                if i == 3:
                    a.flush()
                    assert len(sb) == 3
                yield str(i), i
        sa.update(pairs())
        assert len(sb) == 3  # the ones after flush() wait for the next one
        a.flush()
        assert len(sb) == 6


@pytest.mark.parametrize("write", [
    lambda s: s.update({}),
    lambda s: s.update([("k", lambda: None)]),
], ids=["nothing", "unpicklable"])
def test_update_that_stores_nothing_leaves_no_transaction(shelf, write):
    try:
        write(shelf)
    except Exception:
        pass
    assert not shelf._conn.in_transaction


def test_update_that_stores_nothing_keeps_earlier_unsaved_writes(shelf):
    shelf["a"] = 1
    shelf.update({})
    with pytest.raises(Exception):
        shelf.update(b=lambda: None)
    assert dict(shelf) == {"a": 1}


def test_update_waits_for_the_lock_and_rolls_back_cleanly(db):
    with ss.Connection(db) as a, ss.Connection(db, timeout=0) as b:
        sa, sb = a.shelve(), b.shelve()
        sa["x"] = 1
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            sb.update(y=2)
        assert not b._conn.in_transaction
        a.flush()
        sb.update(y=2)
        assert dict(sb) == {"x": 1, "y": 2}


# --- compresslevel -------------------------------------------------------------

@pytest.mark.parametrize("level", range(10))
def test_every_compresslevel_is_read_by_any_shelf(db, level):
    value = {"text": "some words to compress " * 200}
    with ss.Connection(db) as conn:
        conn.shelve(compresslevel=level)["k"] = value
        conn.shelve(compresslevel=level).update(k2=value)
    with ss.Connection(db) as conn:
        assert dict(conn.shelve()) == {"k": value, "k2": value}


def test_compresslevel_changes_the_stored_size():
    value = "".join(f"line {i * 7919 % 1000} of some text\n" for i in range(5000))
    with ss.Connection() as conn:
        def size(**level):
            conn.shelve(**level)["k"] = value
            return conn._conn.execute("SELECT LENGTH(DATA) FROM SHELVE").fetchone()[0]
        assert size(compresslevel=9) < size(compresslevel=1) < len(value) < size(compresslevel=0)
        assert size() == size(compresslevel=6)


@pytest.mark.parametrize("level", [-1, 10, 6.0, "6"])
def test_bad_compresslevel_is_rejected_when_opening(level):
    with ss.Connection() as conn:
        with pytest.raises(ValueError, match="compresslevel"):
            conn.shelve(compresslevel=level)
        assert conn.sqlite_schema() == []


def test_missing_table_error_is_still_an_assertion_error():
    with ss.Connection() as conn:
        with pytest.raises(AssertionError, match="no table 'gone'"):  # what versions before 0.4.1 raised
            conn.shelve("gone", mode="r")
        assert conn.sqlite_schema() == []  # and nothing was created


# --- replacing values while looping -------------------------------------------

@pytest.mark.parametrize("flush", [False, True])
@pytest.mark.parametrize("write", [
    lambda s, k, v: s.__setitem__(k, v),
    lambda s, k, v: s.update({k: v}),
], ids=["set", "update"])
def test_replacing_values_while_looping_visits_each_key_once(db, flush, write):
    with ss.Connection(db) as conn:
        shelf = conn.shelve("s", compresslevel=0)
        shelf.update({str(i): (i, "") for i in range(50)})
        visited = []
        for key, (n, _) in itertools.islice(shelf.items(), 200):  # islice: fail rather than loop forever
            visited.append(key)
            write(shelf, key, (n + 1, "x" * (n * 997 % 9000)))  # new sizes, so SQLite moves rows between pages
            if flush:
                conn.flush()
        assert visited == [str(i) for i in range(50)]
        assert [n for n, _ in shelf.values()] == list(range(1, 51))


def test_replacing_values_while_looping_over_values(shelf):
    shelf.update({str(i): i for i in range(50)})
    seen = []
    for value in itertools.islice(shelf.values(), 200):
        seen.append(value)
        shelf[str(value)] = value
    assert seen == list(range(50))


def test_deleting_values_while_looping_visits_each_key_once(shelf):
    shelf.update({str(i): i for i in range(50)})
    visited = []
    for key, _ in itertools.islice(shelf.items(), 200):
        visited.append(key)
        del shelf[key]
    assert visited == [str(i) for i in range(50)]
    assert len(shelf) == 0


def test_replaced_values_keep_their_place(shelf):
    shelf.update(a=1, b=2, c=3)
    shelf["a"] = 10
    shelf.update(b=20)
    assert shelf.setdefault("a", 99) == 10
    assert not shelf.acquire("b", 99)
    assert list(shelf.items()) == [("a", 10), ("b", 20), ("c", 3)]
    shelf["d"] = 4
    del shelf["a"]
    shelf["a"] = 1  # added again, so it goes to the end
    assert [k for k, _ in shelf.items()] == ["b", "c", "d", "a"]


def test_replacing_while_looping_works_on_files_from_earlier_versions(db):
    old = sqlite3.connect(db)
    old.execute("CREATE TABLE s (NAME TEXT PRIMARY KEY ON CONFLICT REPLACE, DATA BLOB)")
    for key, value in [("a", 0), ("b", 2), ("a", 1)]:  # how earlier versions replaced a value
        old.execute("INSERT INTO s (NAME, DATA) VALUES (?,?)", [key, bz2.compress(pickle.dumps(value))])
    old.commit()
    old.close()
    with ss.Connection(db) as conn:
        shelf = conn.shelve("s")
        for key, value in itertools.islice(shelf.items(), 20):
            shelf[key] = value + 1
        assert list(shelf.items()) == [("b", 3), ("a", 2)]


def test_values_can_be_replaced_on_sqlite_before_3_24(shelf, monkeypatch):
    monkeypatch.setattr(ss, "_KEEP_PLACE", "")  # what those versions use
    shelf["a"] = 1
    shelf["a"] = 2
    shelf.update(a=3, b=4)
    assert dict(shelf) == {"a": 3, "b": 4}
