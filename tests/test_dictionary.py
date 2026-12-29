import bz2
import pickle
import random
import sqlite3
import zlib

import pytest

import sqlite_shelve as ss


def record(i):
    rnd = random.Random(i)
    return {"user_id": rnd.randrange(10 ** 7), "email": f"u{rnd.randrange(10 ** 6)}@example.com",
            "address": {"city": rnd.choice(["HK", "LDN", "PAR"]), "postcode": rnd.randrange(10 ** 5)},
            "active": rnd.random() < 0.5}


@pytest.fixture
def db(tmp_path):
    return str(tmp_path / "store.db")


# --- reading ------------------------------------------------------------------

def store_with_dictionary(conn, key="a", value=None, shelf="t"):
    """Store a value compressed with a dictionary using only the documented format."""
    zdict = pickle.dumps(record(0))
    conn._conn.execute("CREATE TABLE IF NOT EXISTS _shelve_dictionaries "
                       "(SHELF TEXT PRIMARY KEY COLLATE NOCASE, DATA BLOB NOT NULL)")
    conn._conn.execute("INSERT INTO _shelve_dictionaries VALUES (?,?)", [shelf, zdict])
    c = zlib.compressobj(6, zdict=zdict)
    blob = c.compress(pickle.dumps(record(1) if value is None else value)) + c.flush()
    conn._conn.execute(f"INSERT INTO {shelf} VALUES (?,?)", [key, blob])
    conn.flush()
    return blob


def test_reads_values_stored_with_a_dictionary_next_to_gzip_ones(db):
    with ss.Connection(db) as conn:
        shelf = conn.shelve("t")
        shelf["gzip"] = "plain"
        store_with_dictionary(conn)
        assert shelf["a"] == record(1)
        assert dict(shelf.items()) == {"gzip": "plain", "a": record(1)}
        assert sorted(map(str, shelf.values())) == sorted(["plain", str(record(1))])
    with ss.Connection(db, mode="r") as conn:
        assert conn.shelve("t", mode="r")["a"] == record(1)


def test_joins_read_values_stored_with_a_dictionary():
    with ss.Connection() as conn:
        pages, hits = conn.shelve("pages"), conn.table("hits")
        store_with_dictionary(conn, "/home", shelf="pages")
        hits.append(url="/home")
        assert [page for _, page in hits.join(pages, hits.url == pages.key)] == [record(1)]


@pytest.mark.parametrize("damage", [
    "DROP TABLE _shelve_dictionaries",
    "DELETE FROM _shelve_dictionaries",
    "UPDATE _shelve_dictionaries SET DATA = X'00'",
], ids=["no table", "no row", "another dictionary"])
def test_missing_dictionary_says_so(db, damage):
    with ss.Connection(db) as conn:
        conn.shelve("t")
        store_with_dictionary(conn)
    raw = sqlite3.connect(db)
    raw.execute(damage)
    raw.commit()
    raw.close()
    with ss.Connection(db) as conn:
        shelf = conn.shelve("t")
        with pytest.raises(ss.DictionaryNotFoundError, match="'t'"):
            shelf["a"]
        with pytest.raises(ss.DictionaryNotFoundError):  # not hidden as a missing key
            shelf.get("a", "default")
        assert "a" in shelf


def test_damaged_values_raise_instead_of_returning_part_of_the_data():
    with ss.Connection() as conn:
        shelf = conn.shelve("t")
        blob = store_with_dictionary(conn)
        for cut in (7, len(blob) // 2, len(blob) - 1):
            conn._conn.execute("UPDATE t SET DATA = ?", [blob[:cut]])
            with pytest.raises(EOFError):
                shelf["a"]
        conn._conn.execute("UPDATE t SET DATA = ?", [blob[:-1] + bytes([blob[-1] ^ 1])])
        with pytest.raises(zlib.error):
            shelf["a"]


@pytest.mark.parametrize("open_store", ["shelve", "documents", "table"])
@pytest.mark.parametrize("mode", ["r", "rw"])
def test_the_dictionaries_table_cannot_be_opened_as_a_store(open_store, mode):
    with ss.Connection() as conn:
        for name in ("_shelve_dictionaries", "_SHELVE_dictionaries"):
            with pytest.raises(ValueError, match="another name"):
                getattr(conn, open_store)(name, mode=mode)


# --- building -----------------------------------------------------------------

def fill(shelf, count=300, start=0):
    shelf.update({str(i): record(i) for i in range(start, start + count)})


def blob(shelf, key):
    return shelf._conn.execute(f"SELECT DATA FROM {shelf._sql_name} WHERE NAME = ?", [key]).fetchone()[0]


def dictionaries(conn):
    try:
        return conn._conn.execute("SELECT COUNT(*) FROM _shelve_dictionaries").fetchone()[0]
    except sqlite3.OperationalError:  # no such table
        return 0


def test_build_dictionary_shrinks_new_values_and_leaves_old_ones(db):
    with ss.Connection(db) as conn:
        shelf = conn.shelve("t")
        fill(shelf)
        before = blob(shelf, "5")
        saving = shelf.build_dictionary()
        assert 0.4 < saving < 1
        assert blob(shelf, "5") == before
        shelf["5"] = record(5)
        assert len(blob(shelf, "5")) < 0.6 * len(before)
        fill(shelf, start=300)
        assert dict(shelf) == {str(i): record(i) for i in range(600)}


def test_shelves_opened_later_use_the_dictionary(db):
    with ss.Connection(db) as conn:
        fill(conn.shelve("Data"))
        fill(conn.shelve("other"))
        conn.shelve("Data").build_dictionary()
    with ss.Connection(db) as conn:
        for name, first in (("Data", b"\x78"), ("data", b"\x78"), ("other", b"\x1f")):  # SQLite ignores case
            shelf = conn.shelve(name)
            shelf["new"] = record(1)
            assert blob(shelf, "new")[:1] == first
            assert shelf["new"] == record(1)
        plain = conn.shelve("Data", compresslevel=0)
        plain["raw"] = record(1)
        assert blob(plain, "raw")[:2] == b"\x1f\x8b"


def test_shelves_already_open_elsewhere_read_the_new_values(db):
    with ss.Connection(db) as conn, ss.Connection(db) as other:
        shelf, theirs = conn.shelve("t"), other.shelve("t")
        fill(shelf)
        conn.flush()
        assert theirs["1"] == record(1)
        shelf.build_dictionary()
        shelf["new"] = "value"
        conn.flush()
        assert theirs["new"] == "value"
        theirs["gzip"] = "still works"
        other.flush()
        assert shelf["gzip"] == "still works"


def test_build_dictionary_saves_at_once_with_earlier_writes(db):
    with ss.Connection(db) as conn, ss.Connection(db) as other:
        shelf = conn.shelve("t")
        fill(shelf)
        shelf.build_dictionary()
        assert dictionaries(other) == 1
        assert len(other.shelve("t")) == 300
        assert not conn._conn.in_transaction


def test_every_way_of_storing_uses_the_dictionary():
    with ss.Connection() as conn:
        shelf = conn.shelve("t")
        fill(shelf)
        shelf.build_dictionary()
        shelf["set"] = 1
        shelf.update(update=2)
        assert shelf.acquire("acquire", 3)
        shelf.setdefault("setdefault", 4)
        for key in ("set", "update", "acquire", "setdefault"):
            assert blob(shelf, key)[:1] == b"\x78"
        assert [shelf[k] for k in ("set", "update", "acquire", "setdefault")] == [1, 2, 3, 4]


@pytest.mark.parametrize("values", [
    [],
    [record(i) for i in range(19)],
    [random.Random(i).getrandbits(8000) for i in range(100)],
], ids=["empty", "too few", "random"])
def test_build_dictionary_changes_nothing_when_it_would_not_help(values):
    with ss.Connection() as conn:
        shelf = conn.shelve("t")
        shelf.update({str(i): v for i, v in enumerate(values)})
        assert shelf.build_dictionary() == 0.0
        assert dictionaries(conn) == 0
        shelf["new"] = 1
        assert blob(shelf, "new")[:2] == b"\x1f\x8b"


def test_clear_keeps_the_dictionary():
    with ss.Connection() as conn:
        shelf = conn.shelve("t")
        fill(shelf)
        shelf.build_dictionary()
        shelf.clear()
        assert dictionaries(conn) == 1
        shelf["a"] = record(1)
        assert conn.shelve("t")["a"] == record(1)


def test_build_dictionary_fails_cleanly_while_another_writer_holds_the_lock(db):
    with ss.Connection(db, timeout=0.1) as conn, ss.Connection(db) as other:
        shelf = conn.shelve("t")
        fill(shelf)
        conn.flush()
        other.shelve("t")["busy"] = 1
        with pytest.raises(sqlite3.OperationalError, match="locked"):
            shelf.build_dictionary()
        assert not conn._conn.in_transaction
        other.flush()
        shelf["a"] = 1
        assert blob(shelf, "a")[:2] == b"\x1f\x8b"  # nothing uses a dictionary that wasn't saved
        assert shelf.build_dictionary() > 0.4


@pytest.mark.parametrize("method", ["build_dictionary"])
def test_where_dictionaries_are_not_available(method):
    with ss.Connection() as conn:
        fill(conn.shelve("t"))
        with pytest.raises(sqlite3.OperationalError, match="read-only"):
            getattr(conn.shelve("t", mode="r"), method)()
        with pytest.raises(ValueError, match="compresslevel=0"):
            getattr(conn.shelve("t", compresslevel=0), method)()
        with pytest.raises(TypeError, match="aren't compressed"):
            getattr(conn.documents("d"), method)()
        assert dictionaries(conn) == 0


def test_a_shelf_has_one_dictionary_for_good():
    with ss.Connection() as conn:
        shelf = conn.shelve("t")
        fill(shelf)
        assert shelf.build_dictionary() > 0.4
        first = shelf._dictionary
        shelf["old"] = "kept"
        assert shelf.build_dictionary() == 0.0
        assert conn.shelve("T").build_dictionary() == 0.0  # SQLite ignores case
        assert dictionaries(conn) == 1
        assert conn.shelve("t")._dictionary == first
        assert shelf["old"] == "kept"


def test_two_connections_building_at_once_share_one_dictionary(db, monkeypatch):
    with ss.Connection(db) as conn, ss.Connection(db) as other:
        shelf, theirs = conn.shelve("t"), other.shelve("t")
        fill(shelf)
        conn.flush()
        write, built = shelf._write, []

        def write_after_the_other(sql, params=()):
            if not built:
                built.append(theirs.build_dictionary())
            return write(sql, params)
        monkeypatch.setattr(shelf, "_write", write_after_the_other)
        shelf.build_dictionary()
        monkeypatch.undo()
        assert built[0] > 0.4
        assert dictionaries(conn) == 1
        assert shelf._dictionary == theirs._dictionary
        shelf["mine"] = record(1)
        conn.flush()
        assert theirs["mine"] == record(1)


def test_storing_the_values_again_uses_the_dictionary(db):
    with ss.Connection(db) as conn:
        shelf = conn.shelve("t")
        fill(shelf)
        shelf._conn.execute("INSERT INTO t VALUES ('bz2', ?)", [bz2.compress(pickle.dumps(record(1000)))])
        want = dict(shelf)
        shelf.build_dictionary()
        size = "SELECT SUM(LENGTH(DATA)) FROM t"
        before = conn._conn.execute(size).fetchone()[0]
        for key in list(shelf):
            shelf[key] = shelf[key]
        assert conn._conn.execute(size).fetchone()[0] < 0.6 * before
        assert {blob(shelf, key)[:1] for key in shelf} == {b"\x78"}
        assert dict(shelf) == want
