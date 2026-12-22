import bz2
import gzip
import pickle
import random
import sqlite3
import threading
import time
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
    conn._conn.execute("CREATE TABLE IF NOT EXISTS _shelve_dictionaries (SEQ INTEGER PRIMARY KEY, "
                       "ID INTEGER NOT NULL, SHELF TEXT NOT NULL, CREATED TEXT, DATA BLOB NOT NULL)")
    conn._conn.execute("INSERT INTO _shelve_dictionaries (ID, SHELF, DATA) VALUES (?,?,?)",
                       [zlib.adler32(zdict), shelf, zdict])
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


@pytest.mark.parametrize("drop", [True, False])
def test_missing_dictionary_says_so(db, drop):
    with ss.Connection(db) as conn:
        conn.shelve("t")
        store_with_dictionary(conn)
    raw = sqlite3.connect(db)
    raw.execute("DROP TABLE _shelve_dictionaries" if drop else "DELETE FROM _shelve_dictionaries")
    raw.commit()
    raw.close()
    with ss.Connection(db) as conn:
        shelf = conn.shelve("t")
        with pytest.raises(ss.DictionaryNotFoundError, match="%08x" % zlib.adler32(pickle.dumps(record(0)))):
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
    return conn._conn.execute("SELECT COUNT(*) FROM _shelve_dictionaries").fetchone()[0]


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
        assert not conn._has_dictionaries()
        shelf["new"] = 1
        assert blob(shelf, "new")[:2] == b"\x1f\x8b"


def test_calling_it_again_adds_a_dictionary_only_if_the_values_changed():
    with ss.Connection() as conn:
        shelf = conn.shelve("t")
        fill(shelf)
        first = shelf.build_dictionary()
        assert shelf.build_dictionary() == pytest.approx(first, abs=0.1)
        assert dictionaries(conn) == 1
        shelf["old"] = "kept"
        for i in range(300):
            shelf[str(i)] = {"title": f"A quite different kind of value, number {i}", "lines": ["same text"] * 3}
        assert shelf.build_dictionary() > 0.3
        assert dictionaries(conn) == 2
        assert shelf["old"] == "kept"  # still uses the first one


def test_clear_keeps_the_dictionary():
    with ss.Connection() as conn:
        shelf = conn.shelve("t")
        fill(shelf)
        shelf.build_dictionary()
        shelf.clear()
        assert dictionaries(conn) == 1
        shelf["a"] = record(1)
        assert conn.shelve("t")["a"] == record(1)


def test_dictionaries_with_the_same_checksum_are_told_apart():
    a, b = b"\x01\x00\x01" + b"x" * 50, b"\x00\x02\x00" + b"x" * 50
    assert zlib.adler32(a) == zlib.adler32(b)
    with ss.Connection() as conn:
        one, two = conn.shelve("one"), conn.shelve("two")
        one._save_dictionary(a)
        two._save_dictionary(b)
        assert one._dictionary != two._dictionary
        one["a"], two["a"] = "x" * 40, "x" * 41
        conn._dictionaries.clear()
        assert (one["a"], two["a"]) == ("x" * 40, "x" * 41)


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


@pytest.mark.parametrize("method", ["build_dictionary", "recompress"])
def test_where_dictionaries_are_not_available(method):
    with ss.Connection() as conn:
        fill(conn.shelve("t"))
        with pytest.raises(sqlite3.OperationalError, match="read-only"):
            getattr(conn.shelve("t", mode="r"), method)()
        with pytest.raises(ValueError, match="compresslevel=0"):
            getattr(conn.shelve("t", compresslevel=0), method)()
        with pytest.raises(TypeError, match="aren't compressed"):
            getattr(conn.documents("d"), method)()
        assert not conn._has_dictionaries()


# --- recompressing ------------------------------------------------------------

def stored_size(shelf):
    return shelf._conn.execute(f"SELECT COALESCE(SUM(LENGTH(DATA)), 0) FROM {shelf._sql_name}").fetchone()[0]


def test_recompress_rewrites_every_kind_of_value(db):
    with ss.Connection(db) as conn:
        shelf = conn.shelve("t")
        fill(shelf)
        shelf._conn.execute("INSERT INTO t VALUES ('bz2', ?)", [bz2.compress(pickle.dumps(record(1000)))])
        want = dict(shelf.items())
        shelf.build_dictionary()
        before = stored_size(shelf)
        saved = shelf.recompress()
        assert saved > 0.4 * before
        assert stored_size(shelf) == before - saved
        assert list(shelf.items()) == list(want.items())  # same values, same order
        assert blob(shelf, "bz2")[:1] == b"\x78"
        assert shelf.recompress() == 0
        assert not conn._conn.in_transaction
    with ss.Connection(db) as conn:
        assert dict(conn.shelve("t")) == want


def test_recompress_moves_values_to_the_newest_dictionary():
    with ss.Connection() as conn:
        shelf = conn.shelve("t")
        fill(shelf)
        shelf._save_dictionary(b"nothing like the values" * 5)
        shelf.recompress()
        shelf.build_dictionary()
        assert dictionaries(conn) == 2
        shelf.recompress()
        assert {ss._dictionary_checksum(blob(shelf, k)) for k in shelf} == {shelf._dictionary}
        assert dict(shelf) == {str(i): record(i) for i in range(300)}


def test_recompress_never_unpickles():
    with ss.Connection() as conn:
        shelf = conn.shelve("t")
        fill(shelf)
        conn._conn.execute("INSERT INTO t VALUES ('odd', ?)", [gzip.compress(b"not a pickle " * 20)])
        assert shelf.build_dictionary() > 0
        assert shelf.recompress() > 0


def test_recompress_without_a_dictionary_applies_the_compresslevel():
    text = " ".join(str(random.Random(1).random()) for _ in range(3)) + "".join(chr(97 + i * i % 26) for i in range(9000))
    with ss.Connection() as conn:
        conn.shelve("t", compresslevel=0)["a"] = text
        assert conn.shelve("t").recompress() > 5000
        shelf = conn.shelve("t", compresslevel=1)
        assert shelf.recompress() == 0  # never makes a value larger
        assert shelf["a"] == text
        assert conn.shelve("empty").recompress() == 0


def test_recompress_stops_at_a_damaged_value_and_keeps_the_rest(db):
    with ss.Connection(db) as conn:
        shelf = conn.shelve("t")
        fill(shelf)
        shelf.build_dictionary()
        conn._conn.execute("UPDATE t SET DATA = X'00' WHERE NAME = '299'")
        conn.flush()
        with pytest.raises(OSError):
            shelf.recompress()
        assert not conn._conn.in_transaction
        assert all(shelf[str(i)] == record(i) for i in range(299))


def test_other_connections_can_write_during_recompress(db):
    with ss.Connection(db) as conn:
        shelf = conn.shelve("t")
        fill(shelf, 5000)
        shelf.build_dictionary()
        running, written, errors = threading.Event(), [], []

        def writer():
            try:
                with ss.Connection(db) as other:
                    theirs = other.shelve("t")
                    running.set()
                    while running.is_set():
                        key = str(len(written) * 97 % 5000)
                        theirs[key] = {"changed": key}
                        other.flush()
                        written.append(key)
                        time.sleep(0.001)
            except Exception as e:
                errors.append(e)

        thread = threading.Thread(target=writer)
        thread.start()
        running.wait(10)
        shelf.recompress()
        during = len(written)
        running.clear()
        thread.join(30)
        assert not errors
        assert during > 0
        changed = set(written)
        assert dict(shelf) == {str(i): {"changed": str(i)} if str(i) in changed else record(i) for i in range(5000)}
