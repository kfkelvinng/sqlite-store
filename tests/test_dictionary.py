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
