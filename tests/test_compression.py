import bz2
import gzip
import importlib
import lzma
import pickle
import sys
import zlib

import pytest

import sqlite_shelve as ss

# How each format's values start in the file. Changing one would make stored values unreadable.
STARTS = {"gzip": b"\x1f\x8b", "zlib": b"\x78", "bz2": b"BZh", "xz": b"\xfd7zXZ\x00",
          "zstd": b"\x28\xb5\x2f\xfd", "lz4": b"\x04\x22\x4d\x18", "brotli": b"BR"}
LEVELS = {"gzip": (0, 9), "zlib": (0, 9), "bz2": (1, 9), "xz": (0, 9), "zstd": (1, 22), "lz4": (0, 12),
          "brotli": (0, 11)}
WITH_DICTIONARIES = ["gzip", "zlib", "zstd"]
OPTIONAL = {"zstd": "compression.zstd" if sys.version_info >= (3, 14) else "backports.zstd",
            "lz4": "lz4.frame", "brotli": "brotli"}


def need(*compressions):
    """Skip the test if the package for one of these isn't installed."""
    for compression in compressions:
        if compression in OPTIONAL:
            pytest.importorskip(OPTIONAL[compression])


def installed():
    for compression in STARTS:
        try:
            if compression in OPTIONAL:
                importlib.import_module(OPTIONAL[compression])
            yield compression
        except ImportError:
            pass


def record(i):
    return {"name": f"User {i}", "email": f"user{i * 7919}@example.com", "active": i % 3 == 0}


def blob(shelf, key):
    return shelf._conn.execute(f"SELECT DATA FROM {shelf._sql_name} WHERE NAME = ?", [key]).fetchone()[0]


@pytest.mark.parametrize("compression", STARTS)
def test_every_format_and_level_round_trips(compression):
    need(compression)
    values = {"empty": b"", "text": "some text " * 500, "bytes": bytes(range(256)) * 20, "record": record(1)}
    lowest, highest = LEVELS[compression]
    with ss.Connection() as conn:
        for level in (None, lowest, highest):
            shelf = conn.shelve(f"t{level}", compression=compression, compresslevel=level)
            shelf.update(values)
            assert blob(shelf, "text").startswith(STARTS[compression])
            assert dict(conn.shelve(f"t{level}")) == values  # needs no setting to read
            assert dict(conn.shelve(f"t{level}", mode="r")) == values
        assert len(blob(conn.shelve("tNone"), "text")) < 500


@pytest.mark.parametrize("compression", STARTS)
def test_levels_out_of_range_are_refused(compression):
    need(compression)
    lowest, highest = LEVELS[compression]
    with ss.Connection() as conn:
        for level in (lowest - 1, highest + 1, "6", 1.5):
            with pytest.raises(ValueError, match=f"from {lowest} to {highest} for {compression}"):
                conn.shelve("t", compression=compression, compresslevel=level)
        assert conn.sqlite_schema() == []


@pytest.mark.parametrize("compression", ["GZIP", "zip", "", None])
def test_unknown_formats_are_refused(compression):
    with ss.Connection() as conn:
        with pytest.raises(ValueError, match="must be one of 'gzip', 'zlib'"):
            conn.shelve("t", compression=compression)


def test_one_shelf_can_hold_every_format():
    formats = list(installed())
    assert len(formats) >= 4
    with ss.Connection() as conn:
        for compression in formats:
            conn.shelve("t", compression=compression)[compression] = record(1)
        shelf = conn.shelve("t")
        assert dict(shelf) == {compression: record(1) for compression in formats}
        assert all(blob(shelf, c).startswith(STARTS[c]) for c in formats)


def test_standard_formats_can_be_read_without_this_library():
    with ss.Connection() as conn:
        for compression, decompress in (("gzip", gzip.decompress), ("zlib", zlib.decompress),
                                        ("bz2", bz2.decompress), ("xz", lzma.decompress)):
            shelf = conn.shelve(compression, compression=compression)
            shelf["a"] = record(1)
            assert pickle.loads(decompress(blob(shelf, "a"))) == record(1)


@pytest.mark.parametrize("compression, package", [("zstd", "backports.zstd"), ("lz4", "lz4"), ("brotli", "brotli")])
def test_a_missing_package_says_what_to_install(compression, package, monkeypatch, tmp_path):
    need(compression)
    with ss.Connection(str(tmp_path / "a.db")) as conn:
        conn.shelve("t", compression=compression)["a"] = 1
        module = OPTIONAL[compression]
        for name in (module, module.partition(".")[0]):
            monkeypatch.setitem(sys.modules, name, None)
        with pytest.raises(ImportError, match=f"pip install {package}"):
            conn.shelve("new", compression=compression)
        assert len(conn.sqlite_schema()) == 2  # "t" and its index: "new" wasn't created
        with pytest.raises(ImportError, match=f"pip install {package}"):
            conn.shelve("t")["a"]


# --- dictionaries -------------------------------------------------------------

@pytest.mark.parametrize("compression", WITH_DICTIONARIES)
def test_dictionaries(compression, tmp_path):
    need(compression)
    db = str(tmp_path / "a.db")
    with ss.Connection(db) as conn:
        shelf = conn.shelve("t", compression=compression)
        shelf.update({str(i): record(i) for i in range(300)})
        assert 0.3 < shelf.build_dictionary() < 1
        shelf["new"] = record(5)
        assert len(blob(shelf, "new")) < 0.7 * len(blob(shelf, "5"))
        assert blob(shelf, "new")[:1] == (b"Z" if compression == "zstd" else b"\x78")
    with ss.Connection(db) as conn:
        assert conn.shelve("t")["new"] == record(5)


def test_formats_share_a_shelfs_dictionary():
    need("zstd")
    with ss.Connection() as conn:
        shelf = conn.shelve("t")
        shelf.update({str(i): record(i) for i in range(300)})
        shelf.build_dictionary()
        for compression in STARTS:
            if compression in installed():
                conn.shelve("t", compression=compression)[compression] = record(1)
                assert shelf[compression] == record(1)
        assert blob(shelf, "zstd")[:2] == b"ZD"
        assert blob(shelf, "bz2")[:3] == b"BZh"  # can't use it


@pytest.mark.parametrize("compression", WITH_DICTIONARIES)
@pytest.mark.parametrize("damage", ["DELETE FROM _shelve_dictionaries", "UPDATE _shelve_dictionaries SET DATA = X'00'"])
def test_a_wrong_dictionary_is_noticed(compression, damage):
    need(compression)
    with ss.Connection() as conn:
        shelf = conn.shelve("t", compression=compression)
        shelf.update({str(i): record(i) for i in range(300)})
        shelf.build_dictionary()
        shelf["new"] = record(5)
        conn._conn.execute(damage)
        with pytest.raises(ss.DictionaryNotFoundError):
            conn.shelve("t")["new"]


@pytest.mark.parametrize("compression", sorted(set(STARTS) - set(WITH_DICTIONARIES)))
def test_formats_without_dictionaries_say_so(compression):
    need(compression)
    with ss.Connection() as conn:
        with pytest.raises(ValueError, match="use gzip, zlib or zstd"):
            conn.shelve("t", compression=compression).build_dictionary()


@pytest.mark.parametrize("compression", STARTS)
def test_damaged_values_raise(compression):
    need(compression)
    with ss.Connection() as conn:
        shelf = conn.shelve("t", compression=compression)
        shelf["a"] = [record(i) for i in range(50)]
        whole = blob(shelf, "a")
        for cut in (len(whole) // 2, len(whole) - 1):
            conn._conn.execute("UPDATE t SET DATA = ?", [whole[:cut]])
            with pytest.raises(Exception):
                shelf["a"]
