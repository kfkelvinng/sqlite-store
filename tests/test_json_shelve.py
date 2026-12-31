import itertools
import math
import sqlite3

import pytest

import sqlite_shelve as ss

HAS_JSON = ss.Connection().sqlite_has_json()
needs_json = pytest.mark.skipif(not HAS_JSON, reason="this SQLite has no JSON functions")

DOCS = {
    "alice": {"age": 30, "city": "HK", "admin": True, "address": {"city": "Kowloon"}, "tags": ["a"]},
    "bob": {"age": 25, "city": "LDN", "admin": False, "address": {"city": "Camden"}, "tags": []},
    "carol": {"age": 30.0, "city": "NYC", "admin": None, "address": None},
    "dave": {"age": "30", "city": ["HK"], "nickname": None},
    "erin": {"age": 1, "city": '["HK"]', "address": {"city": {"name": "HK"}}},
    "frank": {"age": True},
    "list-doc": [1, 2, 3],
    "string-doc": "just a string",
    "null-doc": None,
}

QUERIES = [
    {},
    {"age": 30},
    {"age": "30"},
    {"age": 1},
    {"age": True},
    {"admin": True},
    {"admin": False},
    {"admin": None},
    {"nickname": None},
    {"address": None},
    {"city": "HK"},
    {"city": '["HK"]'},
    {"address.city": "Kowloon"},
    {"address.city.name": "HK"},
    {"age": 30, "city": "HK"},
    {"age": 30, "city": "NYC"},
    {"missing": 1},
    {"missing": None},
]


@pytest.fixture(params=[pytest.param(True, marks=needs_json), False], ids=["sql", "python"])
def docs(request):
    with ss.Connection(sql_json=request.param) as conn:
        shelf = conn.documents()
        shelf.update(DOCS)
        yield shelf


# --- storage -----------------------------------------------------------------

def test_values_round_trip_as_json_text(docs):
    assert docs["alice"] == DOCS["alice"]
    assert docs["list-doc"] == [1, 2, 3]
    assert docs["null-doc"] is None
    raw, = docs._conn.execute("SELECT DATA FROM DOCUMENTS WHERE NAME='bob'").fetchone()
    assert isinstance(raw, str) and raw.startswith('{"age":25')


def test_default_table_and_dict_api(docs):
    assert docs.table_name == "DOCUMENTS"
    assert len(docs) == len(DOCS)
    assert docs.get("nobody") is None
    with pytest.raises(KeyError):
        docs["nobody"]
    assert docs.acquire("zoe", {"age": 9}) is True
    assert docs.acquire("zoe", {"age": 10}) is False


@pytest.mark.parametrize("bad", [{1, 2}, object(), math.nan, math.inf])
def test_non_json_values_are_rejected(docs, bad):
    with pytest.raises((TypeError, ValueError)):
        docs["bad"] = bad
    assert "bad" not in docs


def test_documents_and_pickled_shelves_share_a_file():
    with ss.Connection() as conn:
        conn.shelve("objects")["k"] = {1, 2}
        conn.documents("people")["k"] = {"age": 3}
        assert conn.shelve("objects")["k"] == {1, 2}
        assert next(conn.documents("people").find(age=3)) == ("k", {"age": 3})


# --- find --------------------------------------------------------------------

@pytest.mark.parametrize("query", QUERIES, ids=lambda q: str(q))
def test_find_matches_the_python_definition(docs, query):
    def expected():
        missing = object()
        names = []
        for name, doc in DOCS.items():
            ok = True
            for field, value in query.items():
                found = doc
                for part in field.split("."):
                    found = found.get(part, missing) if isinstance(found, dict) else missing
                if value is None:
                    ok &= found is None
                else:
                    ok &= (found is not missing and found is not None and not isinstance(found, (dict, list))
                           and isinstance(found, str) == isinstance(value, str) and found == value)
            if ok:
                names.append(name)
        return sorted(names)

    assert sorted(name for name, _ in docs.find(query)) == expected()


def test_sql_and_python_find_agree():
    if not HAS_JSON:
        pytest.skip("this SQLite has no JSON functions")
    with ss.Connection(sql_json=True) as a, ss.Connection(sql_json=False) as b:
        sa, sb = a.documents(), b.documents()
        sa.update(DOCS)
        sb.update(DOCS)
        for query in QUERIES:
            assert sorted(sa.find(query)) == sorted(sb.find(query)), query


def test_find_spot_checks(docs):
    assert sorted(n for n, _ in docs.find(age=30)) == ["alice", "carol"]  # 30 == 30.0, not "30"
    assert sorted(n for n, _ in docs.find(age=1)) == ["erin", "frank"]  # JSON true is 1, as in Python
    assert [n for n, _ in docs.find(city="HK")] == ["alice"]
    assert [n for n, _ in docs.find({"address.city": "Kowloon"})] == ["alice"]
    assert sorted(n for n, _ in docs.find(admin=None)) == ["carol"]
    assert dict(docs.find(city="LDN")) == {"bob": DOCS["bob"]}


def test_find_rejects_bad_criteria(docs):
    with pytest.raises(TypeError):
        list(docs.find(tags=["a"]))
    for bad in ["a'b", 'a"b', "a..b", ""]:
        with pytest.raises(ValueError):
            list(docs.find({bad: 1}))


# --- indexes -----------------------------------------------------------------

@needs_json
def test_create_index_is_used_by_find():
    with ss.Connection(sql_json=True) as conn:
        docs = conn.documents()
        docs.update(DOCS)
        name = docs.create_index("address.city")
        assert name == "DOCUMENTS__address_city"
        assert docs.create_index("address.city") == name  # idempotent
        sql = "SELECT NAME FROM DOCUMENTS WHERE json_extract(DATA, '$.\"address\".\"city\"') = ?"
        plan = " ".join(str(row) for row in conn._conn.execute("EXPLAIN QUERY PLAN " + sql, ["Kowloon"]))
        assert name in plan
        assert [n for n, _ in docs.find({"address.city": "Kowloon"})] == ["alice"]


def test_create_index_without_sql_json_raises_clear_error():
    with ss.Connection(sql_json=False) as conn:
        docs = conn.documents()
        docs["a"] = {"age": 1}
        with pytest.raises(ss.JsonUnavailableError, match="find\\(\\) still works"):
            docs.create_index("age")
        assert [n for n, _ in docs.find(age=1)] == ["a"]
        indexes = conn._conn.execute("SELECT name FROM sqlite_schema WHERE type='index' AND tbl_name='DOCUMENTS'")
        assert [r[0] for r in indexes if not r[0].startswith("sqlite_autoindex")] == []


@needs_json
def test_index_works_for_other_connections(tmp_path):
    path = str(tmp_path / "docs.db")
    with ss.Connection(path) as conn:
        conn.documents().create_index("age")
    with ss.Connection(path) as other:  # a plain connection, nothing registered
        other.documents()["x"] = {"age": 5}
    with ss.Connection(path) as conn:
        assert [n for n, _ in conn.documents().find(age=5)] == ["x"]


# Values and names that some versions of SQLite read differently from Python
TRICKY = [
    ({"é": 1}, {"é": 1}, True),
    ({"城市": {"区": "x"}}, {"城市.区": "x"}, True),
    ({"\U0001f600": 1}, {"\U0001f600": 1}, True),
    ({"a\tb": 1}, {"a\tb": 1}, True),
    ({"a\0b": 1}, {"a\0b": 1}, True),
    ({"a\0b": 1}, {"a": 1}, False),
    ({"\ud800": 1}, {"\ud800": 1}, True),
    ({"a": 14.455526098472493}, {"a": 14.455526098472493}, True),
    ({"a": 14.455526098472493}, {"a": 14.455526098472495}, False),
    ({"a": 5e-324}, {"a": 5e-324}, True),
    ({"a": 5e-324}, {"a": 0}, False),
    ({"a": 1.7976931348623157e308}, {"a": 1.7976931348623157e308}, True),
    ({"a": -1.7976931348623157e308}, {"a": -1.7976931348623157e308}, True),
    ({"a": 1.7976931348623157e308}, {"a": float("inf")}, False),
    ({"a": 1.5}, {"a": float("nan")}, False),
    ({"a": 2 ** 53 + 1}, {"a": 2 ** 53 + 1}, True),
    ({"a": 2 ** 53 + 1}, {"a": 2.0 ** 53}, False),
    ({"a": 1e18}, {"a": 10 ** 18}, True),
    ({"a": 123456789012345680.0}, {"a": 123456789012345680}, True),
    ({"a": 2 ** 63 - 1}, {"a": 2 ** 63 - 1}, True),
    ({"a": -2 ** 63}, {"a": -2 ** 63}, True),
    ({"a": 2 ** 64}, {"a": 2 ** 64}, True),
    ({"a": 2 ** 64}, {"a": 2 ** 64 + 1}, False),
    ({"a": 2 ** 64}, {"a": 2.0 ** 64}, True),
    ({"a": 10 ** 400}, {"a": 10 ** 400}, True),
    ({"a": -10 ** 400}, {"a": -10 ** 400}, True),
    ({"a": "x\0y"}, {"a": "x\0y"}, True),
    ({"a": "x\0y"}, {"a": "x"}, False),
    ({"a": "x"}, {"a": "x\0y"}, False),
    ({"a": "x\ud800"}, {"a": "x\ud800"}, True),
]


@pytest.mark.parametrize("sql_json, index", [
    (False, False),
    pytest.param(True, False, marks=needs_json),
    pytest.param(True, True, marks=needs_json),
])
@pytest.mark.parametrize("doc, where, found", TRICKY, ids=lambda v: ascii(v)[:40])
def test_find_reads_tricky_values_as_python_does(doc, where, found, sql_json, index):
    with ss.Connection(sql_json=sql_json) as conn:
        docs = conn.documents()
        docs["k"] = doc
        docs["other"] = {"b": 1}
        if index:
            for field in where:
                docs.create_index(field)
        assert dict(docs.find(where)) == ({"k": doc} if found else {})


@needs_json
@pytest.mark.parametrize("field, value", [("a", 3), ("a", 0.1), ("a", 2 ** 60), ("a", 2 ** 70), ("a", "x"), ("a", "x\0y"), ("é", 1),
                                          ("a\0b", 1)], ids=ascii)
def test_find_uses_the_index_for_tricky_values(field, value):
    with ss.Connection() as conn:
        docs = conn.documents()
        name = docs.create_index(field)
        docs["k"] = {field: value}
        with conn.trace(explain=True) as statements:
            assert list(docs.find({field: value})) == [("k", {field: value})]
        assert name in str(statements)


@needs_json
def test_join_on_a_field_name_outside_ascii():
    with ss.Connection() as conn:
        t, docs = conn.table("t"), conn.documents()
        t.append(city="HK")
        docs["k"] = {"城市": "HK"}
        assert [doc for _, doc in t.join(docs, t.city == docs.field("城市"))] == [{"城市": "HK"}]


# --- JSON detection ----------------------------------------------------------

def test_sql_json_detection():
    assert ss.Connection().sql_json is HAS_JSON
    assert ss.Connection(sql_json=False).sql_json is False


def test_sql_json_true_without_json_raises(monkeypatch):
    monkeypatch.setattr(ss.Connection, "sqlite_has_json", lambda self: False)
    with pytest.raises(ss.JsonUnavailableError, match="sql_json=True"):
        ss.Connection(sql_json=True)
    assert ss.Connection().sql_json is False  # auto-detect falls back to Python


def test_sqlite_has_json_handles_missing_functions():
    conn = ss.Connection()
    real = conn._conn

    class NoJson:  # stands in for an SQLite built without JSON
        def execute(self, sql, *args):
            if "json_" in sql:
                raise sqlite3.OperationalError("no such function: json_extract")
            return real.execute(sql, *args)

    conn._conn = NoJson()
    assert conn.sqlite_has_json() is False
    conn._conn = real
    conn.close()


def test_del_missing_document_raises_key_error(docs):
    with pytest.raises(KeyError):
        del docs["nobody"]
    del docs["alice"]
    assert "alice" not in docs


@pytest.mark.parametrize("flush", [False, True])
@pytest.mark.parametrize("sql_json, index", [
    (False, False),
    pytest.param(True, False, marks=needs_json),
    pytest.param(True, True, marks=needs_json),
])
@pytest.mark.parametrize("read", [lambda d: d.items(), lambda d: d.find(city="HK")], ids=["items", "find"])
def test_replacing_documents_while_looping_visits_each_once(read, sql_json, index, flush):
    with ss.Connection(sql_json=sql_json) as conn:
        docs = conn.documents("d")
        docs.update({str(i): {"city": "HK", "n": i} for i in range(50)})
        if index:
            docs.create_index("city")
            docs.create_index("n")
        visited = []
        for key, doc in itertools.islice(read(docs), 200):  # islice: fail rather than loop forever
            visited.append(key)
            docs[key] = {**doc, "n": doc["n"] + 100}
            if flush:
                conn.flush()
        assert visited == [str(i) for i in range(50)]
        assert [doc["n"] for doc in docs.values()] == list(range(100, 150))
        assert [k for k, _ in docs.find(n=100)] == ["0"]  # an index follows the replaced value
        assert list(docs.find(n=0)) == []
        if index:
            assert conn._conn.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
