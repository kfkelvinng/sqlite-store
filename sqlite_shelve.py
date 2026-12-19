import pickle
import bz2
import gzip
import json
import re

import sqlite3


class JsonUnavailableError(RuntimeError):
    """Raised when an operation needs SQLite's JSON functions and they are missing."""


class Connection:
    def __init__(self, path_str=":memory:", mode="rw", timeout: float = 5.0, wal: bool = True,
                 sql_json: "Optional[bool]" = None):
        """Open a store.

        timeout: seconds to wait for another connection's write lock before
            raising sqlite3.OperationalError("database is locked").
        wal: put a file database in write-ahead-log mode, so readers never
            block a writer's commit. The setting is stored in the file.
            Turn it off for databases on network drives, where WAL does not work.
        sql_json: whether document shelves query with SQLite's JSON functions.
            None (default) uses them when this SQLite has them, and otherwise
            filters in Python. False always filters in Python. True requires
            them and raises JsonUnavailableError if they are missing.
        """
        self._conn = None
        self._sql_json = sql_json
        if "w" not in mode:
            import pathlib
            uri_str = pathlib.Path(path_str).absolute().as_uri() + "?mode=ro"
            self._conn = sqlite3.Connection(uri_str, timeout=timeout, check_same_thread=False, uri=True)
        else:
            self._conn = sqlite3.Connection(path_str, timeout=timeout, check_same_thread=False)
            if wal and path_str != ":memory:":
                self._conn.execute("PRAGMA journal_mode=WAL")
        if sql_json is None:
            self._sql_json = self.sqlite_has_json()
        elif sql_json and not self.sqlite_has_json():
            raise JsonUnavailableError(
                f"sql_json=True, but SQLite {sqlite3.sqlite_version} in this Python has no JSON functions. "
                "Use SQLite 3.38+ (or a build with JSON1), or pass sql_json=None to filter in Python instead.")

    def sqlite_has_json(self) -> bool:
        """True if this SQLite has JSON functions (built in since 3.38, optional before)."""
        try:
            self._conn.execute("SELECT json_extract('{\"a\":1}', '$.a')").fetchone()
            return True
        except sqlite3.OperationalError:
            return False

    @property
    def sql_json(self) -> bool:
        """True if document shelves on this connection query with SQL JSON functions."""
        return self._sql_json

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass

    def close(self):
        if self._conn is not None:
            try:
                self.flush()
            finally:
                self._conn.close()
                self._conn = None

    def flush(self):
        self._conn.commit()

    def _write(self, sql: str, params=()):
        """Run a write statement.

        If it fails while starting a new transaction (for example because
        another connection holds the write lock), roll that empty transaction
        back, so this connection does not keep an open transaction that
        hides other connections' commits. Earlier uncommitted writes are
        never discarded: once this connection has written, it holds the lock.
        """
        starting = not self._conn.in_transaction
        try:
            return self._conn.execute(sql, params)
        except sqlite3.Error:
            if starting and self._conn.in_transaction:
                self._conn.rollback()
            raise

    def shelve(self, shelve_name: str = None, mode="rw") -> "SqliteShelve":
        if "w" not in mode:
            assert shelve_name in map(lambda t: t[1], self.sqlite_schema())
        return SqliteShelve(self, table_name=shelve_name)

    def documents(self, shelve_name: str = None, mode="rw") -> "JsonShelve":
        """A shelve whose values are stored as JSON text and can be queried with find()."""
        if "w" not in mode:
            assert shelve_name in map(lambda t: t[1], self.sqlite_schema())
        return JsonShelve(self, table_name=shelve_name)

    def sqlite_schema(self):
        return self._conn.execute("SELECT * from sqlite_schema").fetchall()

    def table_list(self):
        """PRAGMA table_list is not always available. Use sqlite_schema instead for cross-platform"""
        return self._conn.execute("PRAGMA table_list").fetchall()

    def table_info(self, table_name):
        return self._conn.execute(f"PRAGMA table_info([{table_name}]);").fetchall()

from typing import Any, Iterator, Mapping, MutableMapping, Optional, Tuple, TypeVar

V = TypeVar('V')

class SqliteShelve(MutableMapping[str, V]):
    _default_table = "SHELVE"
    _data_type = "BLOB"

    def __init__(self, _conn_sh: "Connection", table_name: str = None):
        self.table_name = self._default_table if table_name is None else table_name
        self._conn = _conn_sh._conn
        self._conn_sh = _conn_sh
        self._conn_sh._write(
            f"CREATE TABLE IF NOT EXISTS {self.table_name} "
            f"(NAME TEXT PRIMARY KEY ON CONFLICT REPLACE, DATA {self._data_type})")

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._conn_sh.flush()

    def __getitem__(self, item: str) -> V:
        row = self._conn.execute(f"SELECT DATA FROM {self.table_name} WHERE NAME=?", [item]).fetchone()
        if row is None:
            raise KeyError(item)
        return self._decode(row[0])

    def __iter__(self):
        return self.keys()

    def _encode(self, value):
        return gzip.compress(pickle.dumps(value))

    def _decode(self, data):
        return self._decompress(data)

    @staticmethod
    def _decompress(blb):
        if blb[0:2] == b'\x1f\x8b':
            return pickle.loads(gzip.decompress(blb))
        return pickle.loads(bz2.decompress(blb))

    def __setitem__(self, key: str, value: V):
        self._conn_sh._write(f"INSERT INTO {self.table_name} (NAME, DATA) VALUES (?,?)",
                           [key, self._encode(value)])

    def __delitem__(self, key: str):
        starting = not self._conn.in_transaction
        if self._conn_sh._write(f"DELETE from {self.table_name} where NAME=(?)", [key]).rowcount == 0:
            if starting and self._conn.in_transaction:
                # Nothing was deleted: release the write lock this statement took
                # rather than holding it, empty, until the next flush()
                self._conn.rollback()
            raise KeyError(key)

    def __contains__(self, item: str):
        c, = self._conn.execute(f"SELECT COUNT(*) FROM {self.table_name} WHERE NAME=?", [item]).fetchone()
        return c == 1

    def __len__(self):
        c, = self._conn.execute(f"SELECT COUNT(*) FROM {self.table_name}").fetchone()
        return c

    def acquire(self, key: str, value: V) -> bool:
        """Insert key only if it is absent; True if this call inserted it.

        Commits immediately (along with any earlier unflushed writes on this
        connection), so other connections and processes see the claim at once.
        """
        acquired = self._conn_sh._write(
            f"INSERT INTO {self.table_name} (NAME, DATA) VALUES (?,?) ON CONFLICT DO NOTHING",
            [key, self._encode(value)]).rowcount == 1
        self._conn_sh.flush()
        return acquired

    def keys(self):
        return map(lambda x: x[0], self._conn.execute(f"SELECT NAME FROM {self.table_name}"))

    def values(self):
        return map(lambda x: self._decode(x[1]), self._conn.execute(f"SELECT NAME, DATA FROM {self.table_name}"))

    def items(self):
        return map(lambda x: (x[0], self._decode(x[1])),
                   self._conn.execute(f"SELECT NAME, DATA FROM {self.table_name}"))


_FIELD_PART = re.compile(r'^[^."\'\\]+$')
_SCALARS = (str, int, float, bool, type(None))


def _json_path(field: str) -> str:
    """Turn a dotted field name like "address.city" into a JSON path, $."address"."city"."""
    parts = field.split(".")
    if not field or not all(_FIELD_PART.match(p) for p in parts):
        raise ValueError(f"invalid field {field!r}: use dot-separated names without quotes ' \" or backslashes")
    return "$." + ".".join(f'"{p}"' for p in parts)


class JsonShelve(SqliteShelve[Any]):
    """A shelve whose values are stored as JSON text, so they can be queried by field.

    Values must be JSON-serializable: dict, list, str, int, float, bool or None.
    Dict keys become strings and tuples become lists, as with json.dumps.
    """
    _default_table = "DOCUMENTS"
    _data_type = "TEXT"

    def _encode(self, value):
        # allow_nan=False: NaN and Infinity are not valid JSON, and SQLite rejects them
        return json.dumps(value, separators=(",", ":"), allow_nan=False)

    def _decode(self, data):
        return json.loads(data)

    def find(self, where: Mapping[str, Any] = None, **fields) -> Iterator[Tuple[str, Any]]:
        """Yield (name, document) for each document whose fields equal the given values.

        Fields are dotted names: find(city="HK"), or find({"address.city": "HK"})
        for nested fields. Values must be str, int, float, bool or None; None
        matches a field that is present and null, not a missing field. All
        conditions must match.

        Runs in SQL when the connection has JSON functions (using any indexes
        from create_index), and otherwise loads and filters every document in Python.
        """
        criteria = dict(where or {}, **fields)
        paths = {}
        for field, value in criteria.items():
            if not isinstance(value, _SCALARS):
                raise TypeError(f"find() compares single values; got {type(value).__name__} for {field!r}")
            paths[field] = _json_path(field)
        if self._conn_sh.sql_json:
            return self._find_sql(criteria, paths)
        return self._find_python(criteria)

    def _find_sql(self, criteria, paths):
        conditions, params = [], []
        for field, value in criteria.items():
            # Paths are validated and inlined (not bound), so the expression
            # matches the one in create_index and SQLite can use the index.
            path = paths[field]
            if value is None:
                conditions.append(f"json_type(DATA, '{path}') = 'null'")
            else:
                conditions.append(f"json_extract(DATA, '{path}') = ?")
                params.append(value)
                if isinstance(value, str):
                    # json_extract returns objects and arrays as JSON text;
                    # don't let that text match a string value
                    conditions.append(f"json_type(DATA, '{path}') = 'text'")
        sql = f"SELECT NAME, DATA FROM {self.table_name}"
        if conditions:
            sql += " WHERE " + " AND ".join(conditions)
        return map(lambda x: (x[0], self._decode(x[1])), self._conn.execute(sql, params))

    def _find_python(self, criteria):
        missing = object()

        def lookup(doc, field):
            for part in field.split("."):
                if not isinstance(doc, dict) or part not in doc:
                    return missing
                doc = doc[part]
            return doc

        def matches(doc):
            for field, value in criteria.items():
                found = lookup(doc, field)
                if value is None:
                    if found is not None:
                        return False
                elif found is missing or isinstance(found, (dict, list)) or found is None:
                    return False
                elif isinstance(value, str) != isinstance(found, str) or found != value:
                    return False
            return True

        return ((name, doc) for name, doc in self.items() if matches(doc))

    def create_index(self, field: str) -> str:
        """Index a field so find() on it doesn't scan every document. Returns the index name.

        Needs SQLite's JSON functions. Without them this raises
        JsonUnavailableError instead of creating an index on a Python function,
        which would break writes from every connection that lacks it.
        Note that once a file has JSON indexes, writing to that table needs
        SQLite with JSON functions.
        """
        path = _json_path(field)
        if not self._conn_sh.sql_json:
            if self._conn_sh.sqlite_has_json():
                reason, fix = "this connection was opened with sql_json=False", "open it with sql_json=None"
            else:
                reason = f"SQLite {sqlite3.sqlite_version} in this Python has no JSON functions"
                fix = "use SQLite 3.38+ or a build with JSON1"
            raise JsonUnavailableError(
                f"Can't index {field!r}: {reason}. find() still works here by filtering in Python, "
                f"without an index. For indexes, {fix}.")
        name = f"{self.table_name}__{re.sub(r'[^0-9A-Za-z_]', '_', field)}"
        self._conn_sh._write(f'CREATE INDEX IF NOT EXISTS "{name}" ON {self.table_name}'
                             f"(json_extract(DATA, '{path}'))")
        return name
