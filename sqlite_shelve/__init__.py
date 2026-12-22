__version__ = "0.6.0"

import pickle
import bz2
import dataclasses
import gzip
import json
import logging
import re
import time
import zlib

import sqlite3


logger = logging.getLogger("sqlite_shelve")


class JsonUnavailableError(RuntimeError):
    """Raised when an operation needs SQLite's JSON functions and they are missing."""


class TableNotFoundError(AssertionError):
    """Raised when a shelf or table opened with mode="r" doesn't exist.

    It is an AssertionError because versions before 0.4.1 raised that.
    """


class DictionaryNotFoundError(RuntimeError):
    """Raised when a shelf value needs a compression dictionary that isn't in the file."""


# Where compression dictionaries are kept: (SEQ, ID, SHELF, CREATED, DATA)
_DICTIONARIES = "_shelve_dictionaries"
_DICTIONARY_SIZE = 32768 - 262  # the furthest back that zlib looks


def _sql_literal(value) -> str:
    """Write a value as an SQL literal, for showing queries to people (queries bind values)."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if value != value:
            return "NULL"  # SQLite stores NaN as NULL
        if value in (float("inf"), float("-inf")):
            return "9e999" if value > 0 else "-9e999"
        return repr(value)
    if isinstance(value, bytes):
        return "X'" + value.hex().upper() + "'"
    return "'" + str(value).replace("'", "''") + "'"


class Statement:
    """An SQL statement and, when it was explained, SQLite's plan for running it.

    plan is a list of steps such as "SEARCH points USING INDEX points__x (x>?)":
    SEARCH ... USING INDEX means an index is used, SCAN means every row is read.
    """

    def __init__(self, sql: str, plan: "Optional[list]" = None):
        self.sql, self.plan = sql, plan

    @property
    def uses_index(self) -> bool:
        """True if a step of the plan uses an index or looks rows up by id.

        An AUTOMATIC index doesn't count: SQLite builds it for one query, because a real one is missing.
        """
        return any(re.search(r"\bUSING\b(?! AUTOMATIC\b).*\b(INDEX|PRIMARY KEY)\b", step) for step in self.plan or [])

    def __str__(self):
        lines = [self.sql]
        for step in self.plan or []:
            lines.append("  " + step)
        return "\n".join(lines)

    def __repr__(self):
        return f"Statement({self.sql!r}, plan={self.plan!r})"

    def __eq__(self, other):
        if isinstance(other, str):
            return self.sql == other
        return isinstance(other, Statement) and (self.sql, self.plan) == (other.sql, other.plan)

    __hash__ = None


class Trace(list):
    """The statements a conn.trace() block ran, in order, as Statement objects."""

    @property
    def sql(self) -> list:
        """Just the SQL of each statement."""
        return [s.sql for s in self]

    def __str__(self):
        return "\n".join(str(s) for s in self)


class _Tracing:
    def __init__(self, conn: "Connection", explain: bool):
        self._conn, self._explain, self.trace = conn, explain, Trace()

    def __enter__(self) -> Trace:
        self._conn._tracers.append(self.trace)
        self._conn._update_trace_callback()
        return self.trace

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._conn._tracers.remove(self.trace)
        self._conn._update_trace_callback()
        if self._explain and self._conn._conn is not None:
            for statement in self.trace:
                statement.plan = self._conn._plan(statement.sql)


class Connection:
    def __init__(self, path_str=":memory:", mode="rw", timeout: float = 5.0, wal: bool = True,
                 sql_json: "Optional[bool]" = None, log_sql: bool = False):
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
        log_sql: log every statement this connection runs to the "sqlite_shelve"
            logger at DEBUG level. To see statements only for a while, use
            "with conn.trace():" instead. Logging statements slows small queries a little.
        """
        self._conn = None
        self._sql_json = sql_json
        self._log_sql = log_sql
        self._tracers = []
        self._dictionaries = {}
        if "w" not in mode:
            import pathlib
            uri_str = pathlib.Path(path_str).absolute().as_uri() + "?mode=ro"
            self._conn = sqlite3.Connection(uri_str, timeout=timeout, check_same_thread=False, uri=True)
        else:
            self._conn = sqlite3.Connection(path_str, timeout=timeout, check_same_thread=False)
            if wal and path_str != ":memory:":
                self._switch_to_wal(timeout)
        self._update_trace_callback()
        if sql_json is None:
            self._sql_json = self.sqlite_has_json()
        elif sql_json and not self.sqlite_has_json():
            raise JsonUnavailableError(
                f"sql_json=True, but SQLite {sqlite3.sqlite_version} in this Python has no JSON functions. "
                "Use SQLite 3.38+ (or a build with JSON1), or pass sql_json=None to filter in Python instead.")

    def _switch_to_wal(self, timeout: float):
        """Put the file in WAL mode, waiting up to timeout seconds for other writers.

        Switching from a rollback journal to WAL rewrites the file header, so it
        needs the write lock. SQLite asks for that lock while already holding a
        read lock, and in that case it reports SQLITE_BUSY at once instead of
        calling the busy handler (waiting could deadlock with another reader that
        wants to write). So the connection's timeout doesn't cover the switch, and
        several processes opening a new file together can fail here with
        "database is locked". Retry with a short backoff until timeout runs out.
        """
        deadline = time.monotonic() + timeout
        delay = 0.001
        while True:
            try:
                if self._conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal":
                    return  # already switched, by this or another connection
                self._conn.execute("PRAGMA journal_mode=WAL")
                return
            except sqlite3.OperationalError as e:
                if "database is locked" not in str(e) or time.monotonic() + delay > deadline:
                    raise
            time.sleep(delay)
            delay = min(delay * 2, 0.05)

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

    # --- seeing the SQL that runs ---------------------------------------------

    def trace(self, explain: bool = False) -> _Tracing:
        """Record every statement run on this connection inside a with block.

            with conn.trace() as statements:
                rows = list(t[t.x > 3])
            print(statements)

        Each statement is also logged to the "sqlite_shelve" logger at DEBUG level
        as it runs. With explain=True, SQLite's plan for each query is added when
        the block ends, to show which ones use an index.
        """
        return _Tracing(self, explain)

    def _update_trace_callback(self):
        if self._conn is not None:
            on = self._log_sql or bool(self._tracers)
            self._conn.set_trace_callback(self._on_statement if on else None)

    def _on_statement(self, sql: str):
        logger.debug("%s", sql.strip())
        for trace in self._tracers:
            trace.append(Statement(sql.strip()))

    def _plan(self, sql: str, params=()) -> "Optional[list]":
        """SQLite's plan for a statement, as indented steps; None if it has no plan."""
        if not re.match(r"\s*(SELECT|UPDATE|DELETE|INSERT|REPLACE|WITH)\b", sql, re.I):
            return None
        try:  # SQLite doesn't pass EXPLAIN statements to the trace callback, so traces skip this
            rows = self._conn.execute("EXPLAIN QUERY PLAN " + sql, params).fetchall()
        except sqlite3.Error:
            return None  # e.g. its table was dropped later in the block
        depth = {0: -1}
        steps = []
        for node, parent, _, detail in rows:
            depth[node] = depth.get(parent, -1) + 1
            steps.append("  " * depth[node] + detail)
        return steps

    def _write(self, sql: str, params=(), cursor=None):
        """Run a write statement, on the given cursor if there is one.

        If it fails while starting a new transaction (for example because
        another connection holds the write lock), roll that empty transaction
        back, so this connection does not keep an open transaction that
        hides other connections' commits. Earlier uncommitted writes are
        never discarded: once this connection has written, it holds the lock.
        """
        starting = not self._conn.in_transaction
        try:
            return (cursor or self._conn).execute(sql, params)
        except sqlite3.Error:
            if starting and self._conn.in_transaction:
                self._conn.rollback()
            raise

    def _write_many(self, sql: str, rows):
        """Run a write statement once for each row of values, taking rows as they come.

        If a row fails, or producing it does, the rows before it stay written, as
        with separate _write calls. If nothing was written, the transaction that
        executemany started is rolled back, for the reasons given in _write.
        """
        def in_transaction():
            for row in rows:
                if not self._conn.in_transaction:
                    # producing the row called flush(), and executemany starts a
                    # transaction only once: without one, each row is saved on its own
                    self._conn.execute("BEGIN")
                yield row

        starting, before = not self._conn.in_transaction, self._conn.total_changes
        try:
            self._conn.executemany(sql, in_transaction())
        finally:
            if starting and self._conn.in_transaction and self._conn.total_changes == before:
                self._conn.rollback()

    def _require_table(self, name: str, default: str, mode: str):
        """In a read-only mode, check the table exists, since it can't be created.

        A missing name means the default table. The dictionaries' own table is
        never opened as a store, because changing it could make values unreadable.
        """
        if isinstance(name, str) and name.lower() == _DICTIONARIES:
            raise ValueError(f"{name!r} is where compression dictionaries are kept; use another name")
        if "w" in mode:
            return
        name = default if name is None else name
        found = self._conn.execute(  # NOCASE: SQLite ignores case in table names
            "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ? COLLATE NOCASE", [name]).fetchone()
        if found is None:
            raise TableNotFoundError(f"no table {name!r} in this database, and mode={mode!r} can't create it")

    def _has_dictionaries(self) -> bool:
        return self._conn.execute(  # sqlite_schema needs SQLite 3.33
            "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?", [_DICTIONARIES]).fetchone() is not None

    def _dictionary(self, checksum: int) -> bytes:
        """The compression dictionary with this checksum, remembered once it has been read."""
        if checksum not in self._dictionaries:
            row = None
            if self._has_dictionaries():
                row = self._conn.execute(f"SELECT DATA FROM {_DICTIONARIES} WHERE ID = ?", [checksum]).fetchone()
            if row is None:
                raise DictionaryNotFoundError(
                    f"this value needs compression dictionary {checksum:08x}, which isn't in this file's "
                    f"{_DICTIONARIES} table. If the shelf was copied from another file, copy that table too.")
            self._dictionaries[checksum] = row[0]
        return self._dictionaries[checksum]

    def shelve(self, shelve_name: str = None, mode="rw", compresslevel: int = 6) -> "SqliteShelve":
        """A dict of pickled, compressed values.

        mode="r" opens an existing shelf read-only: a missing one raises
        TableNotFoundError, and writes raise sqlite3.OperationalError.
        documents() and table() take the same modes.

        compresslevel: how hard gzip works on values this shelf stores, from 1
            (fastest) to 9 (smallest). 0 doesn't compress, for data that is
            compressed already. It isn't saved: any shelf reads every level.
        """
        self._require_table(shelve_name, SqliteShelve._default_table, mode)
        return SqliteShelve(self, table_name=shelve_name, mode=mode, compresslevel=compresslevel)

    def documents(self, shelve_name: str = None, mode="rw") -> "JsonShelve":
        """A shelve whose values are stored as JSON text and can be queried with find()."""
        self._require_table(shelve_name, JsonShelve._default_table, mode)
        return JsonShelve(self, table_name=shelve_name, mode=mode)

    def table(self, table_name: str = None, mode="rw") -> "Table":
        """A table of rows with columns, queried with expressions: t[(t.x > t.y) & (t.x > 3)].

        Columns are added the first time a row has a new key; no schema is needed.
        """
        self._require_table(table_name, Table._default_table, mode)
        return Table(self, table_name=table_name, mode=mode)

    def sqlite_schema(self):
        return self._conn.execute("SELECT * from sqlite_schema").fetchall()

    def table_list(self):
        """PRAGMA table_list is not always available. Use sqlite_schema instead for cross-platform"""
        return self._conn.execute("PRAGMA table_list").fetchall()

    def table_info(self, table_name):
        return self._conn.execute(f"PRAGMA table_info({_quote(table_name)})").fetchall()

from typing import Any, Iterator, Mapping, MutableMapping, Optional, Tuple, TypeVar, Union

V = TypeVar('V')

class _Store:
    """What shelves and tables share: every write calls _check_writable first."""
    _conn_sh: "Connection"
    _mode: str
    table_name: str

    def _check_writable(self):
        if "w" not in self._mode:
            raise sqlite3.OperationalError(
                f"attempt to write to {self.table_name!r}, which was opened read-only with mode={self._mode!r}")

    def _write(self, sql: str, params=(), cursor=None):
        self._check_writable()
        return self._conn_sh._write(sql, params, cursor)


def _dictionary_checksum(blb: bytes) -> Optional[int]:
    """The checksum of the dictionary a stored value was compressed with; None if it used none.

    zlib's own format has this: a flag in the second byte says that a
    dictionary was used, and its checksum follows (RFC 1950).
    """
    if blb[0:1] == b'\x78' and len(blb) >= 6 and blb[1] & 0x20:
        return int.from_bytes(blb[2:6], "big")
    return None


def _with_dictionary(data: bytes, start) -> bytes:
    """Compress with a copy of a compressor that has a dictionary loaded; loading one is slow."""
    c = start.copy()
    return c.compress(data) + c.flush()


class SqliteShelve(_Store, MutableMapping[str, V]):
    _default_table = "SHELVE"
    _data_type = "BLOB"
    _dictionary: Optional[int] = None  # the checksum of the dictionary for new values
    _compressor: Any = None  # a compressor with that dictionary loaded, copied for each value

    def __init__(self, _conn_sh: "Connection", table_name: str = None, mode: str = "rw", compresslevel: int = 6):
        if not isinstance(compresslevel, int) or not 0 <= compresslevel <= 9:
            raise ValueError(f"compresslevel must be a whole number from 0 to 9, not {compresslevel!r}")
        self._mode = mode
        self._compresslevel = compresslevel
        self.table_name = self._default_table if table_name is None else table_name
        self._sql_name = _quote(self.table_name)
        self._conn = _conn_sh._conn
        self._conn_sh = _conn_sh
        if "w" in mode:
            self._write(
                f"CREATE TABLE IF NOT EXISTS {self._sql_name} "
                f"(NAME TEXT PRIMARY KEY ON CONFLICT REPLACE, DATA {self._data_type})")
            self._load_dictionary()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._conn_sh.flush()

    def __getitem__(self, item: str) -> V:
        row = self._conn.execute(f"SELECT DATA FROM {self._sql_name} WHERE NAME=?", [item]).fetchone()
        if row is None:
            raise KeyError(item)
        return self._decode(row[0])

    @property
    def key(self) -> "Expr":
        """This shelf's keys, for joining a table to it: hits.join(pages, hits.url == pages.key)."""
        return _Key(self)

    def __iter__(self):
        return self.keys()

    def _encode(self, value):
        return self._compress(pickle.dumps(value))

    def _compress(self, data: bytes) -> bytes:
        if self._compressor is None:
            return gzip.compress(data, self._compresslevel)
        return _with_dictionary(data, self._compressor)

    def _decode(self, data):
        return pickle.loads(self._decompress(data))

    def _decompress(self, blb) -> bytes:
        """The pickled bytes of a stored value. The first bytes say how it was compressed."""
        if blb[0:2] == b'\x1f\x8b':
            return gzip.decompress(blb)
        checksum = _dictionary_checksum(blb)
        if checksum is None:
            return bz2.decompress(blb)
        unzip = zlib.decompressobj(zdict=self._conn_sh._dictionary(checksum))
        data = unzip.decompress(blb) + unzip.flush()
        if not unzip.eof:
            raise EOFError("a stored value ends too early: the file may be damaged")
        return data

    def _load_dictionary(self):
        """Compress new values with this shelf's newest dictionary, if it has one."""
        if self._data_type != "BLOB" or self._compresslevel == 0 or not self._conn_sh._has_dictionaries():
            return
        row = self._conn.execute(  # NOCASE: SQLite ignores case in table names
            f"SELECT ID, DATA FROM {_DICTIONARIES} WHERE SHELF = ? COLLATE NOCASE ORDER BY SEQ DESC LIMIT 1",
            [self.table_name]).fetchone()
        if row is not None and row[0] != self._dictionary:
            self._dictionary = row[0]
            self._compressor = zlib.compressobj(self._compresslevel, zdict=row[1])

    def _check_compresses(self, method: str):
        self._check_writable()
        if self._compresslevel == 0:
            raise ValueError(f"{method}() needs a shelf that compresses, and this one has compresslevel=0")

    def build_dictionary(self) -> float:
        """Make small, similar values take less space, by sharing what they have in common.

        Picks up to 200 stored values at random, saves up to 32 KB of their
        content in the file as a dictionary, and compresses new values with it
        from now on, here and in every shelf opened later under this name. Use
        recompress() to rewrite the values already stored.

        Returns the share of space it saves compared with gzip, such as 0.52,
        measured on sampled values that were left out of the dictionary. If it
        would save less than 5%, or there are fewer than 20 values, nothing
        changes and the result is 0.0. Calling it again adds a dictionary only
        if that makes values at least 5% smaller than the current one does.

        Saves at once, along with any earlier unflushed writes on this
        connection. sqlite-store 0.6.0 and earlier can't read the new values.
        """
        self._check_compresses("build_dictionary")
        self._load_dictionary()
        ids = [r[0] for r in self._conn.execute(  # the inner query reads only the index on names
            f"SELECT rowid FROM {self._sql_name} ORDER BY random() LIMIT 200")]
        if len(ids) < 20:
            return 0.0

        def stored(rowids):
            for rowid in rowids:
                row = self._conn.execute(f"SELECT DATA FROM {self._sql_name} WHERE rowid = ?", [rowid]).fetchone()
                if row is not None:  # another process may have deleted it since
                    yield self._decompress(row[0])

        split = len(ids) * 3 // 4
        starts = [data[:8192] for data in stored(ids[:split])]
        candidates = []
        for length in (2048, 8192):  # how much of each value to use; neither is always best
            zdict = b"".join(start[:length] for start in starts)[:_DICTIONARY_SIZE]
            candidates.append((zdict, zlib.compressobj(self._compresslevel, zdict=zdict)))
        plain = current = tested = 0
        sizes = [0, 0]
        for data in stored(ids[split:]):
            plain += len(gzip.compress(data, self._compresslevel))
            if self._compressor is not None:
                current += len(self._compress(data))
            for i, (_, start) in enumerate(candidates):
                sizes[i] += len(_with_dictionary(data, start))
            tested += len(data)
            if tested > 16_000_000:
                break  # enough to tell, and larger values would take long
        if not plain:
            return 0.0
        size = min(sizes)
        if size > 0.95 * (current or plain):
            return 1 - current / plain if current else 0.0
        self._save_dictionary(candidates[sizes.index(size)][0])
        return 1 - size / plain

    def recompress(self) -> int:
        """Rewrite the stored values in this shelf's current compression, where that is smaller.

        That means its newest dictionary, or gzip at this shelf's compresslevel
        if it has none. Returns how many bytes smaller the values are now. The
        file itself shrinks only after an SQLite VACUUM; until then, new writes
        reuse the space.

        Saves as it goes, along with any earlier unflushed writes on this
        connection, and lets other connections write in between. If it's
        interrupted, call it again: values already done are skipped quickly.
        """
        self._check_compresses("recompress")
        self._load_dictionary()
        conn, name = self._conn, self._sql_name
        self._conn_sh.flush()
        last, saved = 0, 0
        end, = conn.execute(f"SELECT MAX(rowid) FROM {name}").fetchone()
        while end is not None and last < end:
            # Read and rewrite under one write lock, so another process's update can't be undone
            conn.execute("BEGIN IMMEDIATE")
            try:
                stop = time.monotonic() + 0.05
                while last < end and time.monotonic() < stop:
                    row = conn.execute(f"SELECT rowid, substr(DATA, 1, 6) FROM {name} "
                                       "WHERE rowid > ? ORDER BY rowid LIMIT 1", [last]).fetchone()
                    if row is None:
                        last = end
                        break
                    last = row[0]
                    if self._dictionary is not None and _dictionary_checksum(row[1]) == self._dictionary:
                        continue
                    old, = conn.execute(f"SELECT DATA FROM {name} WHERE rowid = ?", [last]).fetchone()
                    new = self._compress(self._decompress(old))
                    if len(new) < len(old):
                        conn.execute(f"UPDATE {name} SET DATA = ? WHERE rowid = ?", [new, last])
                        saved += len(old) - len(new)
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
            time.sleep(0.01)  # SQLite has no queue for the lock, so give waiting writers a chance
        return saved

    def _save_dictionary(self, zdict: bytes):
        """Add a dictionary to the file and commit, so it is there before any value needs it."""
        conn = self._conn
        self._conn_sh.flush()
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(f"CREATE TABLE IF NOT EXISTS {_DICTIONARIES} (SEQ INTEGER PRIMARY KEY, ID INTEGER NOT NULL, "
                         "SHELF TEXT NOT NULL, CREATED TEXT DEFAULT CURRENT_TIMESTAMP, DATA BLOB NOT NULL)")
            while conn.execute(f"SELECT 1 FROM {_DICTIONARIES} WHERE ID = ? AND DATA != ?",
                               [zlib.adler32(zdict), zdict]).fetchone():
                zdict = zdict[1:]  # another dictionary has this checksum, and values are told apart by it
            conn.execute(f"INSERT INTO {_DICTIONARIES} (ID, SHELF, DATA) VALUES (?,?,?)",
                         [zlib.adler32(zdict), self.table_name, zdict])
            conn.commit()
        except BaseException:
            if conn.in_transaction:
                conn.rollback()
            raise
        self._load_dictionary()

    def __setitem__(self, key: str, value: V):
        self._write(f"INSERT INTO {self._sql_name} (NAME, DATA) VALUES (?,?)",
                           [key, self._encode(value)])

    def update(self, other=(), /, **more) -> None:
        """Store every pair from a mapping, an iterable of pairs, or keyword arguments.

        Faster than storing them one by one. If a value can't be stored, the
        ones before it stay stored.
        """
        def rows():
            if isinstance(other, Mapping) or hasattr(other, "keys"):
                pairs = ((key, other[key]) for key in other.keys())
            else:
                pairs = other
            for source in (pairs, more.items()):
                for key, value in source:
                    self._check_writable()
                    yield key, self._encode(value)

        self._conn_sh._write_many(f"INSERT INTO {self._sql_name} (NAME, DATA) VALUES (?,?)", rows())

    def _delete(self, where: str = "", params=()) -> int:
        """Delete the matching values, or all of them; returns how many were deleted."""
        starting = not self._conn.in_transaction
        deleted = self._write(f"DELETE FROM {self._sql_name}{where}", params).rowcount
        if deleted == 0 and starting and self._conn.in_transaction:
            # Nothing was deleted: release the write lock this statement took
            # rather than holding it, empty, until the next flush()
            self._conn.rollback()
        return deleted

    def __delitem__(self, key: str):
        if self._delete(" WHERE NAME=?", [key]) == 0:
            raise KeyError(key)

    def clear(self) -> None:
        """Delete every value, in one statement. Like other writes, it's saved by the next flush()."""
        self._delete()

    def __contains__(self, item: str):
        c, = self._conn.execute(f"SELECT COUNT(*) FROM {self._sql_name} WHERE NAME=?", [item]).fetchone()
        return c == 1

    def __len__(self):
        c, = self._conn.execute(f"SELECT COUNT(*) FROM {self._sql_name}").fetchone()
        return c

    def acquire(self, key: str, value: V) -> bool:
        """Insert key only if it is absent; True if this call inserted it.

        Commits immediately (along with any earlier unflushed writes on this
        connection), so other connections and processes see the claim at once.
        """
        acquired = self._write(
            f"INSERT INTO {self._sql_name} (NAME, DATA) VALUES (?,?) ON CONFLICT DO NOTHING",
            [key, self._encode(value)]).rowcount == 1
        self._conn_sh.flush()
        return acquired

    def keys(self):
        return map(lambda x: x[0], self._conn.execute(f"SELECT NAME FROM {self._sql_name}"))

    def values(self):
        return map(lambda x: self._decode(x[1]), self._conn.execute(f"SELECT NAME, DATA FROM {self._sql_name}"))

    def items(self):
        return map(lambda x: (x[0], self._decode(x[1])),
                   self._conn.execute(f"SELECT NAME, DATA FROM {self._sql_name}"))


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

    def build_dictionary(self) -> float:
        """Not available: documents aren't compressed, so that SQLite can query them."""
        raise TypeError("documents aren't compressed, so they can't use a compression dictionary")

    def recompress(self) -> int:
        """Not available: documents aren't compressed, so that SQLite can query them."""
        raise TypeError("documents aren't compressed, so there is nothing to recompress")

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

    def field(self, name: str) -> "Expr":
        """A field of these documents, dotted if nested, for joining a table to it.

        logins.join(people, logins.email == people.field("email")). Uses the index
        from create_index(name). Needs SQLite's JSON functions, and otherwise
        raises JsonUnavailableError; joining on .key works without them.
        """
        path = _json_path(name)
        if not self._conn_sh.sql_json:
            raise JsonUnavailableError(
                f"Can't join on the field {name!r} without SQLite's JSON functions, which this connection "
                "doesn't have or was told not to use (sql_json=False). Join on .key instead, or use find().")
        return _Field(self, path)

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
        sql = f"SELECT NAME, DATA FROM {self._sql_name}"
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
        self._write(f"CREATE INDEX IF NOT EXISTS {_quote(name)} ON {self._sql_name}"
                             f"(json_extract(DATA, '{path}'))")
        return name


# --- tables -------------------------------------------------------------------

_SQL_VALUES = (int, float, str, bytes, bool, type(None))


def _quote(name: str) -> str:
    """Quote an SQL identifier, so any column or table name is safe."""
    if not isinstance(name, str) or not name:
        raise ValueError(f"column and table names must be non-empty strings, not {name!r}")
    return '"' + name.replace('"', '""') + '"'


def _check_value(value, what="value"):
    if not isinstance(value, _SQL_VALUES):
        raise TypeError(f"table {what}s must be int, float, str, bytes, bool or None, not "
                        f"{type(value).__name__}; store other objects in a shelve")
    return value


class Expr:
    """A query expression over table columns, built with Python operators and compiled to SQL.

    Combine conditions with & (and), | (or) and ~ (not), with each comparison in
    parentheses, as in NumPy and pandas: t[(t.x > t.y) & (t.x > 3)].
    """
    __hash__ = None

    def _compile(self, columns, inline=False) -> Tuple[str, list]:
        """SQL for this expression and its bound values; with inline, values are written into the SQL.

        columns is the set of columns in the table, or a _JoinScope in a join.
        """
        raise NotImplementedError

    def _leaves(self) -> Iterator[Any]:
        """The columns in this expression."""
        return iter(())

    def __bool__(self):
        raise TypeError(
            "A table query has no True/False value in Python, so 'and', 'or', 'not' and chained "
            "comparisons don't work. Combine conditions with & | ~ and put each comparison in "
            "parentheses, e.g. t[(t.x > t.y) & (t.x > 3)].")

    # comparisons; == None and != None become IS NULL / IS NOT NULL
    def __eq__(self, other):
        return _Op("({} IS NULL)", self) if other is None else _match(_Op("({} = {})", self, other))

    def __ne__(self, other):
        return _Op("({} IS NOT NULL)", self) if other is None else _Op("({} != {})", self, other)

    def __lt__(self, other): return _Op("({} < {})", self, other)
    def __le__(self, other): return _Op("({} <= {})", self, other)
    def __gt__(self, other): return _Op("({} > {})", self, other)
    def __ge__(self, other): return _Op("({} >= {})", self, other)

    # logic
    def __and__(self, other): return _Op("({} AND {})", self, other)
    def __rand__(self, other): return _Op("({} AND {})", other, self)
    def __or__(self, other): return _Op("({} OR {})", self, other)
    def __ror__(self, other): return _Op("({} OR {})", other, self)
    def __invert__(self): return _Op("(NOT {})", self)

    # arithmetic; / is true division, as in Python (SQLite's / truncates integers)
    def __add__(self, other): return _Op("({} + {})", self, other)
    def __radd__(self, other): return _Op("({} + {})", other, self)
    def __sub__(self, other): return _Op("({} - {})", self, other)
    def __rsub__(self, other): return _Op("({} - {})", other, self)
    def __mul__(self, other): return _Op("({} * {})", self, other)
    def __rmul__(self, other): return _Op("({} * {})", other, self)
    def __truediv__(self, other): return _Op("(CAST({} AS REAL) / {})", self, other)
    def __rtruediv__(self, other): return _Op("(CAST({} AS REAL) / {})", other, self)
    def __neg__(self): return _Op("(- {})", self)

    def isin(self, values) -> "Expr":
        """True where the value is one of values."""
        values = list(values)
        if not values:
            return _Op("(0)")
        return _match(_Op("({} IN (" + ", ".join("{}" for _ in values) + "))", self, *values))

    def between(self, low, high) -> "Expr":
        """True where low <= value <= high."""
        return _Op("({} BETWEEN {} AND {})", self, low, high)

    def isnull(self) -> "Expr":
        """True where the value is None, including rows that never set the column."""
        return _Op("({} IS NULL)", self)

    def notnull(self) -> "Expr":
        return _Op("({} IS NOT NULL)", self)


class _Col(Expr):
    def __init__(self, name: str, store: Optional["Table"] = None):
        _quote(name)
        self.name = name
        self.store = store  # only joins use it: a query on one table reads every column from that table

    def _leaves(self):
        yield self

    def _compile(self, columns, inline=False):
        if isinstance(columns, _JoinScope):
            alias, columns = columns[self.store]
            return (f"{alias}.{_quote(self.name)}" if self.name in columns else "NULL"), []
        # a column no row has set yet reads as NULL, like a missing value
        return (_quote(self.name) if self.name in columns else "NULL"), []

    def __repr__(self):
        return f"Column({self.name!r})"


class _Op(Expr):
    def __init__(self, template: str, *operands):
        self.template, self.operands = template, operands
        for o in operands:
            if not isinstance(o, Expr):
                _check_value(o, "query value")

    def _leaves(self):
        for o in self.operands:
            if isinstance(o, Expr):
                yield from o._leaves()

    def _compile(self, columns, inline=False):
        parts, params = [], []
        for o in self.operands:
            if isinstance(o, Expr):
                sql, p = o._compile(columns, inline)
                parts.append(sql)
                params.extend(p)
            elif inline:
                parts.append(_sql_literal(o))
            else:
                parts.append("?")
                params.append(o)
        return self.template.format(*parts), params


class _Key(Expr):
    """A shelf's or document's key, in a join."""

    def __init__(self, store: SqliteShelve):
        self.store = store

    def _leaves(self):
        yield self

    def _alias(self, columns) -> str:
        if not isinstance(columns, _JoinScope):
            raise TypeError(f".key and .field() of {self.store.table_name!r} only work in a join with that shelf")
        return columns[self.store][0]

    def _compile(self, columns, inline=False):
        return f"{self._alias(columns)}.NAME", []


class _Field(_Key):
    """A field of a JSON document, in a join."""
    _sql = "json_extract({}.DATA, '{}')"  # as in create_index, so SQLite can use that index

    def __init__(self, store: SqliteShelve, path: str):
        self.store, self.path = store, path

    def _compile(self, columns, inline=False):
        return self._sql.format(self._alias(columns), self.path), []


class _IsScalar(_Field):
    """True where a field holds a single value, not an object or array."""
    _sql = "(json_type({}.DATA, '{}') NOT IN ('object', 'array'))"


def _match(op: _Op) -> Expr:
    """An equality test, made false for objects and arrays: SQLite reads them as JSON text, which could equal a string."""
    result: Expr = op
    for o in op.operands:
        if isinstance(o, _Field):
            result = result & _IsScalar(o.store, o.path)
    return result


def _matches_id_to_key(expr) -> bool:
    """Whether expr compares a table's id with a shelf's key, which SQLite would do as numbers: 2 = '02'."""
    if not isinstance(expr, _Op):
        return False
    is_id = any(isinstance(o, _Col) and o.name.lower() == "id" for o in expr.operands)
    is_key = any(type(o) is _Key for o in expr.operands)
    return (is_id and is_key) or any(_matches_id_to_key(o) for o in expr.operands)


class _InSelection(Expr):
    """True for the rows of a selection. Lets a selection with a limit be filtered, counted or updated."""

    def __init__(self, selection: "Selection"):
        self.selection = selection

    def _compile(self, columns, inline=False):
        sql, params, _ = self.selection[["id"]]._select(inline)
        return f'("id" IN ({sql}))', params


def _column(column) -> Expr:
    """A column name or expression, as an expression."""
    if isinstance(column, str):
        return _Col(column)
    if not isinstance(column, Expr):
        raise TypeError(f"pass a column name or an expression such as t.x + t.y, not {column!r}")
    return column


def _as_mapping(row) -> Mapping:
    """A row as a mapping: dicts as they are, dataclass objects and namedtuples by their fields."""
    if isinstance(row, Mapping):
        return row
    if dataclasses.is_dataclass(row) and not isinstance(row, type):
        return {f.name: getattr(row, f.name) for f in dataclasses.fields(row)}
    if isinstance(row, tuple) and hasattr(row, "_fields"):
        return dict(zip(row._fields, row))
    raise TypeError(f"a row must be a dict, a dataclass object or a namedtuple, not {row!r}")


class Table(_Store):
    """Rows of named columns in one SQLite table, with NumPy-style queries.

    t.append(x=5, y=2); t[(t.x > t.y) & (t.x > 3)]
    Each row has an integer "id". New keys become new columns. Values must be
    int, float, str, bytes, bool (stored as 1/0) or None.
    """
    _default_table = "ROWS"

    def __init__(self, _conn_sh: "Connection", table_name: str = None, mode: str = "rw"):
        self._mode = mode
        self.table_name = self._default_table if table_name is None else table_name
        self._sql_name = _quote(self.table_name)
        self._conn_sh = _conn_sh
        self._conn = _conn_sh._conn
        if "w" in mode:
            self._write(f'CREATE TABLE IF NOT EXISTS {self._sql_name} ("id" INTEGER PRIMARY KEY)')

    # columns
    @property
    def columns(self) -> list:
        """The names of the columns rows have set, in the order they were added (without "id")."""
        return [r[1] for r in self._conn.execute(f"PRAGMA table_info({self._sql_name})") if r[1] != "id"]

    def _all_columns(self) -> set:
        return set(self.columns) | {"id"}

    def _add_columns(self, names) -> set:
        """Add the columns that don't exist yet; return every column, with "id"."""
        existing = self._all_columns()
        for name in names:
            if name not in existing:
                self._write(f"ALTER TABLE {self._sql_name} ADD COLUMN {_quote(name)}")
                existing.add(name)
        return existing

    def __getattr__(self, name: str) -> Expr:
        if name.startswith("_"):
            raise AttributeError(name)
        return _Col(name, self)

    def __setattr__(self, name: str, value):
        # without this, t.x = 1 would change no rows and hide the column x
        if name.startswith("_") or name == "table_name" or hasattr(type(self), name):
            return super().__setattr__(name, value)
        raise AttributeError(
            f"t.{name} = ... doesn't say which rows to change. Use t[condition].{name} = value, "
            f"or t[row_id] = {{{name!r}: value}} for one row")

    # writing
    def _check_row(self, row: Mapping):
        if "id" in row:
            raise ValueError('"id" is set by the table; leave it out of the row')
        for key, value in row.items():
            _quote(key)
            _check_value(value)

    def append(self, row=None, /, **columns) -> int:
        """Add a row and return its id: t.append(x=5, y=2), or t.append(row).

        row is a dict, a dataclass object or a namedtuple. Given both, keywords
        add to the row and win over it. Names not seen before become new columns.
        """
        if row is None:
            if not columns:
                raise TypeError("append() needs a row, such as t.append(x=5); t.append({}) adds an empty one")
            row = columns
        elif columns:
            row = {**_as_mapping(row), **columns}
        return self.extend([row])[0]

    def extend(self, rows) -> list:
        """Add several rows; return their ids. Faster than calling append for each.

        Each row is a dict, a dataclass object or a namedtuple.
        If a row can't be added, the ones before it stay added.
        """
        ids = []
        columns: set = set()
        keys, sql = None, ""
        cursor = self._conn.cursor()
        for row in rows:
            if type(row) is not dict:
                row = _as_mapping(row)
            self._check_row(row)
            if tuple(row) != keys:  # rows with the same keys share one INSERT
                keys = tuple(row)
                if not columns.issuperset(keys):  # look columns up only for new keys, not for each row
                    columns = self._add_columns(keys)
                sql = self._insert_sql(keys)
            ids.append(self._write(sql, list(row.values()), cursor).lastrowid)
        return ids

    def _insert_sql(self, keys) -> str:
        if not keys:
            return f"INSERT INTO {self._sql_name} DEFAULT VALUES"
        names = ", ".join(_quote(k) for k in keys)
        return f"INSERT INTO {self._sql_name} ({names}) VALUES ({', '.join('?' for _ in keys)})"

    # reading
    def _where(self, condition: Optional[Expr], existing: set, inline=False):
        if condition is None:
            return "", []
        sql, params = condition._compile(existing, inline)
        return f" WHERE {sql}", params

    def __getitem__(self, key):
        """t["x"]: a column. t[condition]: the matching rows. t[5]: the row with id 5."""
        if isinstance(key, str):
            return _Col(key, self)
        if isinstance(key, Expr):
            return Selection(self, key)
        if isinstance(key, int) and not isinstance(key, bool):
            for row in Selection(self, _Col("id") == key):
                return row
            raise KeyError(key)
        raise TypeError("index a table with a column name, a condition such as t.x > 3, or a row id")

    def __setitem__(self, key, values: Mapping):
        """t[condition] = {"col": value}: update the matching rows. t[5] = {...}: update row 5."""
        if isinstance(key, int) and not isinstance(key, bool):
            if not Selection(self, _Col("id") == key).update(values):
                raise KeyError(key)
        elif isinstance(key, Expr):
            Selection(self, key).update(values)
        else:
            raise TypeError("assign to t[condition] or t[row_id]")

    def __delitem__(self, key):
        """del t[condition]: delete the matching rows. del t[5]: delete row 5."""
        if isinstance(key, int) and not isinstance(key, bool):
            if not Selection(self, _Col("id") == key).delete():
                raise KeyError(key)
        elif isinstance(key, Expr):
            Selection(self, key).delete()
        else:
            raise TypeError("delete t[condition] or t[row_id]")

    def __iter__(self):
        return iter(Selection(self, None))

    def __len__(self):
        return len(Selection(self, None))

    def order_by(self, *columns, desc: bool = False) -> "Selection":
        """Every row, sorted by one or more columns or expressions. See Selection.order_by."""
        return Selection(self, None).order_by(*columns, desc=desc)

    def limit(self, count: int) -> "Selection":
        """The first count rows. See Selection.limit."""
        return Selection(self, None).limit(count)

    def join(self, other: Union["Table", SqliteShelve], on: Expr, how: str = "inner") -> "Join":
        """Match these rows with rows of another table: orders.join(users, orders.user == users.uid).

        other can also be a shelf or documents: hits.join(pages, hits.url == pages.key), or
        logins.join(people, logins.email == people.field("email")).

        Gives pairs of rows; for a shelf or documents, the second item is the stored value. how="left" also keeps rows with no match, paired with None.
        To join a table to itself, open it twice. See Join.
        """
        return Join([self], [], None).join(other, on, how)

    def max(self, column):
        """The largest value of a column, or of an expression such as t.x + t.y. See Selection.max."""
        return Selection(self, None).max(column)

    def min(self, column):
        """The smallest value of a column or expression. See Selection.min."""
        return Selection(self, None).min(column)

    def sum(self, column):
        """The total of a column or expression. See Selection.sum."""
        return Selection(self, None).sum(column)

    def mean(self, column):
        """The average of a column or expression. See Selection.mean."""
        return Selection(self, None).mean(column)

    def create_index(self, *columns: str) -> str:
        """Index one or more columns, so queries on them don't scan every row. Returns the index name."""
        self._add_columns(columns)
        name = f"{self.table_name}__" + "__".join(re.sub(r"[^0-9A-Za-z_]", "_", c) for c in columns)
        cols = ", ".join(_quote(c) for c in columns)
        self._write(f"CREATE INDEX IF NOT EXISTS {_quote(name)} ON {self._sql_name} ({cols})")
        return name

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self._conn_sh.flush()


class Selection:
    """The rows of a table that match a condition. Nothing runs until you use it.

    sel.checked = True sets that column on every matching row, at once.
    """

    def __init__(self, table: Table, condition: Optional[Expr], columns: Optional[list] = None,
                 order: Tuple[Expr, ...] = (), desc: bool = False, limit: Optional[int] = None):
        self._table, self._condition, self._columns = table, condition, columns
        self._order, self._desc, self._limit = order, desc, limit

    def _filter(self) -> Optional[Expr]:
        """The condition its rows match. With a limit, that is being one of the limited rows."""
        return self._condition if self._limit is None else _InSelection(self)

    def __setattr__(self, name: str, value):
        """sel.x = value: set the column x on every matching row, like sel.update({"x": value})."""
        if name.startswith("_"):
            super().__setattr__(name, value)
        elif hasattr(type(self), name):
            raise AttributeError(f"{name!r} is part of Selection, so it can't be set as a column this way. "
                                 f"Use .update({{{name!r}: value}})")
        else:
            self.update({name: value})

    def __getitem__(self, key):
        """sel[condition]: narrow further. sel[["x", "y"]]: only those columns."""
        if isinstance(key, Expr):
            current = self._filter()
            return Selection(self._table, key if current is None else (current & key),
                             self._columns, self._order, self._desc)
        if isinstance(key, (list, tuple)) and all(isinstance(k, str) for k in key):
            return Selection(self._table, self._condition, list(key), self._order, self._desc, self._limit)
        raise TypeError("index a selection with a condition or a list of column names")

    def order_by(self, *columns, desc: bool = False) -> "Selection":
        """These rows sorted by one or more columns or expressions, instead of by id.

        desc=True sorts from largest to smallest. Rows that tie are in id order,
        or reversed with desc. Missing values count as smallest. After limit(),
        this sorts the limited rows.
        """
        if not columns:
            raise TypeError("order_by() needs a column, such as order_by(t.x)")
        return Selection(self._table, self._filter(), self._columns, tuple(_column(c) for c in columns), bool(desc))

    def limit(self, count: int) -> "Selection":
        """The first count of these rows. Filtering, updating or deleting the result affects only those."""
        if not isinstance(count, int) or isinstance(count, bool) or count < 0:
            raise ValueError(f"limit() needs a whole number that isn't negative, not {count!r}")
        if self._limit is not None:
            count = min(count, self._limit)
        return Selection(self._table, self._condition, self._columns, self._order, self._desc, count)

    def _select(self, inline=False):
        """The SELECT for these rows, its values, and the names of the columns it returns."""
        t = self._table
        columns = t.columns
        existing = set(columns) | {"id"}
        names = ["id"] + columns if self._columns is None else list(self._columns)
        select = ", ".join(_quote(n) if n in existing else "NULL" for n in names)
        where, params = t._where(self._condition, existing, inline)
        terms = []
        for column in (*self._order, _Col("id")):  # id settles ties; in the same direction, so an index still helps
            sql, p = column._compile(existing, inline)
            terms.append(sql + " DESC" if self._desc else sql)
            params = params + p
        limit = "" if self._limit is None else f" LIMIT {self._limit}"
        return f"SELECT {select} FROM {t._sql_name}{where} ORDER BY {', '.join(terms)}{limit}", params, names

    @property
    def sql(self) -> str:
        """The SELECT that iterating runs, with its values written in. Nothing is run."""
        return self._select(inline=True)[0]

    def explain(self) -> Statement:
        """The SELECT that iterating runs and SQLite's plan for it, without running it.

        print(sel.explain()) shows whether an index is used: "SEARCH ... USING INDEX"
        reads only matching rows, "SCAN" reads every row. len(sel) uses the same WHERE.
        """
        sql, params, _ = self._select()
        return Statement(self._select(inline=True)[0], self._table._conn_sh._plan(sql, params))

    def __iter__(self) -> Iterator[dict]:
        sql, params, names = self._select()
        cursor = self._table._conn.execute(sql, params)
        return (dict(zip(names, row)) for row in cursor)

    def __len__(self):
        t = self._table
        where, params = t._where(self._filter(), t._all_columns())
        return t._conn.execute(f"SELECT COUNT(*) FROM {t._sql_name}{where}", params).fetchone()[0]

    def __repr__(self):
        return f"<Selection of {len(self)} rows from {self._table.table_name!r}>"

    # aggregates: one SQL query each, which uses an index when SQLite can
    def _aggregate(self, template: str, column):
        t = self._table
        existing = t._all_columns()
        value_sql, value_params = _column(column)._compile(existing)
        where, params = t._where(self._filter(), existing)
        sql = f"SELECT {template.format(value_sql)} FROM {t._sql_name}{where}"
        return t._conn.execute(sql, value_params + params).fetchone()[0]

    def max(self, column):
        """The largest value of a column (a name, or an expression such as t.x + t.y) in these rows.

        Missing values are skipped; None if no row has a value. Runs SELECT MAX(...),
        which reads one index entry when the column is indexed.
        """
        return self._aggregate("MAX({})", column)

    def min(self, column):
        """The smallest value of a column or expression in these rows; None if no row has a value."""
        return self._aggregate("MIN({})", column)

    def sum(self, column):
        """The total of a column or expression in these rows, skipping missing values; 0 if none."""
        return self._aggregate("COALESCE(SUM({}), 0)", column)

    def mean(self, column):
        """The average of a column or expression in these rows, skipping missing values; None if none."""
        return self._aggregate("AVG({})", column)

    def update(self, values: Mapping) -> int:
        """Set columns on every matching row; returns how many rows changed."""
        t = self._table
        t._check_row(values)
        if not values:
            return 0
        existing = t._add_columns(values.keys())
        sets = ", ".join(f"{_quote(k)} = ?" for k in values)
        where, params = t._where(self._filter(), existing)
        return t._write(f"UPDATE {t._sql_name} SET {sets}{where}",
                                 list(values.values()) + params).rowcount

    def delete(self) -> int:
        """Delete every matching row; returns how many were deleted."""
        t = self._table
        where, params = t._where(self._filter(), t._all_columns())
        return t._write(f"DELETE FROM {t._sql_name}{where}", params).rowcount


class _JoinScope:
    """How each table or shelf in a join is named in its SQL, and which columns it has."""

    def __init__(self, stores):
        self._entries = []
        used = set()
        for store in stores:
            alias, n = store.table_name, 2
            while alias.lower() in used:  # a table joined to itself
                alias, n = f"{store.table_name}_{n}", n + 1
            used.add(alias.lower())
            columns = ["id"] + store.columns if isinstance(store, Table) else ["NAME"]
            self._entries.append((store, _quote(alias), columns))

    def __iter__(self):
        return iter(self._entries)

    def __getitem__(self, store):
        for s, alias, columns in self._entries:
            if s is store:
                return alias, columns
        raise ValueError(f"{store.table_name!r} isn't part of this join")


class Join:
    """Rows of a table and the rows, or shelf values, that match them, as tuples. Nothing runs until you use it.

    for order, user in orders.join(users, orders.user == users.uid)[users.city == "HK"]: ...
    Pairs are in id order of the first table, then of the second. Shelf and document
    values come in the order they were stored.
    """

    def __init__(self, stores: list, ons: list, condition: Optional[Expr]):
        self._stores, self._ons, self._condition = stores, ons, condition

    def __setattr__(self, name: str, value):
        if name.startswith("_"):
            return super().__setattr__(name, value)
        raise AttributeError(f"can't set {name!r} through a join, which covers several tables; "
                             f"assign to one table instead, as in t[condition].{name} = value")

    def _check(self, expr, what: str) -> Expr:
        """expr, if it is an expression over the tables in this join."""
        if not isinstance(expr, Expr):
            raise TypeError(f"{what} must be an expression, such as orders.user == users.uid, not {expr!r}")
        if _matches_id_to_key(expr):
            raise TypeError('can\'t compare id with a shelf key: SQLite would compare them as numbers, so 2 would '
                            'match "2" and "02". Store the key as text in a column of the table')
        for leaf in expr._leaves():
            if any(leaf.store is s for s in self._stores):
                continue
            name = leaf.store.table_name
            if any(name == s.table_name for s in self._stores):
                raise ValueError(f"part of this expression comes from another object for {name!r}; "
                                 "use the one that was joined")
            raise ValueError(f"{name!r} isn't part of this join")
        return expr

    def join(self, other: Union[Table, SqliteShelve], on: Expr, how: str = "inner") -> "Join":
        """Match with one more table, shelf or documents, which adds an item to each tuple. See Table.join."""
        if not isinstance(other, (Table, SqliteShelve)):
            raise TypeError("join() needs a store from conn.table(), conn.shelve() or conn.documents(), "
                            f"not {type(other).__name__}")
        if how not in ("inner", "left"):
            raise ValueError(f'how must be "inner" or "left", not {how!r}')
        if any(other is s for s in self._stores):
            raise ValueError(f"{other.table_name!r} is already in this join; to join a table to itself, "
                             "open it twice: a, b = conn.table(name), conn.table(name)")
        if other._conn_sh is not self._stores[0]._conn_sh:
            raise ValueError("both sides of a join must come from the same Connection")
        if self._condition is not None:
            raise ValueError("join every table first, then filter with [condition]")
        joined = Join(self._stores + [other], self._ons, None)
        joined._ons = self._ons + [(joined._check(on, "on"), how)]
        return joined

    def __getitem__(self, condition: Expr) -> "Join":
        """join[condition]: only the matches where the condition is true. It can use every table's columns."""
        self._check(condition, "a join's condition")
        if self._condition is not None:
            condition = self._condition & condition
        return Join(self._stores, self._ons, condition)

    def _from(self, scope: _JoinScope, inline=False) -> Tuple[str, list]:
        """The FROM and WHERE clauses, and their values."""
        sql, params = "", []
        for i, (store, alias, _) in enumerate(scope):
            source = store._sql_name if alias == store._sql_name else f"{store._sql_name} AS {alias}"
            if i == 0:
                sql = f" FROM {source}"
                continue
            on, how = self._ons[i - 1]
            on_sql, p = on._compile(scope, inline)
            sql += f" {'LEFT JOIN' if how == 'left' else 'JOIN'} {source} ON {on_sql}"
            params += p
        if self._condition is not None:
            where, p = self._condition._compile(scope, inline)
            sql += f" WHERE {where}"
            params += p
        return sql, params

    def _select(self, scope: _JoinScope, exprs=None, inline=False) -> Tuple[str, list]:
        """The SELECT for these expressions, or for every column of every table, and its values."""
        params: list = []
        if exprs is None:
            parts = [f"{alias}.{_quote(c)}" for _, alias, columns in scope for c in columns]
        else:
            parts = []
            for expr in exprs:
                part, p = expr._compile(scope, inline)
                parts.append(part)
                params += p
        source, p = self._from(scope, inline)
        # + keeps SQLite from choosing its plan to suit the order, which can mean not using an index
        order = ", ".join(f'+{alias}."id"' if isinstance(store, Table) else f"+{alias}.rowid"
                          for store, alias, _ in scope)
        return f"SELECT {', '.join(parts)}{source} ORDER BY {order}", params + p

    def _execute(self, sql: str, params: list) -> sqlite3.Cursor:
        return self._stores[0]._conn.execute(sql, params)

    def __iter__(self) -> Iterator[tuple]:
        scope = _JoinScope(self._stores)
        readers, start = [], 0
        for store, _, columns in scope:
            readers.append((None if isinstance(store, Table) else store, columns, start, start + len(columns)))
            start += len(columns)

        def matches(rows):
            for row in rows:
                items: list = []
                for shelf, columns, a, b in readers:
                    if row[a] is None:  # the id or key, only missing when a left join found no match
                        items.append(None)
                    elif shelf is None:
                        items.append(dict(zip(columns, row[a:b])))
                    else:  # load each value only now, so that SQLite sorts keys and not large values
                        try:
                            items.append(shelf[row[a]])
                        except KeyError:  # deleted while looping
                            break
                else:
                    yield tuple(items)

        return matches(self._execute(*self._select(scope)))

    def select(self, *columns: Expr) -> Iterator[tuple]:
        """Only these columns or expressions, as plain tuples: join.select(orders.total, users.city).

        A shelf's .key and a document's .field() work too, without loading the stored values.
        A field that holds an object or array comes back as JSON text.
        """
        if not columns:
            raise TypeError("select() needs at least one column, such as select(orders.total, users.city)")
        for column in columns:
            self._check(column, "a column for select()")
        return iter(self._execute(*self._select(_JoinScope(self._stores), columns)))

    def __len__(self):
        source, params = self._from(_JoinScope(self._stores))
        return self._execute(f"SELECT COUNT(*){source}", params).fetchone()[0]

    def __repr__(self):
        return f"<Join of {', '.join(repr(s.table_name) for s in self._stores)} with {len(self)} matches>"

    @property
    def sql(self) -> str:
        """The SELECT that iterating runs, with its values written in. Nothing is run.

        It finds the keys of matching shelf values; iterating then loads each value by its key.
        """
        return self._select(_JoinScope(self._stores), inline=True)[0]

    def explain(self) -> Statement:
        """The SELECT that iterating runs and SQLite's plan for it, without running it.

        If .uses_index is False, or a step says SCAN on a large table, index the columns in on.
        """
        return Statement(self.sql, self._stores[0]._conn_sh._plan(*self._select(_JoinScope(self._stores))))
