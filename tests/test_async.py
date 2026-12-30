import asyncio
import contextvars
import sqlite3
import threading
import time

import pytest

import sqlite_shelve as ss
from sqlite_shelve import AsyncConnection, Connection


@pytest.fixture
def db(tmp_path):
    return str(tmp_path / "store.db")


def go(main):
    """Run a coroutine, and fail instead of hanging."""
    async def limited():
        return await asyncio.wait_for(main, 20)
    return asyncio.run(limited())


def put(conn, key, value):
    conn.shelve("s")[key] = value


def get(conn, key):
    return conn.shelve("s").get(key)


def test_every_kind_of_store_works_and_is_saved(db):
    def fill(conn, *, n):
        conn.shelve("pages")["/home"] = {"html": "x"}
        conn.documents("people")["ann"] = {"city": "HK"}
        conn.table("hits").extend({"url": "/home", "n": i} for i in range(n))
        return n

    def joined(conn):
        hits, pages = conn.table("hits"), conn.shelve("pages")
        return [(row["n"], page) for row, page in hits.join(pages, hits.url == pages.key)]

    async def main():
        async with AsyncConnection(db) as store:
            assert await store.run(fill, n=3) == 3
            with Connection(db) as other:  # saved already
                assert other.shelve("pages")["/home"] == {"html": "x"}
                assert len(list(other.table("hits"))) == 3
            assert await store.run(lambda conn: list(conn.documents("people").find({"city": "HK"}))) != []
            assert sorted(await store.run(joined)) == [(i, {"html": "x"}) for i in range(3)]
    go(main())


def test_steps_of_one_function_are_never_interrupted():
    def add(conn):
        counts = conn.shelve("counts")
        counts["n"] = counts.get("n", 0) + 1

    async def main():
        async with AsyncConnection() as store:
            await asyncio.gather(*(store.run(add) for _ in range(300)))
            return await store.run(lambda conn: conn.shelve("counts")["n"])
    assert go(main()) == 300


def test_everything_runs_on_one_other_thread():
    async def main():
        async with AsyncConnection() as store:
            threads = await asyncio.gather(*(store.run(lambda conn: threading.current_thread()) for _ in range(20)))
        assert len(set(threads)) == 1 and threads[0] is not threading.current_thread()
        threads[0].join(5)
        assert not threads[0].is_alive()
    go(main())


def test_the_event_loop_keeps_running_while_a_write_waits(db):
    async def main():
        with Connection(db) as other:
            other.shelve("s")
            async with AsyncConnection(db) as store:
                other.shelve("s")["held"] = 1  # takes the write lock
                write = asyncio.ensure_future(store.run(put, "a", 1))
                turns = 0
                for _ in range(10):
                    await asyncio.sleep(0.01)
                    turns += 1
                assert turns == 10 and not write.done()
                other.flush()
                await write
                assert await store.run(get, "a") == 1
    go(main())


def test_an_error_undoes_the_function_and_only_that(db):
    def half(conn):
        put(conn, "half", 1)
        raise LookupError("no")

    async def main():
        async with AsyncConnection(db) as store:
            results = await asyncio.gather(store.run(put, "a", 1), store.run(half), store.run(put, "b", 2),
                                           return_exceptions=True)
            assert isinstance(results[1], LookupError)
            assert [await store.run(get, key) for key in ("a", "half", "b")] == [1, None, 2]
    go(main())


def test_a_locked_file_raises_and_the_store_still_works(db):
    async def main():
        with Connection(db) as other:
            other.shelve("s")["held"] = 1
            async with AsyncConnection(db, timeout=0.05) as store:
                with pytest.raises(sqlite3.OperationalError, match="locked"):
                    await store.run(put, "a", 1)
                other.flush()
                await store.run(put, "a", 2)
                assert await store.run(get, "held") == 1
    go(main())


def test_stop_iteration_is_raised_instead_of_hanging():
    async def main():
        async with AsyncConnection() as store:
            with pytest.raises(RuntimeError, match="StopIteration"):
                await store.run(lambda conn: next(iter([])))
    go(main())


@pytest.mark.parametrize("result", [
    lambda conn: conn,
    lambda conn: conn.shelve("s"),
    lambda conn: conn.documents("d"),
    lambda conn: conn.table("t"),
    lambda conn: conn.table("t")[conn.table("t").x > 1],
    lambda conn: (lambda t, s: t.join(s, t.x == s.key))(conn.table("t"), conn.shelve("s")),
    lambda conn: conn.shelve("s").keys(),
    lambda conn: (i for i in range(3)),
], ids=["connection", "shelf", "documents", "table", "query", "join", "keys", "generator"])
def test_unfinished_results_are_refused(result):
    def setup(conn):
        conn.table("t").append(x=1)

    async def main():
        async with AsyncConnection() as store:
            await store.run(setup)
            with pytest.raises(TypeError, match="finished result"):
                await store.run(result)
    go(main())


def test_async_functions_are_refused():
    async def wrong(conn):
        pass

    async def main():
        async with AsyncConnection() as store:
            with pytest.raises(TypeError, match="ordinary function"):
                await store.run(wrong)
    go(main())


def test_cancelling(db):
    started, finish = threading.Event(), threading.Event()

    def slow(conn):
        started.set()
        finish.wait(10)
        put(conn, "started", 1)

    async def main():
        async with AsyncConnection(db) as store:
            running, waiting = (asyncio.ensure_future(store.run(f, *a)) for f, a in
                                ((slow, ()), (put, ("waiting", 1))))
            while not started.is_set():
                await asyncio.sleep(0.001)
            running.cancel()
            waiting.cancel()
            assert [type(e) for e in await asyncio.gather(running, waiting, return_exceptions=True)] \
                == [asyncio.CancelledError] * 2
            finish.set()
            assert await store.run(get, "started") == 1  # had started, so it finished and was saved
            assert await store.run(get, "waiting") is None  # never ran
    go(main())


def test_cancelling_while_it_opens_leaves_nothing_open(monkeypatch):
    opened, opening, carry_on = [], threading.Event(), threading.Event()

    class Slow(Connection):
        def __init__(self, *args):
            opening.set()
            carry_on.wait(10)
            super().__init__(*args)
            opened.append(self)
    monkeypatch.setattr("sqlite_shelve._async.Connection", Slow)

    async def main():
        store = AsyncConnection()
        task = asyncio.ensure_future(store.__aenter__())
        while not opening.is_set():
            await asyncio.sleep(0.001)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        carry_on.set()
        while not opened or opened[0]._conn is not None:
            await asyncio.sleep(0.001)
    go(main())


def test_opening_errors_and_using_it_closed(db, tmp_path):
    async def main():
        with pytest.raises(sqlite3.OperationalError):
            async with AsyncConnection(str(tmp_path / "missing" / "a.db")):
                pass
        store = AsyncConnection(db)
        with pytest.raises(RuntimeError, match="async with"):
            await store.run(get, "a")
        for i in range(2):  # it can be opened again
            async with store:
                with pytest.raises(RuntimeError, match="already open"):
                    await store.__aenter__()
                assert await store.run(get, "a") == (None if i == 0 else 1)
                await store.run(put, "a", 1)
        with pytest.raises(RuntimeError, match="async with"):
            await store.run(get, "a")
        async with AsyncConnection(db, mode="r") as readonly:
            assert await readonly.run(lambda conn: conn.shelve("s", mode="r")["a"]) == 1
    go(main())


def test_running_while_it_closes_says_so():
    async def main():
        store = await AsyncConnection().__aenter__()
        await store.run(put, "a", 1)
        closing = asyncio.ensure_future(store.__aexit__(None, None, None))
        await asyncio.sleep(0)
        with pytest.raises(RuntimeError, match="closed|async with"):
            await store.run(get, "a")
        await closing
    go(main())


def test_an_error_in_the_block_still_closes_and_waits_for_work_in_progress(db):
    async def main():
        with pytest.raises(LookupError):
            async with AsyncConnection(db) as store:
                task = asyncio.ensure_future(store.run(lambda conn: (time.sleep(0.05), put(conn, "a", 1))[1]))
                await asyncio.sleep(0)
                raise LookupError
        await task
        with Connection(db) as conn:
            assert get(conn, "a") == 1
    go(main())


def test_context_variables_reach_the_function():
    user = contextvars.ContextVar("user")

    async def main():
        user.set("ann")
        async with AsyncConnection() as store:
            assert await store.run(lambda conn: user.get()) == "ann"
    go(main())


def test_importing_the_library_does_not_import_asyncio():
    import subprocess
    import sys
    code = "import sys, sqlite_shelve; sys.exit('asyncio' in sys.modules or 'concurrent.futures' in sys.modules)"
    assert subprocess.run([sys.executable, "-c", code], cwd=ss.__path__[0] + "/..").returncode == 0
