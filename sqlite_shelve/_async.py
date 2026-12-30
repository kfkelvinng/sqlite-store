"""Using a store from asyncio."""
from typing import Any, Callable, Iterator, TypeVar

from . import Connection, Join, Selection, _Store

R = TypeVar("R")


class AsyncConnection:
    """A Connection for asyncio, which does its work on a thread of its own.

        def save(conn, url, html):          # an ordinary function
            conn.shelve("pages")[url] = html

        async with AsyncConnection("pages.db") as db:
            await db.run(save, "/home", "<html>")

    Takes the same arguments as Connection, and opens it when "async with" starts.
    """

    def __init__(self, *args: Any, **kwargs: Any):
        self._args, self._kwargs = args, kwargs
        self._conn: Any = None
        self._thread: Any = None

    async def __aenter__(self) -> "AsyncConnection":
        from concurrent.futures import ThreadPoolExecutor  # imported here as most programs don't need it
        if self._thread is not None:
            raise RuntimeError("this AsyncConnection is already open")
        self._thread = ThreadPoolExecutor(max_workers=1, thread_name_prefix="sqlite_shelve")
        try:
            await self._call(self._open)
        except BaseException:  # including being cancelled while it opens
            self._stop()
            raise
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        try:
            await self._call(self._close)
        finally:
            self._stop()

    async def run(self, function: Callable[..., R], /, *args: Any, **kwargs: Any) -> R:
        """Call function(conn, *args, **kwargs) on the connection's thread, and return its result.

        Calls run one at a time, in order, so nothing gets in between the
        steps of one function. Each is saved when it returns. If it raises an
        error, what it hasn't flushed is undone, and the error is raised here.

        Return finished results, such as list(rows). A shelf, a table, or a
        query that hasn't been read would do its work outside the thread, so
        returning one raises TypeError.

        Cancelling the task stops a function that is still waiting its turn,
        but not one that has started: it finishes, and is saved.
        """
        import inspect
        if inspect.iscoroutinefunction(function):
            raise TypeError("run() needs an ordinary function, not an async one")
        if self._thread is None:
            raise RuntimeError("this AsyncConnection isn't open: use it inside 'async with'")
        return await self._call(self._step, function, args, kwargs)

    async def _call(self, function, *args):
        import asyncio
        import contextvars
        context = contextvars.copy_context()  # so that context variables work, as in asyncio.to_thread()
        return await asyncio.get_running_loop().run_in_executor(self._thread, context.run, function, *args)

    def _stop(self):
        """Close the connection if it's still open, and let the thread end, without waiting for it."""
        self._thread.submit(self._close)
        self._thread.shutdown(wait=False)
        self._thread = None

    # --- on the connection's thread -------------------------------------------

    def _open(self):
        self._conn = Connection(*self._args, **self._kwargs)

    def _close(self):
        conn, self._conn = self._conn, None
        if conn is not None:
            conn.close()

    def _step(self, function, args, kwargs):
        conn = self._conn
        if conn is None:
            raise RuntimeError("this AsyncConnection was closed before the function's turn came")
        try:
            result = function(conn, *args, **kwargs)
            if isinstance(result, (Connection, _Store, Selection, Join, Iterator)):
                raise TypeError(f"the function returned a {type(result).__name__}, which would do its work outside "
                                "the connection's thread. Return a finished result, such as list(rows)")
            conn.flush()
            return result
        except BaseException as e:
            conn._conn.rollback()
            if isinstance(e, StopIteration):  # asyncio can't pass this on, and would wait forever
                raise RuntimeError("the function raised StopIteration") from e
            raise
