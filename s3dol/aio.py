"""Async access to s3dol stores: ``s3dol.aio.aio(store)``.

An :class:`AsyncStore` mirrors the store's ``Mapping`` surface with awaitables, so
an event loop (FastAPI, an agent runtime, ``asyncio.gather`` over many keys) is not
blocked by S3 round trips::

    from s3dol.aio import aio
    astore = aio(store)
    await astore.set("a/b.txt", b"hi")
    data = await astore.get("a/b.txt")
    async for key in astore:          # keys, listed lazily (a page at a time)
        ...
    values = await astore.get_many(keys)      # concurrent, bounded

How it works, honestly: each call runs the *sync* store method in a worker thread
(on a dedicated pool, or an executor you pass). That is correct for
every store and wrapper (key codecs, value codecs, prefixes: whatever the sync
store does, the async one does), and it needs no extra dependency. It is not a
native async client: the thread pool bounds concurrency, which is what
``max_concurrency`` controls. The seam for a native backend (aiobotocore) is the
``run`` callable (``run(fn, *args)`` -> awaitable): it receives opaque sync callables,
so it is an *executor* seam (a process pool, a custom scheduler), not a hook for an
async client; a native aiobotocore backend would be a different class with the same
method names (and an ``aclose``), which this one's tests double as the contract for.
``max_concurrency`` is the size of a dedicated thread pool (shared across event
loops using this object), and botocore's default connection pool is 10: raise
``max_pool_connections`` in the connection if you raise it. Cancelling a call frees
the caller, never the thread already running it, and never rolls a write back.

Thread safety: boto3 clients are thread-safe, which is what makes sharing one store
across worker threads sound; an s3dol store is otherwise stateless between calls.
"""

from __future__ import annotations

import asyncio
import functools
from collections.abc import AsyncIterator, Iterable
from concurrent.futures import Executor, ThreadPoolExecutor
from typing import Any, Awaitable, Callable, Optional

#: Default cap on concurrent calls through one ``AsyncStore``: botocore's own default
#: connection pool size (``max_pool_connections=10``), so calls do not queue on it.
DFLT_MAX_CONCURRENCY = 10

_MISSING = object()


def _thread_runner(executor: Executor) -> Callable[..., Awaitable]:
    """The default ``run``: call ``fn(*args)`` in ``executor``."""

    async def run(fn, *args):
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(executor, functools.partial(fn, *args))

    return run


async def _map_bounded(fn, items: list, *, workers: int) -> list:
    """``[await fn(item) for item in items]`` with ``workers`` in flight, in order.

    ``items`` is a list (materialised by the caller *before* anything is scheduled,
    so a bad input cannot leave half the writes running). A fixed set of worker
    tasks pulls from it, so a million items is ``workers`` tasks. The first failure
    propagates and cancels the others (calls already running in a thread finish:
    cancelling never rolls back a write that has started).
    """
    results: list = [None] * len(items)
    cursor = iter(range(len(items)))

    async def worker():
        for i in cursor:  # a shared iterator: each index is taken once
            results[i] = await fn(items[i])

    tasks = [asyncio.ensure_future(worker()) for _ in range(min(workers, len(items)))]
    try:
        await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise
    return results


def _keys(keys) -> list:
    if isinstance(keys, (str, bytes)):
        raise TypeError(f"Expected an iterable of keys, got one {type(keys).__name__}.")
    return list(keys)


class AsyncStore:
    """Awaitable mirror of a ``Mapping``/``MutableMapping`` (any s3dol store, wrapped or not).

    Missing keys raise ``KeyError`` exactly as the sync store does (so does everything
    else the sync store raises); ``get`` takes a default like ``Mapping.get``.
    """

    def __init__(
        self,
        store,
        *,
        executor: Optional[Executor] = None,
        max_concurrency: int = DFLT_MAX_CONCURRENCY,
        run: Optional[Callable[..., Awaitable]] = None,
    ):
        if max_concurrency < 1:
            raise ValueError(f"max_concurrency must be >= 1; got {max_concurrency}")
        self.store = store
        self.max_concurrency = max_concurrency
        if run is not None:
            self._run = run
        else:
            # A dedicated pool of ``max_concurrency`` threads caps the calls in flight
            # across *all* event loops and threads that share this object, and is not
            # shared with the application's own ``to_thread`` work.
            self._executor = executor or ThreadPoolExecutor(
                max_workers=max_concurrency, thread_name_prefix="s3dol-aio"
            )
            self._run = _thread_runner(self._executor)

    def __repr__(self):
        return f"{type(self).__name__}({self.store!r})"

    async def _call(self, fn, *args):
        return await self._run(fn, *args)

    # -- reads ------------------------------------------------------------- #

    async def get(self, key, default=_MISSING):
        """The value of ``key``; ``default`` (if given) when it is absent, else ``KeyError``.
        (Any ``KeyError`` the sync store raises counts as absent, a wrapper's codec
        included, as with ``try: store[key] except KeyError``.)"""

        def read():
            try:
                return self.store[key]
            except KeyError:
                if default is _MISSING:
                    raise
                return default

        return await self._call(read)

    async def contains(self, key) -> bool:
        return await self._call(lambda: key in self.store)

    async def get_many(self, keys: Iterable, *, default=_MISSING) -> list:
        """Values for ``keys``, in order, fetched concurrently (up to ``max_concurrency``).
        The first failure propagates (the others are cancelled)."""
        return await _map_bounded(
            lambda k: self.get(k, default),
            list(_keys(keys)),
            workers=self.max_concurrency,
        )

    async def keys(self) -> list:
        """All keys (one listing, in a worker thread)."""
        return await self._call(lambda: list(self.store))

    async def __aiter__(self) -> AsyncIterator:
        """Keys, pulled lazily from the sync iterator a step at a time, so a huge
        bucket is not listed up front. Break out of it inside
        ``contextlib.aclosing(astore.__aiter__())`` to close the listing promptly."""
        iterator = await self._call(lambda: iter(self.store))
        try:
            while True:
                key = await self._call(next, iterator, _MISSING)
                if key is _MISSING:
                    return
                yield key
        finally:
            close = getattr(iterator, "close", None)
            if close is not None:  # an early ``break`` must not leak the listing
                await asyncio.shield(self._call(close))

    async def items(self) -> AsyncIterator[tuple]:
        """``(key, value)`` pairs, listed lazily, each value fetched on demand."""
        async for key in self:
            yield key, await self.get(key)

    async def count(self) -> int:
        """The number of keys: a full listing for S3 (stores have no ``__len__`` on
        purpose), so avoid it on big buckets."""
        return await self._call(lambda: sum(1 for _ in self.store))

    # -- writes ------------------------------------------------------------ #

    async def set(self, key, value) -> None:
        await self._call(self.store.__setitem__, key, value)

    async def set_many(self, items) -> None:
        """Write ``{key: value}`` / pairs concurrently (up to ``max_concurrency``).
        The pairs are validated first: a malformed one raises before anything is
        written. A failure mid-way does not roll back writes already done."""
        pairs = [
            (k, v) for k, v in (items.items() if hasattr(items, "items") else items)
        ]
        await _map_bounded(
            lambda kv: self.set(*kv), pairs, workers=self.max_concurrency
        )

    async def delete(self, key) -> None:
        """Delete ``key`` (what the sync store does for an absent key: S3 deletes are
        idempotent unless the store was made with ``strict_delete=True``)."""
        await self._call(self.store.__delitem__, key)

    async def delete_many(self, keys: Iterable) -> None:
        await _map_bounded(self.delete, list(_keys(keys)), workers=self.max_concurrency)

    # -- anything else the sync store has ---------------------------------- #

    async def call(self, fn: Callable[..., Any], *args) -> Any:
        """Run any sync callable under this store's concurrency cap and executor:
        ``await astore.call(s3dol.delete_many, store, keys)``."""
        return await self._call(fn, *args)


def aio(store, **options) -> AsyncStore:
    """The async view of ``store``: ``aio(store)`` (see :class:`AsyncStore`)."""
    return AsyncStore(store, **options)
