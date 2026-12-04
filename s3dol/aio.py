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
(``asyncio.to_thread``-style, on an executor you can pass). That is correct for
every store and wrapper (key codecs, value codecs, prefixes: whatever the sync
store does, the async one does), and it needs no extra dependency. It is not a
native async client: the thread pool bounds concurrency, which is what
``max_concurrency`` controls. The seam for a native backend (aiobotocore) is the
single ``run`` callable (``run(fn, *args)`` -> awaitable), replaceable per instance.

Thread safety: boto3 clients are thread-safe, which is what makes sharing one store
across worker threads sound; an s3dol store is otherwise stateless between calls.
"""

from __future__ import annotations

import asyncio
import functools
from collections.abc import AsyncIterator, Iterable
from concurrent.futures import Executor
from typing import Any, Awaitable, Callable, Optional

#: Default cap on concurrent in-flight calls made through one ``AsyncStore``.
DFLT_MAX_CONCURRENCY = 16

_MISSING = object()


async def _gather_or_cancel(coros) -> list:
    """Run ``coros`` concurrently; the first failure propagates and cancels the rest
    (``asyncio.TaskGroup`` would do, but it is 3.11+ and wraps errors in a group)."""
    tasks = [asyncio.ensure_future(c) for c in coros]
    try:
        return await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


def _thread_runner(executor: Optional[Executor]) -> Callable[..., Awaitable]:
    """The default ``run``: call ``fn(*args)`` in ``executor`` (or the loop's default)."""

    async def run(fn, *args):
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(executor, functools.partial(fn, *args))

    return run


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
        self._run = run if run is not None else _thread_runner(executor)
        self._semaphores: dict = {}  # per event loop: a semaphore binds to its loop

    def __repr__(self):
        return f"{type(self).__name__}({self.store!r})"

    def _semaphore(self) -> asyncio.Semaphore:
        loop = asyncio.get_running_loop()
        if loop not in self._semaphores:
            self._semaphores = {loop: asyncio.Semaphore(self.max_concurrency)}
        return self._semaphores[loop]

    async def _call(self, fn, *args):
        async with self._semaphore():
            return await self._run(fn, *args)

    # -- reads ------------------------------------------------------------- #

    async def get(self, key, default=_MISSING):
        """The value of ``key``; ``default`` (if given) when it is absent, else ``KeyError``."""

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
        return await _gather_or_cancel(self.get(k, default) for k in keys)

    async def keys(self) -> list:
        """All keys (one listing, in a worker thread)."""
        return await self._call(lambda: list(self.store))

    async def __aiter__(self) -> AsyncIterator:
        """Keys, pulled lazily from the sync iterator a step at a time, so a huge
        bucket is not listed up front."""
        iterator = await self._call(lambda: iter(self.store))
        while True:
            key = await self._call(next, iterator, _MISSING)
            if key is _MISSING:
                return
            yield key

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
        """Write ``{key: value}`` / pairs concurrently (up to ``max_concurrency``)."""
        pairs = items.items() if hasattr(items, "items") else items
        await _gather_or_cancel(self.set(key, value) for key, value in pairs)

    async def delete(self, key) -> None:
        """Delete ``key`` (what the sync store does for an absent key: S3 deletes are
        idempotent unless the store was made with ``strict_delete=True``)."""
        await self._call(self.store.__delitem__, key)

    async def delete_many(self, keys: Iterable) -> None:
        await _gather_or_cancel(self.delete(key) for key in keys)

    # -- anything else the sync store has ---------------------------------- #

    async def call(self, fn: Callable[..., Any], *args) -> Any:
        """Run any sync callable under this store's concurrency cap and executor:
        ``await astore.call(s3dol.delete_many, store, keys)``."""
        return await self._call(fn, *args)


def aio(store, **options) -> AsyncStore:
    """The async view of ``store``: ``aio(store)`` (see :class:`AsyncStore`)."""
    return AsyncStore(store, **options)
