"""The async facade over a sync store."""

import asyncio
import threading
import time

import pytest

import s3dol
from s3dol.aio import AsyncStore, aio
from s3dol.testing import mock_s3

pytestmark = pytest.mark.s3_free


def run(coro):
    return asyncio.run(coro)


def test_get_set_delete_contains_and_defaults():
    async def main():
        a = aio(mock_s3())
        await a.set("k", b"v")
        assert await a.get("k") == b"v" and await a.contains("k")
        assert await a.get("nope", None) is None
        with pytest.raises(KeyError):
            await a.get("nope")
        await a.delete("k")
        assert not await a.contains("k")
        await a.delete("k")  # idempotent, as the sync store

    run(main())


def test_iteration_items_keys_length():
    async def main():
        a = aio(mock_s3(data={"a": b"1", "b": b"2"}))
        assert [k async for k in a] == ["a", "b"]
        assert dict([kv async for kv in a.items()]) == {"a": b"1", "b": b"2"}
        assert await a.keys() == ["a", "b"] and await a.count() == 2

    run(main())


def test_many_calls_are_concurrent_ordered_and_bounded():
    state = {"now": 0, "peak": 0}
    lock = threading.Lock()

    class Slow(dict):
        def __getitem__(self, k):
            with lock:
                state["now"] += 1
                state["peak"] = max(state["peak"], state["now"])
            time.sleep(0.05)
            with lock:
                state["now"] -= 1
            return super().__getitem__(k)

    data = Slow({str(i): i for i in range(12)})

    async def main():
        a = aio(data, max_concurrency=4)
        start = time.perf_counter()
        values = await a.get_many([str(i) for i in range(12)])
        return values, time.perf_counter() - start

    values, elapsed = run(main())
    assert values == list(range(12))
    assert 2 <= state["peak"] <= 4
    assert elapsed < 12 * 0.05 * 0.8  # clearly faster than serial


def test_a_failure_in_get_many_propagates():
    async def main():
        a = aio(mock_s3(data={"a": b"1"}))
        with pytest.raises(KeyError):
            await a.get_many(["a", "missing"])

    run(main())


def test_set_many_delete_many_and_call():
    async def main():
        store = mock_s3()
        a = aio(store)
        await a.set_many({"x": b"1", "y": b"2"})
        assert store["x"] == b"1" and store["y"] == b"2"
        await a.delete_many(["x"])
        assert "x" not in store
        assert await a.call(lambda s, k: s[k], store, "y") == b"2"

    run(main())


def test_works_across_event_loops_and_with_a_wrapped_store():
    from dol import wrap_kvs

    wrapped = wrap_kvs(mock_s3(), obj_of_data=lambda v: v.decode())
    a = aio(wrapped)

    async def once(value):
        wrapped["k"] = value.encode()
        return await a.get("k")

    assert run(once("one")) == "one"
    assert run(once("two")) == "two"  # a second loop: no stale semaphore


def test_a_custom_runner_is_the_native_backend_seam():
    calls = []

    async def runner(fn, *args):
        calls.append(fn)
        return fn(*args)

    async def main():
        a = AsyncStore({"k": 1}, run=runner)
        return await a.get("k")

    assert run(main()) == 1 and calls


def test_bad_concurrency_is_refused():
    with pytest.raises(ValueError):
        aio({}, max_concurrency=0)


def test_import_s3dol_does_not_load_aio():
    import subprocess
    import sys

    code = "import sys, s3dol; sys.exit('s3dol.aio' in sys.modules)"
    assert subprocess.run([sys.executable, "-c", code]).returncode == 0
    assert s3dol is not None


def test_the_cap_holds_across_event_loops_in_several_threads():
    state = {"now": 0, "peak": 0}
    lock = threading.Lock()

    class Slow(dict):
        def __getitem__(self, k):
            with lock:
                state["now"] += 1
                state["peak"] = max(state["peak"], state["now"])
            time.sleep(0.02)
            with lock:
                state["now"] -= 1
            return 1

    a = aio(Slow(), max_concurrency=2)

    def in_thread():
        async def main():
            await a.get_many(range(6))

        asyncio.run(main())

    threads = [threading.Thread(target=in_thread) for _ in range(4)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert state["peak"] <= 2


def test_a_malformed_bulk_write_writes_nothing_and_a_str_is_not_keys():
    async def main():
        store = mock_s3()
        a = aio(store)
        with pytest.raises(ValueError):
            await a.set_many([("x", b"1"), ("y",)])
        assert "x" not in store
        with pytest.raises(TypeError):
            await a.delete_many("abc")

    run(main())


def test_many_items_use_a_fixed_number_of_tasks():
    async def main():
        a = aio({str(i): i for i in range(500)}, max_concurrency=3)
        before = len(asyncio.all_tasks())
        values = await a.get_many([str(i) for i in range(500)])
        assert values == list(range(500)) and before == 1

    run(main())


def test_breaking_out_of_iteration_closes_the_listing():
    import contextlib

    closed = []

    class Store:
        def __iter__(self):
            try:
                yield from range(100)
            finally:
                closed.append(True)

    async def main():
        a = aio(Store())
        async with contextlib.aclosing(a.__aiter__()) as keys:
            async for key in keys:
                if key == 2:
                    break

    run(main())
    assert closed == [True]
