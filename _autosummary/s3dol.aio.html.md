# s3dol.aio

Async access to s3dol stores: `s3dol.aio.aio(store)`.

An [`AsyncStore`](#s3dol.aio.AsyncStore) mirrors the store’s `Mapping` surface with awaitables, so
an event loop (FastAPI, an agent runtime, `asyncio.gather` over many keys) is not
blocked by S3 round trips:

```default
from s3dol.aio import aio
astore = aio(store)
await astore.set("a/b.txt", b"hi")
data = await astore.get("a/b.txt")
async for key in astore:          # keys, listed lazily (a page at a time)
    ...
values = await astore.get_many(keys)      # concurrent, bounded
```

How it works, honestly: each call runs the *sync* store method in a worker thread
(on a dedicated pool, or an executor you pass). That is correct for
every store and wrapper (key codecs, value codecs, prefixes: whatever the sync
store does, the async one does), and it needs no extra dependency. It is not a
native async client: the thread pool bounds concurrency, which is what
`max_concurrency` controls. The seam for a native backend (aiobotocore) is the
`run` callable (`run(fn, *args)` -> awaitable): it receives opaque sync callables,
so it is an *executor* seam (a process pool, a custom scheduler), not a hook for an
async client; a native aiobotocore backend would be a different class with the same
method names (and an `aclose`), which this one’s tests double as the contract for.
`max_concurrency` is the size of a dedicated thread pool (shared across event
loops using this object), and botocore’s default connection pool is 10: raise
`max_pool_connections` in the connection if you raise it. Cancelling a call frees
the caller, never the thread already running it, and never rolls a write back.

Thread safety: boto3 clients are thread-safe, which is what makes sharing one store
across worker threads sound; an s3dol store is otherwise stateless between calls.

### Module Attributes

| [`DFLT_MAX_CONCURRENCY`](#s3dol.aio.DFLT_MAX_CONCURRENCY)   | botocore's own default connection pool size (`max_pool_connections=10`), so calls do not queue on it.   |
|-------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------|

### Functions

| [`aio`](#s3dol.aio.aio)(store, \*\*options)   | The async view of `store`: `aio(store)` (see [`AsyncStore`](#s3dol.aio.AsyncStore)).   |
|----------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------|

### Classes

| [`AsyncStore`](#s3dol.aio.AsyncStore)(store, \*[, executor, ...])   | Awaitable mirror of a `Mapping`/`MutableMapping` (any s3dol store, wrapped or not).   |
|-------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------------|

### *class* s3dol.aio.AsyncStore(store, `*`, executor=None, max_concurrency=10, run=None)

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Awaitable mirror of a `Mapping`/`MutableMapping` (any s3dol store, wrapped or not).

Missing keys raise `KeyError` exactly as the sync store does (so does everything
else the sync store raises); `get` takes a default like `Mapping.get`.

#### *async* call(fn, \*args)

Run any sync callable under this store’s concurrency cap and executor:
`await astore.call(s3dol.delete_many, store, keys)`.

* **Return type:**
  [`Any`](https://docs.python.org/3/library/typing.html#typing.Any)

#### *async* count()

The number of keys: a full listing for S3 (stores have no `__len__` on
purpose), so avoid it on big buckets.

* **Return type:**
  [`int`](https://docs.python.org/3/builtins/functions.html#int)

#### *async* delete(key)

Delete `key` (what the sync store does for an absent key: S3 deletes are
idempotent unless the store was made with `strict_delete=True`).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### *async* get(key, default=<object object>)

The value of `key`; `default` (if given) when it is absent, else `KeyError`.
(Any `KeyError` the sync store raises counts as absent, a wrapper’s codec
included, as with `try: store[key] except KeyError`.)

#### *async* get_many(keys, \*, default=<object object>)

Values for `keys`, in order, fetched concurrently (up to `max_concurrency`).
The first failure propagates (the others are cancelled).

* **Return type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)

#### *async* items()

`(key, value)` pairs, listed lazily, each value fetched on demand.

* **Return type:**
  [`AsyncIterator`](https://docs.python.org/3/library/collections.abc.html#collections.abc.AsyncIterator)[[`tuple`](https://docs.python.org/3/builtins/stdtypes.html#tuple)]

#### *async* keys()

All keys (one listing, in a worker thread).

* **Return type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)

#### *async* set_many(items)

Write `{key: value}` / pairs concurrently (up to `max_concurrency`).
The pairs are validated first: a malformed one raises before anything is
written. A failure mid-way does not roll back writes already done.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### s3dol.aio.DFLT_MAX_CONCURRENCY *= 10*

botocore’s own default
connection pool size (`max_pool_connections=10`), so calls do not queue on it.

* **Type:**
  Default cap on concurrent calls through one `AsyncStore`

### s3dol.aio.aio(store, \*\*options)

The async view of `store`: `aio(store)` (see [`AsyncStore`](#s3dol.aio.AsyncStore)).

* **Return type:**
  [`AsyncStore`](#s3dol.aio.AsyncStore)
