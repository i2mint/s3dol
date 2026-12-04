# s3dol.capabilities

Keyed capabilities as sibling stores; non-keyed operations as free
functions (ADR-0011 D2/D3/D4).

A keyed capability is a Layer B `KvReader` over the **same key space** whose
`__getitem__` returns the capability:

```default
BucketStore                     k -> bytes
BucketHandles  s3dol.handles(s) k -> ObjectHandle
BucketUrls     s3dol.urls(s)    k -> presigned URL (str) | None
BucketInfo     s3dol.info(s)    k -> ObjectInfo (one HeadObject per key)
BucketListedInfo  s3dol.listed_info(s)  k -> ObjectInfo (one LIST, a snapshot)
```

`__getitem__` is the one thing `dol` maps correctly at every wrapper depth,
so sibling stores are correct *by construction*: no `inner_most_key`, no
`wrapped_self`, no guard — immune to both the lost-reference hole (D1a) and
the non-`Store`-layer hole (D3a), the only form in ADR-0011 that is.

**The cost, stated plainly** (D2): a user who wraps the data store must wrap
the sibling in parallel:

```default
s = s3_store('bucket', prefix='p/')
h = s3dol.handles(s)
c = KeyCodecs.prefixed('x/')      # a user-applied key codec
s2, h2 = c(s), c(h)               # wrap BOTH
h2['f']                           # -> handle on 'p/x/f'; correct at any depth
```

The accessors therefore derive a sibling from an **unwrapped** store and
**raise** on a wrapped one, naming that remedy — s3dol will not guess a user’s
codec chain (that is dol#10).

Free functions (D3) resolve keys with the store held as an argument (alive, so
no weakref registry is consulted). Per D3a they are *more* reliable than
methods, not reliable: a hand-rolled non-`Store` passthrough layer in the
chain can still defeat the resolution — no docstring here claims “correct at
any wrapper depth”; only the sibling stores may claim that.

### Functions

| [`delete_bucket`](#s3dol.capabilities.delete_bucket)(endpoint, name, \*[, force])   | Delete bucket `name`.                                                                                                                                                                                                   |
|-----------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| [`delete_many`](#s3dol.capabilities.delete_many)(store, keys)                     | Bulk delete (ADR-0010 §2; a free function per ADR-0011 D4 — keyed + destructive + delegated is the census's data-destroying shape).                                                                                     |
| [`handles`](#s3dol.capabilities.handles)(store)                               | The sibling store of `ObjectHandle`s: `handles(s)[k]`.                                                                                                                                                                  |
| [`in_flight_uploads`](#s3dol.capabilities.in_flight_uploads)(store)                     | The sibling mapping of in-flight multipart uploads: `in_flight_uploads(s)[(key, upload_id)]`, and `del` aborts one.                                                                                                     |
| [`info`](#s3dol.capabilities.info)(store)                                  | The sibling store of `ObjectInfo`: `info(s)[k]`.                                                                                                                                                                        |
| [`listed_info`](#s3dol.capabilities.listed_info)(store)                           | The sibling store of `ObjectInfo` built from one paginated LIST: `listed_info(s)[k]` (a lazy snapshot; see [`BucketListedInfo`](#s3dol.capabilities.BucketListedInfo)).                                          |
| [`prefixes`](#s3dol.capabilities.prefixes)(store)                              | The 'directories' one level under the store's scope, \*\*relative to the caller's key space\*\* — one `ListObjectsV2(Delimiter='/')` reading `CommonPrefixes` (which v0 parsed and then called from nowhere; ADR-0009). |
| [`put_if_absent`](#s3dol.capabilities.put_if_absent)(store, key, value)             | Write `value` at `key` only if nothing is there: `True` if written, `False` if the key already existed (S3's `412` to `If-None-Match: *`).                                                                              |
| [`sub`](#s3dol.capabilities.sub)(store, prefix)                           | A store scoped to `prefix`, **in the caller's key space** (D3).                                                                                                                                                         |
| [`urls`](#s3dol.capabilities.urls)(store, \*[, expires_in, client_method]) | The sibling store of presigned URLs: `urls(s)[k]`.                                                                                                                                                                      |

### Classes

| [`BucketHandles`](#s3dol.capabilities.BucketHandles)(bucket, \*[, connection, ...])      | `k -> ObjectHandle` (key bound at construction; zero round-trips).              |
|----------------------------------------------------------------------------------------------------|---------------------------------------------------------------------------------|
| [`BucketInFlightUploads`](#s3dol.capabilities.BucketInFlightUploads)(bucket, \*[, ...])          | In-flight multipart uploads as a mapping: `(key, upload_id) -> InFlightUpload`. |
| [`BucketInfo`](#s3dol.capabilities.BucketInfo)(bucket, \*[, connection, prefix, ...]) | `k -> ObjectInfo` (one `HeadObject`).                                           |
| [`BucketListedInfo`](#s3dol.capabilities.BucketListedInfo)(bucket, \*[, connection, ...])   | `k -> ObjectInfo` from the listing rows, not one `HeadObject` per key.          |
| [`BucketUrls`](#s3dol.capabilities.BucketUrls)(\*args[, expires_in, client_method])   | `k -> presigned URL` (zero object requests; `None` when anonymous).             |
| [`InFlightUpload`](#s3dol.capabilities.InFlightUpload)(key, upload_id[, initiated, ...])  | One multipart upload that was started and not completed or aborted.             |

### *class* s3dol.capabilities.BucketHandles(bucket, , connection=None, prefix='', delimiter='/', reads=None, writes=None, on_missing_bucket='assume', strict_delete=False)

Bases: [`BucketCollection`](s3dol.base.html.md#s3dol.base.BucketCollection), `KvReader`

`k -> ObjectHandle` (key bound at construction; zero round-trips).

### *class* s3dol.capabilities.BucketInFlightUploads(bucket, , connection=None, prefix='', delimiter='/', reads=None, writes=None, on_missing_bucket='assume', strict_delete=False)

Bases: [`BucketCollection`](s3dol.base.html.md#s3dol.base.BucketCollection), `KvReader`

In-flight multipart uploads as a mapping: `(key, upload_id) -> InFlightUpload`.

`ListMultipartUploads` is the iteration and `AbortMultipartUpload` is
`del`, so cleaning up orphaned uploads (the classic silent S3 bill) is
`for k in list(uploads): del uploads[k]`. Keys are relative to the store’s
prefix, like the store’s own. A read-only mapping plus `del`: an upload is
started by writing a large value to the store, not by assignment here.

Iteration lists the live state each time (nothing is cached). A lookup lists
the uploads under that key (S3 has no get-one call), so keep it for a few
keys; `items()` and `values()` are one listing. `del` of an upload that
is gone (completed or already aborted) raises `KeyError`; a refused abort
(no `s3:AbortMultipartUpload` permission) raises `AccessDenied`, never
`KeyError`, so a cleanup loop cannot mistake it for done.

#### items() → a set-like object providing a view on D's items

#### values() → an object providing a view on D's values

### *class* s3dol.capabilities.BucketInfo(bucket, , connection=None, prefix='', delimiter='/', reads=None, writes=None, on_missing_bucket='assume', strict_delete=False)

Bases: [`BucketCollection`](s3dol.base.html.md#s3dol.base.BucketCollection), `KvReader`

`k -> ObjectInfo` (one `HeadObject`).

### *class* s3dol.capabilities.BucketListedInfo(bucket, , connection=None, prefix='', delimiter='/', reads=None, writes=None, on_missing_bucket='assume', strict_delete=False)

Bases: [`BucketCollection`](s3dol.base.html.md#s3dol.base.BucketCollection), `KvReader`

`k -> ObjectInfo` from the listing rows, not one `HeadObject` per key.

The first access (a lookup or an iteration) pages through `ListObjectsV2`
once and keeps `{key: ObjectInfo}` (`size`, `last_modified`, `etag`,
`storage_class`; `content_type` and the other HEAD-only fields stay
`None`). It is **lazy and a snapshot**: later writes are not seen; make a
new `listed_info(store)` to refresh. A whole-bucket ETag comparison costs
one LIST per 1000 keys.

### *class* s3dol.capabilities.BucketUrls(\*args, expires_in=3600, client_method='get_object', \*\*kwargs)

Bases: [`BucketCollection`](s3dol.base.html.md#s3dol.base.BucketCollection), `KvReader`

`k -> presigned URL` (zero object requests; `None` when anonymous).
The canonical spelling of what `url_for` shims (ADR-0011 D3b).

### *class* s3dol.capabilities.InFlightUpload(key, upload_id, initiated=None, storage_class=None)

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

One multipart upload that was started and not completed or aborted.

### s3dol.capabilities.delete_bucket(endpoint, name, , force=False)

Delete bucket `name`. Refuses a non-empty bucket unless
`force=True`, in which case the cascade **paginates** — v0 listed one
page, deleted ≤1000 objects, then failed: a partial, non-idempotent
destruction (ADR-0010 §3). A free function, not a method (ADR-0011 D4).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### s3dol.capabilities.delete_many(store, keys)

Bulk delete (ADR-0010 §2; a free function per ADR-0011 D4 — keyed +
destructive + delegated is the census’s data-destroying shape).

Chunks at 1000 (AWS’s cap), parses the `Errors` list out of the HTTP
200 response, and on partial failure raises one `S3PartialFailure`
carrying `.succeeded` and `.failures`. Absent keys are reported by S3
as `Deleted` — this function does **not** distinguish them (same
idempotency as `del store[k]`).

Keys are the *caller’s* keys: with the store held as an argument the
chain is resolved via `dol.inner_most_key` (alive store — no weakref
hole). Validate-the-target caveat (D4): the first argument must be an
s3dol store or a dol wrapper over one.

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

### s3dol.capabilities.handles(store)

The sibling store of `ObjectHandle`s: `handles(s)[k]`.

* **Return type:**
  [`BucketHandles`](#s3dol.capabilities.BucketHandles)

### s3dol.capabilities.in_flight_uploads(store)

The sibling mapping of in-flight multipart uploads:
`in_flight_uploads(s)[(key, upload_id)]`, and `del` aborts one.

* **Return type:**
  [`BucketInFlightUploads`](#s3dol.capabilities.BucketInFlightUploads)

### s3dol.capabilities.info(store)

The sibling store of `ObjectInfo`: `info(s)[k]`.

* **Return type:**
  [`BucketInfo`](#s3dol.capabilities.BucketInfo)

### s3dol.capabilities.listed_info(store)

The sibling store of `ObjectInfo` built from one paginated LIST:
`listed_info(s)[k]` (a lazy snapshot; see [`BucketListedInfo`](#s3dol.capabilities.BucketListedInfo)).

* **Return type:**
  [`BucketListedInfo`](#s3dol.capabilities.BucketListedInfo)

### s3dol.capabilities.prefixes(store)

The ‘directories’ one level under the store’s scope, \*\*relative to the
caller’s key space\*\* — one `ListObjectsV2(Delimiter='/')` reading
`CommonPrefixes` (which v0 parsed and then called from nowhere;
ADR-0009). Through a dol wrapper chain, the listing is rooted at the
caller’s scope (each prefix layer’s contribution) and results are mapped
back **outward** (`_key_of_id` per layer, innermost first — the inverse
walk `dol` does not provide; ADR-0011 D3). A wrapper whose codec cannot
express the scope raises — loud, not wrong.

* **Return type:**
  [`list`](https://docs.python.org/3/builtins/stdtypes.html#list)

### s3dol.capabilities.put_if_absent(store, key, value)

Write `value` at `key` only if nothing is there: `True` if written,
`False` if the key already existed (S3’s `412` to `If-None-Match: *`).

One atomic request, so two writers racing for a key get exactly one
`True` — unlike `key in store` followed by `store[key] = value`. A
free function (ADR-0011 D4): the key is the caller’s key, resolved through
the wrapper chain like [`delete_many()`](#s3dol.capabilities.delete_many)’s. The `value` is sent as the
wire value (bytes, or a ref): a value codec wrapped around the store is
**not** applied. Needs a provider with conditional writes, and
`s3:PutObject` permission. Other conflicts (S3 answers `409` while
another write to the key is in flight) propagate; retry them.

For write-once semantics on every `store[k] = v`, build the store with
`writes=s3dol.put_if_absent_writes()` instead.

* **Return type:**
  [`bool`](https://docs.python.org/3/builtins/functions.html#bool)

### s3dol.capabilities.sub(store, prefix)

A store scoped to `prefix`, **in the caller’s key space** (D3).

Two branches, deliberately different (each documented in the ADR):

- **unwrapped s3dol store**: `leaf._with(prefix=...)` — cheap, keeps
  server-side prefix pushdown, returns the same class;
- **dol-wrapped store**: composes `Pipe(filt_iter.prefixes(p),
  KeyCodecs.prefixed(p))` over the *outer* store (filter FIRST — the only
  safe composition, ADR-0006 §1), which preserves the user’s codecs but
  loses pushdown (a full scan filtered client-side; D8 closed this: the
  cheap path is the unwrapped branch) and returns a different type.

### s3dol.capabilities.urls(store, , expires_in=3600, client_method='get_object')

The sibling store of presigned URLs: `urls(s)[k]`.

* **Return type:**
  [`BucketUrls`](#s3dol.capabilities.BucketUrls)
