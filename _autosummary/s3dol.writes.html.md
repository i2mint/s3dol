# s3dol.writes

Write strategies (ADR-0005 §5): how `s[k] = v` reaches the wire.

A strategy is a callable `(client, bucket, key, value) -> None`, injected at
store construction — `__setitem__` stays `__setitem__`; *how* it uploads is
a constructor parameter. This is the answer to “infra-specific optimisation
without polluting the interface”: multipart is *transport*, not storage-model.

Strategies are frozen dataclasses, not closures, because every s3dol store
must pickle (ADR-0008 §6 / ADR-0012 D1) and a store carries its strategy.

Every non-`bytes` source routes through `upload_fileobj`/`TransferManager`,
never `PutObject` — so seekability is s3transfer’s problem, and the size
threshold is never consulted for a non-seekable source (where it is undecidable
anyway). Note `io.UnsupportedOperation` and botocore’s
`UnseekableStreamError` raise *before the request is built*, so they reach the
caller directly (they are not `ClientError``s and the error seam does not —
and must not — convert them to ``KeyError`).

Every strategy takes `content_type`: `"guess"` (the default: from the key’s
extension, so `k.mp3` lands as `audio/mpeg`; browser-active types such as
html/svg are never guessed), `None` (send none, as before
1.1), a fixed MIME string, or a `callable(key)`.

```pycon
>>> strategy = transfer_writes(multipart_threshold=16 * 2**20)
>>> import pickle; pickle.loads(pickle.dumps(strategy)) == strategy
True
```

### Module Attributes

| [`ContentTypeSpec`](#s3dol.writes.ContentTypeSpec)             | `"guess"` (from the key's extension), `None` (send nothing: S3 stores `binary/octet-stream`), a fixed MIME string, or a `callable(key) -> str | None` (module-level, so the store still pickles).   |
|------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| [`DEFAULT_MULTIPART_THRESHOLD`](#s3dol.writes.DEFAULT_MULTIPART_THRESHOLD) | boto3's own default multipart threshold (8 MiB).                                                                                                                                                    |

### Functions

| [`put_if_absent_writes`](#s3dol.writes.put_if_absent_writes)(\*\*kwargs)   | `BucketStore(..., writes=put_if_absent_writes())`: `s[k] = v` raises [`s3dol.KeyExists`](s3dol.html.md#s3dol.KeyExists) instead of overwriting.          |
|-------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| [`resolve_content_type`](#s3dol.writes.resolve_content_type)(spec, key)    | The `Content-Type` to send for `key`, or `None` to send none.                                                                                                                          |
| `simple_writes`(\*\*kwargs)                                                         |                                                                                                                                                                                        |
| [`transfer_writes`](#s3dol.writes.transfer_writes)(\*\*kwargs)        | Factory spelling of [`TransferWrites`](#s3dol.writes.TransferWrites) (the constructor-injection idiom of ADR-0005 §5: `BucketStore(..., writes=transfer_writes(...))`). |

### Classes

| [`IfAbsentWrites`](#s3dol.writes.IfAbsentWrites)([content_type])             | Write-once: every put sends `If-None-Match: *`, so S3 refuses (`412`, surfaced as [`s3dol.KeyExists`](s3dol.html.md#s3dol.KeyExists)) to overwrite a key that exists.   |
|---------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| [`SimpleWrites`](#s3dol.writes.SimpleWrites)([content_type])               | Everything through a single `PutObject` — refs are materialised in memory first.                                                                                                                      |
| [`TransferWrites`](#s3dol.writes.TransferWrites)([multipart_threshold, ...]) | The default: small in-memory values take a single `PutObject`; file objects and refs go through `upload_fileobj` (which goes multipart above the threshold, transparently).                           |
| [`WriteStrategy`](#s3dol.writes.WriteStrategy)(\*args, \*\*kwargs)          |                                                                                                                                                                                                       |

### s3dol.writes.ContentTypeSpec

`"guess"` (from the key’s extension), `None` (send
nothing: S3 stores `binary/octet-stream`), a fixed MIME string, or a
`callable(key) -> str | None` (module-level, so the store still pickles).

* **Type:**
  `content_type` spec

alias of [`str`](https://docs.python.org/3/builtins/stdtypes.html#str) | [`None`](https://docs.python.org/3/builtins/constants.html#None) | `Callable`[[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)], [`str`](https://docs.python.org/3/builtins/stdtypes.html#str) | [`None`](https://docs.python.org/3/builtins/constants.html#None)]

### s3dol.writes.DEFAULT_MULTIPART_THRESHOLD *= 8388608*

boto3’s own default multipart threshold (8 MiB).

### *class* s3dol.writes.IfAbsentWrites(content_type='guess')

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Write-once: every put sends `If-None-Match: *`, so S3 refuses
(`412`, surfaced as [`s3dol.KeyExists`](s3dol.html.md#s3dol.KeyExists)) to overwrite a key that
exists. The check and the write are one atomic request, which
`key in store` followed by `store[key] = value` is not.

Always a single `PutObject`: s3transfer’s upload path does not accept the
condition, so a non-`bytes` source is read into memory first (as
[`SimpleWrites`](#s3dol.writes.SimpleWrites) does) and the S3 cap of 5 GiB per `PutObject`
applies. Requires a provider that implements conditional writes
(AWS S3 since 2024-08; check yours).

#### if_absent *= True*

read by the in-memory fake (`s3dol.testing`) to honour the condition.

### *class* s3dol.writes.SimpleWrites(content_type='guess')

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

Everything through a single `PutObject` — refs are materialised in
memory first. For small-object workloads and providers with no multipart
at all (`Capabilities.multipart=False`).

### *class* s3dol.writes.TransferWrites(multipart_threshold=8388608, multipart_chunksize=8388608, max_concurrency=10, use_threads=True, content_type='guess')

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

The default: small in-memory values take a single `PutObject`; file
objects and refs go through `upload_fileobj` (which goes multipart above
the threshold, transparently). The overhead on small objects is one branch.

Providers that cap multipart parts (Scaleway: 1000 — see the preset’s
`Capabilities.max_multipart_parts`) may need a larger
`multipart_chunksize` for very large objects: parts ≈ size / chunksize.

### *class* s3dol.writes.WriteStrategy(\*args, \*\*kwargs)

Bases: [`Protocol`](https://docs.python.org/3/library/typing.html#typing.Protocol)

### s3dol.writes.put_if_absent_writes(\*\*kwargs)

`BucketStore(..., writes=put_if_absent_writes())`: `s[k] = v` raises
[`s3dol.KeyExists`](s3dol.html.md#s3dol.KeyExists) instead of overwriting.

* **Return type:**
  [`IfAbsentWrites`](#s3dol.writes.IfAbsentWrites)

### s3dol.writes.resolve_content_type(spec, key)

The `Content-Type` to send for `key`, or `None` to send none.

```pycon
>>> resolve_content_type("guess", "a/b.mp3")
'audio/mpeg'
>>> resolve_content_type("guess", "no_extension") is None
True
>>> resolve_content_type("guess", "a.json.gz")
'application/gzip'
>>> resolve_content_type("guess", "page.html") is None
True
>>> resolve_content_type(None, "a.mp3") is None
True
>>> resolve_content_type("text/csv", "a.mp3")
'text/csv'
>>> resolve_content_type(lambda k: "x/" + k, "a")
'x/a'
```

* **Return type:**
  [`Optional`](https://docs.python.org/3/library/typing.html#typing.Optional)[[`str`](https://docs.python.org/3/builtins/stdtypes.html#str)]

### s3dol.writes.transfer_writes(\*\*kwargs)

Factory spelling of [`TransferWrites`](#s3dol.writes.TransferWrites) (the constructor-injection
idiom of ADR-0005 §5: `BucketStore(..., writes=transfer_writes(...))`).

* **Return type:**
  [`TransferWrites`](#s3dol.writes.TransferWrites)
