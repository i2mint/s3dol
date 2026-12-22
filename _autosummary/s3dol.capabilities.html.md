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

### Module Attributes

| [`MAX_USER_METADATA_BYTES`](#s3dol.capabilities.MAX_USER_METADATA_BYTES)   | S3's cap on the user metadata of one object, and on a single `CopyObject` source.   |
|----------------------------------------------------------------------------|-------------------------------------------------------------------------------------|
| [`MAX_ANNOTATION_BYTES`](#s3dol.capabilities.MAX_ANNOTATION_BYTES)      | S3's bounds on one annotation payload.                                              |
| [`MAX_OBJECT_TAGS`](#s3dol.capabilities.MAX_OBJECT_TAGS)           | S3's cap on tags per object.                                                        |

### Functions

| [`bucket_config`](#s3dol.capabilities.bucket_config)(store)                           | The store's bucket configuration as one mapping: `bucket_config(s)["lifecycle"]`, `["cors"]`, `["policy"]`, `["encryption"]`, .                                                                                         |
|-------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| [`delete_bucket`](#s3dol.capabilities.delete_bucket)(endpoint, name, \*[, force])     | Delete bucket `name`.                                                                                                                                                                                                   |
| [`delete_many`](#s3dol.capabilities.delete_many)(store, keys)                       | Bulk delete (ADR-0010 §2; a free function per ADR-0011 D4 — keyed + destructive + delegated is the census's data-destroying shape).                                                                                     |
| [`handles`](#s3dol.capabilities.handles)(store)                                 | The sibling store of `ObjectHandle`s: `handles(s)[k]`.                                                                                                                                                                  |
| [`in_flight_uploads`](#s3dol.capabilities.in_flight_uploads)(store)                       | The sibling mapping of in-flight multipart uploads: `in_flight_uploads(s)[(key, upload_id)]`, and `del` aborts one.                                                                                                     |
| [`info`](#s3dol.capabilities.info)(store)                                    | The sibling store of `ObjectInfo`: `info(s)[k]`.                                                                                                                                                                        |
| [`listed_info`](#s3dol.capabilities.listed_info)(store)                             | The sibling store of `ObjectInfo` built from one paginated LIST: `listed_info(s)[k]` (a lazy snapshot; see [`BucketListedInfo`](#s3dol.capabilities.BucketListedInfo)).                                          |
| [`object_annotations`](#s3dol.capabilities.object_annotations)(store)                      | Per-object annotations: `object_annotations(s)[key]` is a `MutableMapping[str, bytes]` of named payloads (1 byte to 1 MiB of \*\*UTF-8 text\*\*, up to 1,000 per object) attached to the object.                        |
| [`object_metadata`](#s3dol.capabilities.object_metadata)(store)                         | The sibling store of user metadata (`x-amz-meta-*`): `object_metadata(s)[key]` is that object's metadata as a `MutableMapping[str, str]`.                                                                               |
| [`object_tags`](#s3dol.capabilities.object_tags)(store)                             | The sibling store of object tags: `object_tags(s)[key]` is that object's tags as a `MutableMapping[str, str]`.                                                                                                          |
| [`object_versions`](#s3dol.capabilities.object_versions)(store, \*[, permanent_delete]) | The sibling mapping of object versions and delete markers: `object_versions(s)[(key, version_id)]`.                                                                                                                     |
| [`prefixes`](#s3dol.capabilities.prefixes)(store)                                | The 'directories' one level under the store's scope, \*\*relative to the caller's key space\*\* — one `ListObjectsV2(Delimiter='/')` reading `CommonPrefixes` (which v0 parsed and then called from nowhere; ADR-0009). |
| [`put_if_absent`](#s3dol.capabilities.put_if_absent)(store, key, value)               | Write `value` at `key` only if nothing is there: `True` if written, `False` if the key already existed (S3's `412` to `If-None-Match: *`).                                                                              |
| [`sub`](#s3dol.capabilities.sub)(store, prefix)                             | A store scoped to `prefix`, **in the caller's key space** (D3).                                                                                                                                                         |
| [`urls`](#s3dol.capabilities.urls)(store, \*[, expires_in, client_method])   | The sibling store of presigned URLs: `urls(s)[k]`.                                                                                                                                                                      |

### Classes

| [`BucketConfig`](#s3dol.capabilities.BucketConfig)(\*args[, specs, put_extra, ...])     | `name -> configuration` for the bucket's sub-resources; see [`s3dol.subresources`](s3dol.subresources.html.md#module-s3dol.subresources).   |
|----------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------|
| [`BucketHandles`](#s3dol.capabilities.BucketHandles)(bucket, \*[, connection, ...])      | `k -> ObjectHandle` (key bound at construction; zero round-trips).                                                                                           |
| [`BucketInFlightUploads`](#s3dol.capabilities.BucketInFlightUploads)(bucket, \*[, ...])          | In-flight multipart uploads as a mapping: `(key, upload_id) -> InFlightUpload`.                                                                              |
| [`BucketInfo`](#s3dol.capabilities.BucketInfo)(bucket, \*[, connection, prefix, ...]) | `k -> ObjectInfo` (one `HeadObject`).                                                                                                                        |
| [`BucketListedInfo`](#s3dol.capabilities.BucketListedInfo)(bucket, \*[, connection, ...])   | `k -> ObjectInfo` from the listing rows, not one `HeadObject` per key.                                                                                       |
| [`BucketObjectAnnotations`](#s3dol.capabilities.BucketObjectAnnotations)(bucket, \*[, ...])        | `key -> ObjectAnnotations`.                                                                                                                                  |
| [`BucketObjectMetadata`](#s3dol.capabilities.BucketObjectMetadata)(bucket, \*[, ...])           | `key -> ObjectMetadata`: the object's user metadata as a mutable mapping.                                                                                    |
| [`BucketObjectTags`](#s3dol.capabilities.BucketObjectTags)(bucket, \*[, connection, ...])   | `key -> ObjectTags`: the object's tags as a mutable mapping.                                                                                                 |
| [`BucketObjectVersions`](#s3dol.capabilities.BucketObjectVersions)(\*args[, permanent_delete])  | Object versions and delete markers: `(key, version_id) -> ObjectVersion`.                                                                                    |
| [`BucketUrls`](#s3dol.capabilities.BucketUrls)(\*args[, expires_in, client_method])   | `k -> presigned URL` (zero object requests; `None` when anonymous).                                                                                          |
| [`InFlightUpload`](#s3dol.capabilities.InFlightUpload)(key, upload_id[, initiated, ...])  | One multipart upload that was started and not completed or aborted.                                                                                          |
| [`ObjectAnnotations`](#s3dol.capabilities.ObjectAnnotations)(owner, key)                     | One object's annotations as a `MutableMapping[str, bytes]`, live against S3.                                                                                 |
| [`ObjectMetadata`](#s3dol.capabilities.ObjectMetadata)(owner, key)                        | One object's user metadata (`x-amz-meta-*`) as a `MutableMapping[str, str]`.                                                                                 |
| [`ObjectTags`](#s3dol.capabilities.ObjectTags)(owner, key)                            | One object's tags as a `MutableMapping[str, str]`, live against S3.                                                                                          |
| [`ObjectVersion`](#s3dol.capabilities.ObjectVersion)(key, version_id[, is_latest, ...])  | One version of an object, or a delete marker (`is_delete_marker`).                                                                                           |

### *class* s3dol.capabilities.BucketConfig(\*args, specs=(Subresource(name='lifecycle', get='get_bucket_lifecycle_configuration', put='put_bucket_lifecycle_configuration', put_param='LifecycleConfiguration', delete='delete_bucket_lifecycle', wrap=None, absent=frozenset({'NoSuchLifecycleConfiguration'}), put_extra=('TransitionDefaultMinimumObjectSize', ), put_drop=(), to_wire=None, from_wire=None), Subresource(name='cors', get='get_bucket_cors', put='put_bucket_cors', put_param='CORSConfiguration', delete='delete_bucket_cors', wrap=None, absent=frozenset({'NoSuchCORSConfiguration'}), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='policy', get='get_bucket_policy', put='put_bucket_policy', put_param='Policy', delete='delete_bucket_policy', wrap='Policy', absent=frozenset({'NoSuchBucketPolicy'}), put_extra=(), put_drop=(), to_wire=<function \_policy_to_wire>, from_wire=<function \_policy_from_wire>), Subresource(name='encryption', get='get_bucket_encryption', put='put_bucket_encryption', put_param='ServerSideEncryptionConfiguration', delete='delete_bucket_encryption', wrap='ServerSideEncryptionConfiguration', absent=frozenset({'ServerSideEncryptionConfigurationNotFoundError'}), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='tagging', get='get_bucket_tagging', put='put_bucket_tagging', put_param='Tagging', delete='delete_bucket_tagging', wrap=None, absent=frozenset({'NoSuchTagSet'}), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='website', get='get_bucket_website', put='put_bucket_website', put_param='WebsiteConfiguration', delete='delete_bucket_website', wrap=None, absent=frozenset({'NoSuchWebsiteConfiguration'}), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='public_access_block', get='get_public_access_block', put='put_public_access_block', put_param='PublicAccessBlockConfiguration', delete='delete_public_access_block', wrap='PublicAccessBlockConfiguration', absent=frozenset({'NoSuchPublicAccessBlockConfiguration'}), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='ownership_controls', get='get_bucket_ownership_controls', put='put_bucket_ownership_controls', put_param='OwnershipControls', delete='delete_bucket_ownership_controls', wrap='OwnershipControls', absent=frozenset({'OwnershipControlsNotFoundError'}), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='replication', get='get_bucket_replication', put='put_bucket_replication', put_param='ReplicationConfiguration', delete='delete_bucket_replication', wrap='ReplicationConfiguration', absent=frozenset({'ReplicationConfigurationNotFoundError'}), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='object_lock', get='get_object_lock_configuration', put='put_object_lock_configuration', put_param='ObjectLockConfiguration', delete=None, wrap='ObjectLockConfiguration', absent=frozenset({'ObjectLockConfigurationNotFoundError'}), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='versioning', get='get_bucket_versioning', put='put_bucket_versioning', put_param='VersioningConfiguration', delete=None, wrap=None, absent=frozenset(), put_extra=(), put_drop=('MFADelete', ), to_wire=None, from_wire=None), Subresource(name='logging', get='get_bucket_logging', put='put_bucket_logging', put_param='BucketLoggingStatus', delete=None, wrap=None, absent=frozenset(), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='accelerate', get='get_bucket_accelerate_configuration', put='put_bucket_accelerate_configuration', put_param='AccelerateConfiguration', delete=None, wrap=None, absent=frozenset(), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='request_payment', get='get_bucket_request_payment', put='put_bucket_request_payment', put_param='RequestPaymentConfiguration', delete=None, wrap=None, absent=frozenset(), put_extra=(), put_drop=(), to_wire=None, from_wire=None), Subresource(name='notification', get='get_bucket_notification_configuration', put='put_bucket_notification_configuration', put_param='NotificationConfiguration', delete=None, wrap=None, absent=frozenset(), put_extra=(), put_drop=(), to_wire=None, from_wire=None)), \*\*kwargs)

Bases: `_BucketBase`, [`SubresourceMapping`](s3dol.subresources.html.md#s3dol.subresources.SubresourceMapping)

`name -> configuration` for the bucket’s sub-resources; see
[`s3dol.subresources`](s3dol.subresources.html.md#module-s3dol.subresources). Zero requests until read.

### *class* s3dol.capabilities.BucketHandles(bucket, `*`, connection=None, prefix='', delimiter='/', reads=None, writes=None, on_missing_bucket='assume', strict_delete=False)

Bases: [`BucketCollection`](s3dol.base.html.md#s3dol.base.BucketCollection), `KvReader`

`k -> ObjectHandle` (key bound at construction; zero round-trips).

### *class* s3dol.capabilities.BucketInFlightUploads(bucket, `*`, connection=None, prefix='', delimiter='/', reads=None, writes=None, on_missing_bucket='assume', strict_delete=False)

Bases: `_PairKeyedListing`

In-flight multipart uploads as a mapping: `(key, upload_id) -> InFlightUpload`.

`ListMultipartUploads` is the iteration and `AbortMultipartUpload` is
`del`, so cleaning up orphaned uploads (the classic silent S3 bill) is
`for k in list(uploads): del uploads[k]`. A read-only mapping plus `del`:
an upload is started by writing a large value to the store, not by assignment
here. `del` of an upload that is gone (completed or already aborted) raises
`KeyError`; a refused abort (no `s3:AbortMultipartUpload` permission)
raises `AccessDenied`, never `KeyError`, so a cleanup loop cannot mistake
it for done.

### *class* s3dol.capabilities.BucketInfo(bucket, `*`, connection=None, prefix='', delimiter='/', reads=None, writes=None, on_missing_bucket='assume', strict_delete=False)

Bases: [`BucketCollection`](s3dol.base.html.md#s3dol.base.BucketCollection), `KvReader`

`k -> ObjectInfo` (one `HeadObject`).

### *class* s3dol.capabilities.BucketListedInfo(bucket, `*`, connection=None, prefix='', delimiter='/', reads=None, writes=None, on_missing_bucket='assume', strict_delete=False)

Bases: [`BucketCollection`](s3dol.base.html.md#s3dol.base.BucketCollection), `KvReader`

`k -> ObjectInfo` from the listing rows, not one `HeadObject` per key.

The first access (a lookup or an iteration) pages through `ListObjectsV2`
once and keeps `{key: ObjectInfo}` (`size`, `last_modified`, `etag`,
`storage_class`; `content_type` and the other HEAD-only fields stay
`None`). It is **lazy and a snapshot**: later writes are not seen; make a
new `listed_info(store)` to refresh. A whole-bucket ETag comparison costs
one LIST per 1000 keys.

### *class* s3dol.capabilities.BucketObjectAnnotations(bucket, `*`, connection=None, prefix='', delimiter='/', reads=None, writes=None, on_missing_bucket='assume', strict_delete=False)

Bases: [`BucketCollection`](s3dol.base.html.md#s3dol.base.BucketCollection), `KvReader`

`key -> ObjectAnnotations`. Zero requests until read. AWS only: gated on
`Capabilities.object_annotations` and on the client knowing the calls.

### *class* s3dol.capabilities.BucketObjectMetadata(bucket, `*`, connection=None, prefix='', delimiter='/', reads=None, writes=None, on_missing_bucket='assume', strict_delete=False)

Bases: [`BucketCollection`](s3dol.base.html.md#s3dol.base.BucketCollection), `KvReader`

`key -> ObjectMetadata`: the object’s user metadata as a mutable mapping.
Zero requests until it is read; see [`ObjectMetadata`](#s3dol.capabilities.ObjectMetadata) for what writing costs.

### *class* s3dol.capabilities.BucketObjectTags(bucket, `*`, connection=None, prefix='', delimiter='/', reads=None, writes=None, on_missing_bucket='assume', strict_delete=False)

Bases: [`BucketCollection`](s3dol.base.html.md#s3dol.base.BucketCollection), `KvReader`

`key -> ObjectTags`: the object’s tags as a mutable mapping.

Zero requests until the tags are read (the key is bound when you index).
Needs a provider with object tagging (`Capabilities.object_tagging`).

### *class* s3dol.capabilities.BucketObjectVersions(\*args, permanent_delete=False, \*\*kwargs)

Bases: `_PairKeyedListing`

Object versions and delete markers: `(key, version_id) -> ObjectVersion`.

`ListObjectVersions` is the iteration; `del` is `DeleteObject` with that
`VersionId`, which removes that version **permanently** (on a delete marker,
it brings the object back). Like the store’s own `del` it is idempotent: S3
answers 204 for a version that is not there. Iteration is metadata only; read a
version’s bytes with `s3dol.handles(s)[key].client` and `VersionId`. Needs a
provider with versioning (a bucket without it lists each key once, with version
id `"null"`).

**\`\`del\`\` is permanent and off by default**: build the mapping with
`object_versions(s, permanent_delete=True)` to enable it (the cleanup loop
that is harmless for in-flight uploads would, here, erase every version of
every object). An absent version is not an error (S3 answers 204), unlike
in-flight uploads. Governance or MFA-delete protected versions come back as
`AccessDenied`; there is no bypass option.

### *class* s3dol.capabilities.BucketUrls(\*args, expires_in=3600, client_method='get_object', \*\*kwargs)

Bases: [`BucketCollection`](s3dol.base.html.md#s3dol.base.BucketCollection), `KvReader`

`k -> presigned URL` (zero object requests; `None` when anonymous).
The canonical spelling of what `url_for` shims (ADR-0011 D3b).

### *class* s3dol.capabilities.InFlightUpload(key, upload_id, initiated=None, storage_class=None)

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

One multipart upload that was started and not completed or aborted.

### s3dol.capabilities.MAX_ANNOTATION_BYTES *= 1048576*

S3’s bounds on one annotation payload.

### s3dol.capabilities.MAX_OBJECT_TAGS *= 10*

S3’s cap on tags per object.

### s3dol.capabilities.MAX_USER_METADATA_BYTES *= 2048*

S3’s cap on the user metadata of one object, and on a single `CopyObject` source.

### *class* s3dol.capabilities.ObjectAnnotations(owner, key)

Bases: [`MutableMapping`](https://docs.python.org/3/library/collections.abc.html#collections.abc.MutableMapping)

One object’s annotations as a `MutableMapping[str, bytes]`, live against S3.

The first S3 feature that is a *nested store*: `annotations[key][name]` is the
named payload attached to `key`, so `store` stays the blobs and this is
what hangs off them (an embedding, a thumbnail, a transcript):

```default
ann = s3dol.object_annotations(store)["song.mp3"]
ann["embedding"] = vector_bytes
ann["embedding"]; list(ann); del ann["embedding"]
```

Each write is one `PutObjectAnnotation` (an atomic replace of that name; no
read-modify-write), a read of a name one `GetObjectAnnotation`, iteration
`ListObjectAnnotations` (all pages; `list(a)` also calls `len`, so it lists
twice: iterate with a loop to pay once). Payloads are 1 byte to 1 MiB, so an
empty payload is refused. A missing *annotation* is a `KeyError`; a missing
*object* is `S3Error` (so `.get` cannot hide it). Annotations are those of
the object’s latest version, and overwriting the object does not carry them over
in the fake (check your provider’s semantics before relying on it).

Annotations are new in S3 (botocore 1.44) and exist on AWS only (not on
directory buckets or Outposts; objects under SSE-C cannot carry them). S3 stores
**UTF-8 text** only (it answers 415 otherwise): the payload is checked here, and
binary data must be encoded first (Base64 is what AWS recommends). Names are 1 to
512 bytes and may not start with `aws` or `s3`. `VersionId` is not exposed:
these are the latest version’s annotations.

### *class* s3dol.capabilities.ObjectMetadata(owner, key)

Bases: [`MutableMapping`](https://docs.python.org/3/library/collections.abc.html#collections.abc.MutableMapping)

One object’s user metadata (`x-amz-meta-*`) as a `MutableMapping[str, str]`.

Reads are a `HeadObject`. **Writes copy the object onto itself**
(`CopyObject` with `MetadataDirective=REPLACE`), because S3 has no other
way to change metadata. So a write: costs a copy (time and, on some
providers, a request fee), is limited to objects of at most 5 GiB, is not
atomic in the sense that the copy is conditional on the ETag (and version) that
was read, so a concurrent change makes the write fail with `S3Error` instead
of being lost, gives
the object a new `LastModified` (and, on a versioned bucket, a new version:
the old one stays as a noncurrent version, so storage grows with each edit),
resets ACLs to the bucket default (tags are kept: a copy copies them), and
gives a multipart object a single-part ETag. Carried over explicitly: the
storage class, server-side encryption (SSE-S3 and KMS; SSE-C objects are not
supported), object-lock settings, and `Content-Type`, `Cache-Control`,
`Content-Disposition`, `Content-Encoding`, `Content-Language`,
`Expires`, `WebsiteRedirectLocation`. Over 5 GiB or over 2 KB of metadata
raises `ConfigurationError`. Keys are lower-cased by S3; values
are ASCII; the total is capped at about 2 KB by S3.

An object that does not exist raises `S3Error` (not `KeyError`), so
`.get(k)` cannot mistake a missing object for a missing key.

#### clear()

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### replace(metadata)

Make the object’s metadata exactly `metadata` (one self-copy).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### update(`[E]`\*\*F) → None.  Update D from mapping/iterable E and F.

If E present and has a .keys() method, does:     for k in E.keys(): D[k] = E[k]
If E present and lacks .keys() method, does:     for (k, v) in E: D[k] = v
In either case, this is followed by: for k, v in F.items(): D[k] = v

### *class* s3dol.capabilities.ObjectTags(owner, key)

Bases: [`MutableMapping`](https://docs.python.org/3/library/collections.abc.html#collections.abc.MutableMapping)

One object’s tags as a `MutableMapping[str, str]`, live against S3.

Every read is a `GetObjectTagging`. S3 only replaces the whole tag set, so
each write is a read-modify-write (`GetObjectTagging` then
`PutObjectTagging`): **not atomic**, a concurrent writer’s tag can be lost.
`update` and `replace` do one read-modify-write for the whole batch, and
`clear` one `DeleteObjectTagging`. At most `MAX_OBJECT_TAGS` (10) tags,
keys up to 128 and values up to 256 characters, none starting with `aws:`.
Tags are those of the object’s **latest version**.

An object that does not exist raises `S3Error` (not `KeyError`), so
`t.get(k)` and `t.pop(k, None)` cannot mistake a missing object for a
missing tag.

#### clear()

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### replace(tags)

Make the object’s tags exactly `tags` (one `PutObjectTagging`).

* **Return type:**
  [`None`](https://docs.python.org/3/builtins/constants.html#None)

#### update(`[E]`\*\*F) → None.  Update D from mapping/iterable E and F.

If E present and has a .keys() method, does:     for k in E.keys(): D[k] = E[k]
If E present and lacks .keys() method, does:     for (k, v) in E: D[k] = v
In either case, this is followed by: for k, v in F.items(): D[k] = v

### *class* s3dol.capabilities.ObjectVersion(key, version_id, is_latest=False, is_delete_marker=False, last_modified=None, size=None, etag=None, storage_class=None)

Bases: [`object`](https://docs.python.org/3/builtins/functions.html#object)

One version of an object, or a delete marker (`is_delete_marker`).

### s3dol.capabilities.bucket_config(store)

The store’s bucket configuration as one mapping: `bucket_config(s)["lifecycle"]`,
`["cors"]`, `["policy"]`, `["encryption"]`, … (see
[`s3dol.subresources`](s3dol.subresources.html.md#module-s3dol.subresources)). Writes change the *bucket*, not an object: they
need the matching `s3:Put...` permission and can lock you out (a bad policy)
or expose data (a public policy); nothing here second-guesses them.

* **Return type:**
  [`BucketConfig`](#s3dol.capabilities.BucketConfig)

### s3dol.capabilities.delete_bucket(endpoint, name, `*`, force=False)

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

### s3dol.capabilities.object_annotations(store)

Per-object annotations: `object_annotations(s)[key]` is a
`MutableMapping[str, bytes]` of named payloads (1 byte to 1 MiB of \*\*UTF-8
text\*\*, up to 1,000 per object) attached to the object. **AWS only** today (no S3-compatible
provider has them) and it needs a botocore that knows the calls; otherwise
`NotSupported`, with the reason.

* **Return type:**
  [`BucketObjectAnnotations`](#s3dol.capabilities.BucketObjectAnnotations)

### s3dol.capabilities.object_metadata(store)

The sibling store of user metadata (`x-amz-meta-*`): `object_metadata(s)[key]`
is that object’s metadata as a `MutableMapping[str, str]`. \*\*Writing it
copies the object onto itself\*\*; read the class docstring first.

* **Return type:**
  [`BucketObjectMetadata`](#s3dol.capabilities.BucketObjectMetadata)

### s3dol.capabilities.object_tags(store)

The sibling store of object tags: `object_tags(s)[key]` is that object’s
tags as a `MutableMapping[str, str]`.

* **Return type:**
  [`BucketObjectTags`](#s3dol.capabilities.BucketObjectTags)

### s3dol.capabilities.object_versions(store, `*`, permanent_delete=False)

The sibling mapping of object versions and delete markers:
`object_versions(s)[(key, version_id)]`. `del` removes one version
permanently and is refused unless `permanent_delete=True`.

* **Return type:**
  [`BucketObjectVersions`](#s3dol.capabilities.BucketObjectVersions)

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

### s3dol.capabilities.urls(store, `*`, expires_in=3600, client_method='get_object')

The sibling store of presigned URLs: `urls(s)[k]`.

* **Return type:**
  [`BucketUrls`](#s3dol.capabilities.BucketUrls)
