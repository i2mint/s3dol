"""Keyed capabilities as sibling stores; non-keyed operations as free
functions (ADR-0011 D2/D3/D4).

A keyed capability is a Layer B ``KvReader`` over the **same key space** whose
``__getitem__`` returns the capability::

    BucketStore                     k -> bytes
    BucketHandles  s3dol.handles(s) k -> ObjectHandle
    BucketUrls     s3dol.urls(s)    k -> presigned URL (str) | None
    BucketInfo     s3dol.info(s)    k -> ObjectInfo (one HeadObject per key)
    BucketListedInfo  s3dol.listed_info(s)  k -> ObjectInfo (one LIST, a snapshot)

``__getitem__`` is the one thing `dol` maps correctly at every wrapper depth,
so sibling stores are correct *by construction*: no ``inner_most_key``, no
``wrapped_self``, no guard — immune to both the lost-reference hole (D1a) and
the non-``Store``-layer hole (D3a), the only form in ADR-0011 that is.

**The cost, stated plainly** (D2): a user who wraps the data store must wrap
the sibling in parallel::

    s = s3_store('bucket', prefix='p/')
    h = s3dol.handles(s)
    c = KeyCodecs.prefixed('x/')      # a user-applied key codec
    s2, h2 = c(s), c(h)               # wrap BOTH
    h2['f']                           # -> handle on 'p/x/f'; correct at any depth

The accessors therefore derive a sibling from an **unwrapped** store and
**raise** on a wrapped one, naming that remedy — s3dol will not guess a user's
codec chain (that is dol#10).

Free functions (D3) resolve keys with the store held as an argument (alive, so
no weakref registry is consulted). Per D3a they are *more* reliable than
methods, not reliable: a hand-rolled non-``Store`` passthrough layer in the
chain can still defeat the resolution — no docstring here claims "correct at
any wrapper depth"; only the sibling stores may claim that.
"""

from __future__ import annotations

from urllib.parse import urlsplit

from collections.abc import ItemsView, MutableMapping, ValuesView
from dataclasses import dataclass
from datetime import datetime
from typing import Iterable, Iterator, Optional

from dol.base import KvReader, Store as DolStore

from s3dol.base import (
    BucketCollection,
    ObjectHandle,
    ObjectInfo,
    _BucketBase,
    _EndpointBase,
    _presign,
)
from s3dol.subresources import S3_BUCKET_CONFIG, SubresourceMapping
from s3dol.errors import (
    BucketNotEmpty,
    BucketNotFound,
    ConfigurationError,
    CredentialsError,
    NotSupported,
    ObjectNotFound,
    S3Error,
    S3PartialFailure,
    code_of,
    is_precondition_failed,
    translate_s3_errors,
    translating_s3_errors,
)

# --------------------------------------------------------------------------- #
# The sibling capability stores (D2)
# --------------------------------------------------------------------------- #


class BucketHandles(BucketCollection, KvReader):
    """``k -> ObjectHandle`` (key bound at construction; zero round-trips)."""

    def __getitem__(self, k) -> ObjectHandle:
        return ObjectHandle(
            self.bucket,
            self._id_of_key(k),
            connection=self.connection,
            writes=self.writes,
            _store=self,
        )


class BucketUrls(BucketCollection, KvReader):
    """``k -> presigned URL`` (zero object requests; ``None`` when anonymous).
    The canonical spelling of what ``url_for`` shims (ADR-0011 D3b)."""

    def __init__(
        self, *args, expires_in: int = 3600, client_method: str = "get_object", **kwargs
    ):
        super().__init__(*args, **kwargs)
        self.expires_in = expires_in
        self.client_method = client_method

    def __getitem__(self, k) -> Optional[str]:
        return _presign(
            self.connection,
            bucket=self.bucket,
            key=self._id_of_key(k),
            expires_in=self.expires_in,
            client_method=self.client_method,
        )


class BucketInfo(BucketCollection, KvReader):
    """``k -> ObjectInfo`` (one ``HeadObject``)."""

    @translate_s3_errors(operation="HeadObject", key_arg="k")
    def __getitem__(self, k) -> ObjectInfo:
        _id = self._id_of_key(k)
        head = self.client.head_object(Bucket=self.bucket, Key=_id)
        self._mark_bucket_reachable()
        return ObjectInfo(
            key=_id,
            size=head.get("ContentLength"),
            last_modified=head.get("LastModified"),
            etag=head.get("ETag"),
            content_type=head.get("ContentType"),
            storage_class=head.get("StorageClass") or "STANDARD",
            restore_status=head.get("Restore"),
            version_id=head.get("VersionId"),
        )


@dataclass(frozen=True)
class InFlightUpload:
    """One multipart upload that was started and not completed or aborted."""

    key: str
    upload_id: str
    initiated: Optional[datetime] = None
    storage_class: Optional[str] = None


class _PairItems(ItemsView):
    """``items()`` from one listing (the inherited view would list again per key)."""

    def __iter__(self):
        for record in self._mapping._records():
            yield self._mapping._pair_of(record), record


class _PairValues(ValuesView):
    def __iter__(self):
        return iter(self._mapping._records())


class _PairKeyedListing(BucketCollection, KvReader):
    """A listing keyed by ``(key, id)`` pairs, read from one paginated S3 listing.

    The shared body of :class:`BucketInFlightUploads` and
    :class:`BucketObjectVersions`; a subclass names the S3 operation
    (``_operation``), the capability it needs (``_capability``), where its pages
    come from (``_op_pages``) and how a page row becomes a record
    (``_rows``/``_pair_of``). Keys are relative to the store's prefix. Iteration
    lists the live state each time. A lookup lists the rows under that key (the
    listing is the one call that returns every record kind), so keep it for a few keys; ``items()`` and ``values()``
    are one listing. No ``__len__``: a length is a full listing.
    """

    _operation: str
    _capability: str
    _noun: str
    _id_name = "id"

    def _op_pages(self, prefix: str):
        raise NotImplementedError

    def _rows(self, page: dict):
        """``(wire key, record-builder kwargs)`` for each row of a page."""
        raise NotImplementedError

    def _build(self, key: str, row: dict):
        raise NotImplementedError

    def _pair_of(self, record) -> tuple:
        raise NotImplementedError

    def _require_capability(self, operation: str) -> None:
        row = self._resolution().preset
        if row is not None and not getattr(row.capabilities, self._capability):
            raise NotSupported(
                f"{operation}: this provider has no {self._noun} "
                f"(preset {row.name!r}), so there is nothing to list or change."
            )

    def _records(self, *, key: Optional[str] = None) -> Iterator:
        self._require_capability(self._operation)
        prefix = self.prefix if key is None else self._id_of_key(key)
        with translating_s3_errors(self, operation=self._operation):
            for page in self._op_pages(prefix):
                self._mark_bucket_reachable()
                for _id, row in self._rows(page):
                    if key is not None and _id != prefix:
                        continue  # a prefix match, not this key
                    if _id == self.prefix:
                        continue  # the exact-prefix marker; see BucketCollection
                    yield self._build(self._key_of_id(_id), row)

    def __iter__(self) -> Iterator[tuple]:
        for record in self._records():
            yield self._pair_of(record)

    @classmethod
    def _split(cls, k) -> tuple:
        if not (
            isinstance(k, tuple) and len(k) == 2 and all(isinstance(x, str) for x in k)
        ):
            raise KeyError(f"keys are (key, {cls._id_name}) pairs; got {k!r}")
        return k

    def __getitem__(self, k):
        key, ident = self._split(k)
        for record in self._records(key=key):
            if self._pair_of(record)[1] == ident:
                return record
        raise KeyError(k)

    def __contains__(self, k) -> bool:
        try:
            self[k]
        except BucketNotFound:
            raise  # never a silent False (ADR-0004)
        except KeyError:
            return False
        return True

    def items(self):
        return _PairItems(self)

    def values(self):
        return _PairValues(self)

    def _delete(self, k, operation: str, call) -> None:
        """Shared ``del``: anonymous refused, capability checked, and no ``key=`` on
        the error seam, so a 403 is never turned into a KeyError by
        ``deny_means_absent`` (the item would stay, and keep billing)."""
        key, ident = self._split(k)
        self._refuse_anonymous_write(operation)
        self._require_capability(operation)
        try:
            with translating_s3_errors(self, operation=operation):
                call(self._id_of_key(key), ident)
        except ObjectNotFound:
            raise KeyError(k) from None


class BucketInFlightUploads(_PairKeyedListing):
    """In-flight multipart uploads as a mapping: ``(key, upload_id) -> InFlightUpload``.

    ``ListMultipartUploads`` is the iteration and ``AbortMultipartUpload`` is
    ``del``, so cleaning up orphaned uploads (the classic silent S3 bill) is
    ``for k in list(uploads): del uploads[k]``. A read-only mapping plus ``del``:
    an upload is started by writing a large value to the store, not by assignment
    here. ``del`` of an upload that is gone (completed or already aborted) raises
    ``KeyError``; a refused abort (no ``s3:AbortMultipartUpload`` permission)
    raises ``AccessDenied``, never ``KeyError``, so a cleanup loop cannot mistake
    it for done.
    """

    _operation = "ListMultipartUploads"
    _capability = "multipart"
    _noun = "multipart uploads"
    _id_name = "upload_id"

    def _op_pages(self, prefix):
        return self._op_list_uploads_pages(prefix=prefix)

    def _rows(self, page):
        return ((row["Key"], row) for row in page.get("Uploads", ()))

    def _build(self, key, row):
        return InFlightUpload(
            key=key,
            upload_id=row["UploadId"],
            initiated=row.get("Initiated"),
            storage_class=row.get("StorageClass"),
        )

    def _pair_of(self, record):
        return (record.key, record.upload_id)

    def __delitem__(self, k) -> None:
        self._delete(k, "AbortMultipartUpload", self._op_abort_upload)


#: The ``HeadObject`` fields a self-copy must carry over, or REPLACE would reset them.
_HEAD_TO_COPY_FIELDS = (
    "StorageClass",
    "ServerSideEncryption",
    "SSEKMSKeyId",
    "BucketKeyEnabled",
    "ObjectLockMode",
    "ObjectLockRetainUntilDate",
    "ObjectLockLegalHoldStatus",
    "ContentType",
    "CacheControl",
    "ContentDisposition",
    "ContentEncoding",
    "ContentLanguage",
    "Expires",
    "WebsiteRedirectLocation",
)


#: S3's cap on the user metadata of one object, and on a single ``CopyObject`` source.
MAX_USER_METADATA_BYTES = 2048
MAX_COPY_SOURCE_BYTES = 5 * 2**30


class ObjectMetadata(MutableMapping):
    """One object's user metadata (``x-amz-meta-*``) as a ``MutableMapping[str, str]``.

    Reads are a ``HeadObject``. **Writes copy the object onto itself**
    (``CopyObject`` with ``MetadataDirective=REPLACE``), because S3 has no other
    way to change metadata. So a write: costs a copy (time and, on some
    providers, a request fee), is limited to objects of at most 5 GiB, is not
    atomic in the sense that the copy is conditional on the ETag (and version) that
    was read, so a concurrent change makes the write fail with ``S3Error`` instead
    of being lost, gives
    the object a new ``LastModified`` (and, on a versioned bucket, a new version:
    the old one stays as a noncurrent version, so storage grows with each edit),
    resets ACLs to the bucket default (tags are kept: a copy copies them), and
    gives a multipart object a single-part ETag. Carried over explicitly: the
    storage class, server-side encryption (SSE-S3 and KMS; SSE-C objects are not
    supported), object-lock settings, and ``Content-Type``, ``Cache-Control``,
    ``Content-Disposition``, ``Content-Encoding``, ``Content-Language``,
    ``Expires``, ``WebsiteRedirectLocation``. Over 5 GiB or over 2 KB of metadata
    raises ``ConfigurationError``. Keys are lower-cased by S3; values
    are ASCII; the total is capped at about 2 KB by S3.

    An object that does not exist raises ``S3Error`` (not ``KeyError``), so
    ``.get(k)`` cannot mistake a missing object for a missing key.
    """

    def __init__(self, owner: "BucketObjectMetadata", key: str):
        self._owner = owner
        self._key = key
        self._id = owner._id_of_key(key)

    def __repr__(self):
        return f"{type(self).__name__}({self._key!r})"

    def _load(self) -> dict:
        return self._owner._get_metadata(self._id, self._key)

    @staticmethod
    def _check(metadata: dict) -> dict:
        out = {}
        for k, v in metadata.items():
            if not (isinstance(k, str) and isinstance(v, str) and k):
                raise TypeError(f"Metadata is non-empty str -> str; got {k!r}: {v!r}.")
            if not (k.isascii() and v.isascii()) or not (k + v).isprintable():
                raise ConfigurationError(
                    f"S3 user metadata must be printable ASCII; got {k!r}: {v!r}."
                )
            if any(c in k for c in ' :()<>@,;\\"/[]?={}\t') or k != k.strip():
                raise ConfigurationError(
                    f"{k!r} is not usable as an HTTP header name (x-amz-meta-{k})."
                )
            if k.lower() in out:
                raise ConfigurationError(
                    f"Metadata keys are case-insensitive; {k!r} collides with another key."
                )
            out[k.lower()] = v.strip()
        if sum(len(k) + len(v) for k, v in out.items()) > MAX_USER_METADATA_BYTES:
            raise ConfigurationError(
                f"S3 user metadata is capped at {MAX_USER_METADATA_BYTES} bytes."
            )
        return out

    def __getitem__(self, k):
        return self._load()[k.lower() if isinstance(k, str) else k]

    def __iter__(self):
        return iter(self._load())

    def __len__(self):
        return len(self._load())

    def __contains__(self, k):
        return isinstance(k, str) and k.lower() in self._load()

    def __setitem__(self, k, v):
        self.update({k: v})

    def __delitem__(self, k):
        metadata = self._load()
        del metadata[k.lower() if isinstance(k, str) else k]
        self.replace(metadata)

    def update(self, *args, **kwargs):
        head = self._owner._head(self._id, self._key)
        metadata = dict(head.get("Metadata") or {})
        before = dict(metadata)
        metadata.update(self._check(dict(*args, **kwargs)))
        if metadata != before:
            self._owner._put_metadata(self._id, self._key, metadata, head)

    def replace(self, metadata) -> None:
        """Make the object's metadata exactly ``metadata`` (one self-copy)."""
        self._owner._put_metadata(self._id, self._key, self._check(dict(metadata)))

    def clear(self) -> None:
        self.replace({})


class BucketObjectMetadata(BucketCollection, KvReader):
    """``key -> ObjectMetadata``: the object's user metadata as a mutable mapping.
    Zero requests until it is read; see :class:`ObjectMetadata` for what writing costs."""

    def __getitem__(self, k) -> ObjectMetadata:
        return ObjectMetadata(self, k)

    def _head(self, _id: str, key: str) -> dict:
        # No ``key=``: deny_means_absent must not hide a real object (see object_tags).
        try:
            with translating_s3_errors(self, operation="HeadObject"):
                head = self._op_head_object(_id)
        except ObjectNotFound:
            raise S3Error(f"HeadObject: no object {key!r}") from None
        self._mark_bucket_reachable()
        return head

    def _get_metadata(self, _id: str, key: str) -> dict:
        return dict(self._head(_id, key).get("Metadata") or {})

    def _put_metadata(
        self, _id: str, key: str, metadata: dict, head: Optional[dict] = None
    ) -> None:
        self._refuse_anonymous_write("CopyObject")
        if head is None:
            head = self._head(_id, key)
        if (head.get("ContentLength") or 0) > MAX_COPY_SOURCE_BYTES:
            raise ConfigurationError(
                f"{key!r} is over 5 GiB, which S3 cannot copy onto itself, so its "
                f"metadata cannot be changed in place."
            )
        if head.get("SSECustomerAlgorithm"):
            raise NotSupported(
                f"{key!r} uses SSE-C: s3dol cannot copy it without the customer key."
            )
        carried = {f: head[f] for f in _HEAD_TO_COPY_FIELDS if head.get(f)}
        from botocore.exceptions import ClientError

        try:
            with translating_s3_errors(self, operation="CopyObject"):
                try:
                    self._op_replace_metadata(
                        _id,
                        metadata,
                        carried,
                        source_etag=head.get("ETag"),
                        source_version=head.get("VersionId"),
                    )
                except ClientError as error:
                    if is_precondition_failed(error):
                        raise S3Error(
                            f"CopyObject: {key!r} changed since its metadata was read; "
                            f"nothing was written. Read it again and retry."
                        ) from error
                    raise
        except ObjectNotFound:
            raise S3Error(f"CopyObject: no object {key!r}") from None
        self._mark_bucket_reachable()


#: S3's bounds on one annotation payload.
MAX_ANNOTATION_BYTES = 2**20


class ObjectAnnotations(MutableMapping):
    """One object's annotations as a ``MutableMapping[str, bytes]``, live against S3.

    The first S3 feature that is a *nested store*: ``annotations[key][name]`` is the
    named payload attached to ``key``, so ``store`` stays the blobs and this is
    what hangs off them (an embedding, a thumbnail, a transcript)::

        ann = s3dol.object_annotations(store)["song.mp3"]
        ann["embedding"] = vector_bytes
        ann["embedding"]; list(ann); del ann["embedding"]

    Each write is one ``PutObjectAnnotation`` (an atomic replace of that name; no
    read-modify-write), a read of a name one ``GetObjectAnnotation``, iteration
    ``ListObjectAnnotations`` (all pages; ``list(a)`` also calls ``len``, so it lists
    twice: iterate with a loop to pay once). Payloads are 1 byte to 1 MiB, so an
    empty payload is refused. A missing *annotation* is a ``KeyError``; a missing
    *object* is ``S3Error`` (so ``.get`` cannot hide it). Annotations are those of
    the object's latest version, and overwriting the object does not carry them over
    in the fake (check your provider's semantics before relying on it).

    Annotations are new in S3 (botocore 1.44) and exist on AWS only (not on
    directory buckets or Outposts; objects under SSE-C cannot carry them). S3 stores
    **UTF-8 text** only (it answers 415 otherwise): the payload is checked here, and
    binary data must be encoded first (Base64 is what AWS recommends). Names are 1 to
    512 bytes and may not start with ``aws`` or ``s3``. ``VersionId`` is not exposed:
    these are the latest version's annotations.
    """

    def __init__(self, owner: "BucketObjectAnnotations", key: str):
        self._owner = owner
        self._key = key
        self._id = owner._id_of_key(key)

    def __repr__(self):
        return f"{type(self).__name__}({self._key!r})"

    @staticmethod
    def _check_name(name) -> str:
        if not (isinstance(name, str) and name):
            raise TypeError(f"Annotation names are non-empty str; got {name!r}.")
        if len(name.encode("utf-8")) > 512 or name.lower().startswith(("aws", "s3")):
            raise ConfigurationError(
                f"Invalid annotation name {name!r}: 1 to 512 bytes of UTF-8, not "
                f"starting with 'aws' or 's3'."
            )
        return name

    def __getitem__(self, name):
        return self._owner._get_annotation(self._id, self._key, name)

    def __iter__(self):
        return iter(self._owner._list_annotations(self._id, self._key))

    def __len__(self):
        return len(self._owner._list_annotations(self._id, self._key))

    def __contains__(self, name):
        return isinstance(name, str) and self._owner._has_annotation(
            self._id, self._key, name
        )

    def __setitem__(self, name, payload):
        self._check_name(name)
        if not isinstance(payload, (bytes, bytearray, memoryview)):
            raise TypeError(
                f"Annotation payloads are bytes; got {type(payload).__name__}."
            )
        payload = bytes(payload)
        if not 1 <= len(payload) <= MAX_ANNOTATION_BYTES:
            raise ConfigurationError(
                f"An annotation payload is 1 byte to 1 MiB; got {len(payload)} bytes."
            )
        try:
            payload.decode("utf-8")
        except UnicodeDecodeError:
            raise ConfigurationError(
                "S3 annotation payloads must be valid UTF-8 text; encode binary data "
                "first (e.g. base64.b64encode)."
            ) from None
        self._owner._put_annotation(self._id, self._key, name, payload)

    def __delitem__(self, name):
        self._check_name(name)
        if not self._owner._has_annotation(self._id, self._key, name):
            raise KeyError(name)
        self._owner._delete_annotation(self._id, self._key, name)


class BucketObjectAnnotations(BucketCollection, KvReader):
    """``key -> ObjectAnnotations``. Zero requests until read. AWS only: gated on
    ``Capabilities.object_annotations`` and on the client knowing the calls."""

    def __getitem__(self, k) -> ObjectAnnotations:
        return ObjectAnnotations(self, k)

    def _require_annotations(self, operation: str) -> None:
        row = self._resolution().preset
        host = urlsplit(self._endpoint_label() or "").hostname or ""
        on_aws = host.endswith((".amazonaws.com", ".amazonaws.com.cn"))
        if (
            row is not None
            and not row.capabilities.object_annotations
            and not on_aws  # an explicit regional/FIPS/VPC AWS endpoint resolves generic
        ):
            raise NotSupported(
                f"{operation}: object annotations exist on AWS only; this provider "
                f"(preset {row.name!r}) does not have them."
            )
        if not self._op_has_annotations():
            raise NotSupported(
                f"{operation}: the installed botocore has no object-annotation calls; "
                f"upgrade boto3/botocore to a release that includes "
                f"PutObjectAnnotation."
            )

    def _call(self, operation: str, key: str, fn, *args, write: bool = False):
        if write:
            self._refuse_anonymous_write(operation)
        self._require_annotations(operation)
        # no ``key=``: a refused call must not read as an absent object (deny_means_absent)
        try:
            with translating_s3_errors(self, operation=operation):
                result = fn(*args)
        except ObjectNotFound:
            raise S3Error(f"{operation}: no object {key!r}") from None
        self._mark_bucket_reachable()
        return result

    def _list_annotations(self, _id, key) -> list:
        return self._call("ListObjectAnnotations", key, self._op_list_annotations, _id)

    def _has_annotation(self, _id, key, name) -> bool:
        return name in self._call(
            "ListObjectAnnotations", key, self._op_list_annotations, _id, name
        )

    def _get_annotation(self, _id, key, name) -> bytes:
        from botocore.exceptions import ClientError

        def fetch(*args):
            try:
                return self._op_get_annotation(*args)
            except ClientError as error:
                if code_of(error) == "NoSuchAnnotation":
                    raise _NoAnnotation(name) from None
                raise

        try:
            return self._call("GetObjectAnnotation", key, fetch, _id, name)
        except _NoAnnotation:
            raise KeyError(name) from None

    def _put_annotation(self, _id, key, name, payload) -> None:
        self._call(
            "PutObjectAnnotation",
            key,
            self._op_put_annotation,
            _id,
            name,
            payload,
            write=True,
        )

    def _delete_annotation(self, _id, key, name) -> None:
        self._call(
            "DeleteObjectAnnotation",
            key,
            self._op_delete_annotation,
            _id,
            name,
            write=True,
        )


class _NoAnnotation(Exception):
    """Internal: the named annotation is absent (becomes ``KeyError`` at the edge)."""


class BucketConfig(_BucketBase, SubresourceMapping):
    """``name -> configuration`` for the bucket's sub-resources; see
    :mod:`s3dol.subresources`. Zero requests until read."""

    def __init__(self, *args, specs=S3_BUCKET_CONFIG, **kwargs):
        _BucketBase.__init__(self, *args, **kwargs)
        self._init_mapping(specs)

    def _init_mapping(self, specs) -> None:
        SubresourceMapping.__init__(
            self,
            specs,
            self._op_subresource,
            is_absent=self._error_means_absent,
            guard_write=self._refuse_anonymous_write,
            wrap_errors=lambda operation: translating_s3_errors(
                self, operation=operation
            ),
        )

    @staticmethod
    def _error_means_absent(error, spec) -> bool:
        return code_of(error) in spec.absent

    _MAPPING_STATE = (
        "_specs",
        "_call_raw",
        "_is_absent",
        "_guard_write",
        "_wrap_errors",
    )

    def __getstate__(self):
        state = _BucketBase.__getstate__(self)
        for name in self._MAPPING_STATE:
            state.pop(name, None)  # closures over self: rebuilt on load
        state["_cfg_specs"] = tuple(self._specs.values())
        return state

    def __setstate__(self, state):
        state = dict(state)
        specs = state.pop("_cfg_specs")
        _BucketBase.__setstate__(self, state)
        self._init_mapping(specs)


#: S3's cap on tags per object.
MAX_OBJECT_TAGS = 10


class ObjectTags(MutableMapping):
    """One object's tags as a ``MutableMapping[str, str]``, live against S3.

    Every read is a ``GetObjectTagging``. S3 only replaces the whole tag set, so
    each write is a read-modify-write (``GetObjectTagging`` then
    ``PutObjectTagging``): **not atomic**, a concurrent writer's tag can be lost.
    ``update`` and ``replace`` do one read-modify-write for the whole batch, and
    ``clear`` one ``DeleteObjectTagging``. At most ``MAX_OBJECT_TAGS`` (10) tags,
    keys up to 128 and values up to 256 characters, none starting with ``aws:``.
    Tags are those of the object's **latest version**.

    An object that does not exist raises ``S3Error`` (not ``KeyError``), so
    ``t.get(k)`` and ``t.pop(k, None)`` cannot mistake a missing object for a
    missing tag.
    """

    def __init__(self, owner: "BucketObjectTags", key: str):
        self._owner = owner
        self._key = key
        self._id = owner._id_of_key(key)

    def __repr__(self):
        return f"{type(self).__name__}({self._key!r})"

    def _load(self) -> dict:
        return self._owner._get_tags(self._id, self._key)

    def _check(self, tags: dict) -> dict:
        if len(tags) > MAX_OBJECT_TAGS:
            raise ConfigurationError(
                f"An S3 object takes at most {MAX_OBJECT_TAGS} tags; got {len(tags)}."
            )
        for k, v in tags.items():
            if not (isinstance(k, str) and isinstance(v, str)):
                raise TypeError(f"Tags are str -> str; got {k!r}: {v!r}.")
            if not (1 <= len(k) <= 128 and len(v) <= 256) or k.lower().startswith(
                "aws:"
            ):
                raise ConfigurationError(
                    f"Invalid tag {k!r}: keys are 1-128 characters and may not start "
                    f"with 'aws:'; values are at most 256 characters."
                )
        return tags

    def __getitem__(self, k):
        return self._load()[k]

    def __iter__(self):
        return iter(self._load())

    def __len__(self):
        return len(self._load())

    def __contains__(self, k):
        return k in self._load()

    def __setitem__(self, k, v):
        self.update({k: v})

    def __delitem__(self, k):
        tags = self._load()
        del tags[k]
        self.replace(tags)

    def update(self, *args, **kwargs):
        tags = self._load()
        before = dict(tags)
        tags.update(*args, **kwargs)
        if tags != before:
            self.replace(tags)

    def replace(self, tags) -> None:
        """Make the object's tags exactly ``tags`` (one ``PutObjectTagging``)."""
        self._owner._put_tags(self._id, self._check(dict(tags)))

    def clear(self) -> None:
        self._owner._put_tags(self._id, {})


class BucketObjectTags(BucketCollection, KvReader):
    """``key -> ObjectTags``: the object's tags as a mutable mapping.

    Zero requests until the tags are read (the key is bound when you index).
    Needs a provider with object tagging (``Capabilities.object_tagging``).
    """

    def __getitem__(self, k) -> ObjectTags:
        return ObjectTags(self, k)

    def _require_tagging(self, operation: str) -> None:
        row = self._resolution().preset
        if row is not None and not row.capabilities.object_tagging:
            raise NotSupported(
                f"{operation}: this provider has no object tagging (preset {row.name!r})."
            )

    def _get_tags(self, _id: str, key: str) -> dict:
        self._require_tagging("GetObjectTagging")
        # No ``key=``: ``s3:GetObjectTagging`` is its own permission, and
        # deny_means_absent must not make an existing object look missing.
        try:
            with translating_s3_errors(self, operation="GetObjectTagging"):
                tags = self._op_get_tags(_id)
        except ObjectNotFound:
            # not a KeyError: the Mapping defaults (get, pop) would swallow it
            raise S3Error(f"GetObjectTagging: no object {key!r}") from None
        self._mark_bucket_reachable()
        return tags

    def _put_tags(self, _id: str, tags: dict) -> None:
        self._refuse_anonymous_write("PutObjectTagging")
        self._require_tagging("PutObjectTagging")
        # no ``key=``: a refused write must not read as an absent key (deny_means_absent)
        with translating_s3_errors(self, operation="PutObjectTagging"):
            if tags:
                self._op_put_tags(_id, tags)
            else:
                self._op_delete_tags(_id)
        self._mark_bucket_reachable()


@dataclass(frozen=True)
class ObjectVersion:
    """One version of an object, or a delete marker (``is_delete_marker``)."""

    key: str
    version_id: str
    is_latest: bool = False
    is_delete_marker: bool = False
    last_modified: Optional[datetime] = None
    size: Optional[int] = None
    etag: Optional[str] = None
    storage_class: Optional[str] = None


class BucketObjectVersions(_PairKeyedListing):
    """Object versions and delete markers: ``(key, version_id) -> ObjectVersion``.

    ``ListObjectVersions`` is the iteration; ``del`` is ``DeleteObject`` with that
    ``VersionId``, which removes that version **permanently** (on a delete marker,
    it brings the object back). Like the store's own ``del`` it is idempotent: S3
    answers 204 for a version that is not there. Iteration is metadata only; read a
    version's bytes with ``s3dol.handles(s)[key].client`` and ``VersionId``. Needs a
    provider with versioning (a bucket without it lists each key once, with version
    id ``"null"``).

    **``del`` is permanent and off by default**: build the mapping with
    ``object_versions(s, permanent_delete=True)`` to enable it (the cleanup loop
    that is harmless for in-flight uploads would, here, erase every version of
    every object). An absent version is not an error (S3 answers 204), unlike
    in-flight uploads. Governance or MFA-delete protected versions come back as
    ``AccessDenied``; there is no bypass option.
    """

    def __init__(self, *args, permanent_delete: bool = False, **kwargs):
        super().__init__(*args, **kwargs)
        self.permanent_delete = permanent_delete

    _operation = "ListObjectVersions"
    _capability = "versioning"
    _noun = "object versions"
    _id_name = "version_id"

    def _op_pages(self, prefix):
        return self._op_list_versions_pages(prefix=prefix)

    def _rows(self, page):
        for row in page.get("Versions", ()):
            yield row["Key"], {**row, "_marker": False}
        for row in page.get("DeleteMarkers", ()):
            yield row["Key"], {**row, "_marker": True}

    def _build(self, key, row):
        return ObjectVersion(
            key=key,
            version_id=row["VersionId"],
            is_latest=bool(row.get("IsLatest")),
            is_delete_marker=row["_marker"],
            last_modified=row.get("LastModified"),
            size=row.get("Size"),
            etag=row.get("ETag"),
            storage_class=row.get("StorageClass"),
        )

    def _pair_of(self, record):
        return (record.key, record.version_id)

    def __delitem__(self, k) -> None:
        if not self.permanent_delete:
            raise NotSupported(
                "Removing an object version is permanent: build the mapping with "
                "s3dol.object_versions(store, permanent_delete=True) to allow it."
            )
        self._delete(k, "DeleteObject (VersionId)", self._op_delete_version)


# --------------------------------------------------------------------------- #
# The accessors: derive a sibling from an UNWRAPPED store; refuse a wrapped one
# --------------------------------------------------------------------------- #

_PARALLEL_WRAP_REMEDY = (
    "derive the sibling from the *unwrapped* store and apply the same "
    "wrapper to both:  s2, sib2 = codec(s), codec(s3dol.{fn}(s)). "
    "s3dol will not guess your codec chain (that is dol#10)."
)


def _leaf_of(store, *, fn: str) -> _BucketBase:
    if isinstance(store, _BucketBase):
        return store
    if isinstance(store, DolStore):
        raise ConfigurationError(
            f"s3dol.{fn}() needs an unwrapped s3dol store, but got a dol "
            f"wrapper ({type(store).__name__}). Returning an unwrapped "
            f"sibling here would silently ignore your key/value transforms — "
            f"instead, {_PARALLEL_WRAP_REMEDY.format(fn=fn)}"
        )
    raise ConfigurationError(
        f"s3dol.{fn}() takes an s3dol bucket store; got {type(store).__name__}."
    )


class BucketListedInfo(BucketCollection, KvReader):
    """``k -> ObjectInfo`` from the listing rows, not one ``HeadObject`` per key.

    The first access (a lookup or an iteration) pages through ``ListObjectsV2``
    once and keeps ``{key: ObjectInfo}`` (``size``, ``last_modified``, ``etag``,
    ``storage_class``; ``content_type`` and the other HEAD-only fields stay
    ``None``). It is **lazy and a snapshot**: later writes are not seen; make a
    new ``listed_info(store)`` to refresh. A whole-bucket ETag comparison costs
    one LIST per 1000 keys.
    """

    def _snapshot(self) -> dict:
        snapshot = self.__dict__.get("_listed")
        if snapshot is None:
            snapshot = {}
            with translating_s3_errors(self, operation="ListObjectsV2"):
                for page in self._op_list_pages():
                    self._mark_bucket_reachable()
                    for entry in page.get("Contents", ()):
                        _id = entry["Key"]
                        if _id == self.prefix:
                            continue  # the exact-prefix marker; see BucketCollection
                        snapshot[self._key_of_id(_id)] = ObjectInfo(
                            key=_id,
                            size=entry.get("Size"),
                            last_modified=entry.get("LastModified"),
                            etag=entry.get("ETag"),
                            storage_class=entry.get("StorageClass") or "STANDARD",
                        )
            self.__dict__["_listed"] = snapshot
        return snapshot

    def __getitem__(self, k) -> ObjectInfo:
        try:
            return self._snapshot()[k]
        except KeyError:
            raise ObjectNotFound(f"listed_info: no key {k!r} in the listing") from None

    def __iter__(self) -> Iterator[str]:
        return iter(self._snapshot())

    def __contains__(self, k) -> bool:
        return k in self._snapshot()

    def __getstate__(self):
        state = super().__getstate__()
        state.pop("_listed", None)
        return state


def handles(store) -> BucketHandles:
    """The sibling store of :class:`ObjectHandle`\\ s: ``handles(s)[k]``."""
    return _leaf_of(store, fn="handles")._make_sibling("handles")


def urls(
    store, *, expires_in: int = 3600, client_method: str = "get_object"
) -> BucketUrls:
    """The sibling store of presigned URLs: ``urls(s)[k]``."""
    return _leaf_of(store, fn="urls")._make_sibling(
        "urls", expires_in=expires_in, client_method=client_method
    )


def info(store) -> BucketInfo:
    """The sibling store of :class:`ObjectInfo`: ``info(s)[k]``."""
    return _leaf_of(store, fn="info")._make_sibling("info")


def in_flight_uploads(store) -> BucketInFlightUploads:
    """The sibling mapping of in-flight multipart uploads:
    ``in_flight_uploads(s)[(key, upload_id)]``, and ``del`` aborts one."""
    return _leaf_of(store, fn="in_flight_uploads")._make_sibling("in_flight_uploads")


def object_annotations(store) -> "BucketObjectAnnotations":
    """Per-object annotations: ``object_annotations(s)[key]`` is a
    ``MutableMapping[str, bytes]`` of named payloads (1 byte to 1 MiB of **UTF-8
    text**, up to 1,000 per object) attached to the object. **AWS only** today (no S3-compatible
    provider has them) and it needs a botocore that knows the calls; otherwise
    ``NotSupported``, with the reason."""
    return _leaf_of(store, fn="object_annotations")._make_sibling("object_annotations")


def bucket_config(store) -> "BucketConfig":
    """The store's bucket configuration as one mapping: ``bucket_config(s)["lifecycle"]``,
    ``["cors"]``, ``["policy"]``, ``["encryption"]``, ... (see
    :mod:`s3dol.subresources`). Writes change the *bucket*, not an object: they
    need the matching ``s3:Put...`` permission and can lock you out (a bad policy)
    or expose data (a public policy); nothing here second-guesses them."""
    return _leaf_of(store, fn="bucket_config")._make_sibling("bucket_config")


def object_metadata(store) -> BucketObjectMetadata:
    """The sibling store of user metadata (``x-amz-meta-*``): ``object_metadata(s)[key]``
    is that object's metadata as a ``MutableMapping[str, str]``. **Writing it
    copies the object onto itself**; read the class docstring first."""
    return _leaf_of(store, fn="object_metadata")._make_sibling("object_metadata")


def object_tags(store) -> BucketObjectTags:
    """The sibling store of object tags: ``object_tags(s)[key]`` is that object's
    tags as a ``MutableMapping[str, str]``."""
    return _leaf_of(store, fn="object_tags")._make_sibling("object_tags")


def object_versions(store, *, permanent_delete: bool = False) -> BucketObjectVersions:
    """The sibling mapping of object versions and delete markers:
    ``object_versions(s)[(key, version_id)]``. ``del`` removes one version
    permanently and is refused unless ``permanent_delete=True``."""
    return _leaf_of(store, fn="object_versions")._make_sibling(
        "object_versions", permanent_delete=permanent_delete
    )


def listed_info(store) -> BucketListedInfo:
    """The sibling store of :class:`ObjectInfo` built from one paginated LIST:
    ``listed_info(s)[k]`` (a lazy snapshot; see :class:`BucketListedInfo`)."""
    return _leaf_of(store, fn="listed_info")._make_sibling("listed_info")


# --------------------------------------------------------------------------- #
# Free functions (D3/D4)
# --------------------------------------------------------------------------- #


def _outward_key_chain(store) -> list:
    """The wrapper layers outermost-first, ending at the s3dol leaf.
    Refuses (rather than guesses) on a non-``Store`` middle layer — D3a's
    documented hole."""
    chain = [store]
    current = store
    while not isinstance(current, _BucketBase):
        if not isinstance(current, DolStore):
            raise ConfigurationError(
                f"Cannot resolve keys through {type(current).__name__}: it is "
                f"neither an s3dol leaf nor a dol Store wrapper. Free "
                f"functions refuse rather than guess on hand-rolled layers "
                f"(ADR-0011 D3a)."
            )
        inner = current.store
        chain.append(inner)
        current = inner
    return chain


def _map_key_outward(store, wire_relative_key: str) -> str:
    """Map a key from the LEAF's relative key space out to the caller's —
    the inverse walk ``prefixes`` needs (each layer's ``_key_of_id``,
    innermost first). Property-tested round trip:
    ``inner_most_key(store, _map_key_outward(store, k_rel))`` recovers the
    wire key for pure key-codec chains."""
    chain = _outward_key_chain(store)
    key = wire_relative_key
    for layer in reversed(chain[:-1]):  # innermost wrapper -> outermost
        key_of_id = getattr(layer, "_key_of_id", None)
        if callable(key_of_id):
            key = key_of_id(key)
    return key


def sub(store, prefix: str):
    """A store scoped to ``prefix``, **in the caller's key space** (D3).

    Two branches, deliberately different (each documented in the ADR):

    - **unwrapped s3dol store**: ``leaf._with(prefix=...)`` — cheap, keeps
      server-side prefix pushdown, returns the same class;
    - **dol-wrapped store**: composes ``Pipe(filt_iter.prefixes(p),
      KeyCodecs.prefixed(p))`` over the *outer* store (filter FIRST — the only
      safe composition, ADR-0006 §1), which preserves the user's codecs but
      loses pushdown (a full scan filtered client-side; D8 closed this: the
      cheap path is the unwrapped branch) and returns a different type.
    """
    if isinstance(store, _BucketBase):
        return store._with(prefix=f"{store.prefix}{_norm(prefix, store.delimiter)}")
    if isinstance(store, DolStore):
        from dol import KeyCodecs, Pipe, filt_iter

        normalized = _norm(prefix, "/")
        return Pipe(filt_iter.prefixes(normalized), KeyCodecs.prefixed(normalized))(
            store
        )
    raise ConfigurationError(
        f"s3dol.sub() takes an s3dol store or a dol wrapper over one; got "
        f"{type(store).__name__}."
    )


def _norm(prefix: str, delimiter: str) -> str:
    from s3dol.base import _normalize_prefix

    return _normalize_prefix(prefix, delimiter)


def _wire_scope_base(chain: list) -> str:
    """The absolute (wire) prefix the *caller's* key space is rooted at:
    the leaf's own prefix extended by each wrapper layer's contribution
    (``layer._id_of_key('')``, outermost first). Only delimiter-shaped
    contributions are accepted — a codec that maps ``''`` to anything else
    (a suffix codec, say) has no well-defined directory structure and is
    refused loudly rather than listed wrongly."""
    leaf: _BucketBase = chain[-1]
    mapped = ""
    for layer in chain[:-1]:  # outermost wrapper -> innermost
        id_of_key = getattr(layer, "_id_of_key", None)
        if not callable(id_of_key):
            continue
        try:
            mapped = id_of_key(mapped)
        except Exception as error:
            raise ConfigurationError(
                f"s3dol.prefixes(): the wrapper layer {type(layer).__name__} "
                f"cannot map the key-space root ({type(error).__name__}); its "
                f"codec has no well-defined directory structure. List on the "
                f"unwrapped store instead."
            ) from error
        if not isinstance(mapped, str) or (
            mapped and not mapped.endswith(leaf.delimiter)
        ):
            raise ConfigurationError(
                f"s3dol.prefixes(): the wrapper layer {type(layer).__name__} "
                f"maps the key-space root to {mapped!r}, which is not a "
                f"delimiter-terminated scope — its codec has no well-defined "
                f"directory structure. List on the unwrapped store instead."
            )
    return f"{leaf.prefix}{mapped}"


def prefixes(store) -> list:
    """The 'directories' one level under the store's scope, **relative to the
    caller's key space** — one ``ListObjectsV2(Delimiter='/')`` reading
    ``CommonPrefixes`` (which v0 parsed and then called from nowhere;
    ADR-0009). Through a dol wrapper chain, the listing is rooted at the
    caller's scope (each prefix layer's contribution) and results are mapped
    back **outward** (``_key_of_id`` per layer, innermost first — the inverse
    walk `dol` does not provide; ADR-0011 D3). A wrapper whose codec cannot
    express the scope raises — loud, not wrong."""
    chain = _outward_key_chain(store)
    leaf: _BucketBase = chain[-1]
    base = _wire_scope_base(chain)
    with translating_s3_errors(leaf, operation="ListObjectsV2"):
        found = []
        for page in leaf._op_list_pages(delimiter=leaf.delimiter, prefix=base):
            for row in page.get("CommonPrefixes", ()):
                relative = leaf._key_of_id(row["Prefix"])
                found.append(
                    _map_key_outward(store, relative) if len(chain) > 1 else relative
                )
    return found


#: AWS's DeleteObjects cap. moto accepts 1001, so tier 2 can never catch a
#: missing chunker (ADR-0010 §2) — hence the constant is also unit-tested.
def put_if_absent(store, key: str, value) -> bool:
    """Write ``value`` at ``key`` only if nothing is there: ``True`` if written,
    ``False`` if the key already existed (S3's ``412`` to ``If-None-Match: *``).

    One atomic request, so two writers racing for a key get exactly one
    ``True`` — unlike ``key in store`` followed by ``store[key] = value``. A
    free function (ADR-0011 D4): the key is the caller's key, resolved through
    the wrapper chain like :func:`delete_many`'s. The ``value`` is sent as the
    wire value (bytes, or a ref): a value codec wrapped around the store is
    **not** applied. Needs a provider with conditional writes, and
    ``s3:PutObject`` permission. Other conflicts (S3 answers ``409`` while
    another write to the key is in flight) propagate; retry them.

    For write-once semantics on every ``store[k] = v``, build the store with
    ``writes=s3dol.put_if_absent_writes()`` instead.
    """
    from dol import inner_most_key

    from s3dol.base import BucketStore

    chain = _outward_key_chain(store)  # validates the target
    leaf = chain[-1]
    if not isinstance(leaf, BucketStore):
        raise ConfigurationError(
            f"put_if_absent needs a writable BucketStore, got {type(leaf).__name__}."
        )
    leaf._refuse_anonymous_write("put_if_absent")
    if len(chain) > 1:
        wire_key = inner_most_key(store, key)
        if not isinstance(wire_key, str):
            raise ConfigurationError(
                f"Key resolution through the wrapper chain produced a non-str "
                f"value ({wire_key!r}): refusing to write."
            )
    else:
        wire_key = leaf._id_of_key(key)
    from botocore.exceptions import ClientError

    with translating_s3_errors(
        leaf, operation="PutObject", key=key, deny_means_absent=False
    ):
        try:
            leaf._write_wire(wire_key, value, leaf._op_write_if_absent)
        except ClientError as error:
            if is_precondition_failed(error):
                return False
            raise
    return True


DELETE_MANY_CHUNK = 1000


def delete_many(store, keys: Iterable[str]) -> None:
    """Bulk delete (ADR-0010 §2; a free function per ADR-0011 D4 — keyed +
    destructive + delegated is the census's data-destroying shape).

    Chunks at 1000 (AWS's cap), parses the ``Errors`` list out of the HTTP
    200 response, and on partial failure raises one :class:`S3PartialFailure`
    carrying ``.succeeded`` and ``.failures``. Absent keys are reported by S3
    as ``Deleted`` — this function does **not** distinguish them (same
    idempotency as ``del store[k]``).

    Keys are the *caller's* keys: with the store held as an argument the
    chain is resolved via ``dol.inner_most_key`` (alive store — no weakref
    hole). Validate-the-target caveat (D4): the first argument must be an
    s3dol store or a dol wrapper over one.
    """
    from dol import inner_most_key

    chain = _outward_key_chain(store)  # validates the target
    leaf: _BucketBase = chain[-1]
    if leaf.connection.anon:
        raise CredentialsError("Anonymous credentials cannot sign deletes.")
    if len(chain) > 1:
        wire_keys = [inner_most_key(store, k) for k in list(keys)]
        bad = [k for k in wire_keys if not isinstance(k, str)]
        if bad:
            raise ConfigurationError(
                f"Key resolution through the wrapper chain produced non-str "
                f"values ({bad[:3]!r}…): refusing to delete."
            )
    else:
        wire_keys = [leaf._id_of_key(k) for k in keys]

    row = leaf._resolution().preset
    batch_ok = row.capabilities.batch_delete if row is not None else True
    succeeded: list = []
    failures: dict = {}
    with translating_s3_errors(leaf, operation="DeleteObjects"):
        if batch_ok:
            for start in range(0, len(wire_keys), DELETE_MANY_CHUNK):
                chunk = wire_keys[start : start + DELETE_MANY_CHUNK]
                deleted, errors = leaf._op_bulk_delete(chunk)
                succeeded.extend(deleted)
                for err_key, err_code, err_message in errors:  # in an HTTP 200!
                    failures[err_key] = S3PartialFailure(
                        f"{err_code}: {err_message}", succeeded=[], failures={}
                    )
        else:
            # Exact, cheap emulation (GCS & checksum-rejecting providers):
            # identical observable result, only cost differs (ADR-0003 §2).
            from botocore.exceptions import ClientError

            for key in wire_keys:
                try:
                    leaf._op_delete(key)
                    succeeded.append(key)
                except ClientError as error:
                    failures[key] = S3PartialFailure(
                        str(code_of(error)), succeeded=[], failures={}
                    )
    if failures or succeeded:
        # Map the reported keys BACK to the caller's key space. A partial-
        # failure payload is "keys embedded in an exception" — one of the
        # shapes ADR-0011 lists as inexpressible for a codec boundary, because
        # the raise site has no boundary frame. Here we have the store as an
        # argument, so the inverse walk is available and the caller gets keys
        # they can act on rather than wire keys they never used.
        def outward(wire_key):
            try:
                return (
                    _map_key_outward(store, leaf._key_of_id(wire_key))
                    if len(chain) > 1
                    else leaf._key_of_id(wire_key)
                )
            except Exception:
                return wire_key  # un-mappable: report it raw rather than drop it

        succeeded = [outward(k) for k in succeeded]
        failures = {outward(k): error for k, error in failures.items()}
    if failures:
        raise S3PartialFailure(
            f"delete_many: {len(failures)} of {len(wire_keys)} deletions "
            f"failed ({len(succeeded)} succeeded). .succeeded/.failures are "
            f"keyed in YOUR key space, not the wire's.",
            succeeded=succeeded,
            failures=failures,
        )


def delete_bucket(endpoint, name: str, *, force: bool = False) -> None:
    """Delete bucket ``name``. Refuses a non-empty bucket unless
    ``force=True``, in which case the cascade **paginates** — v0 listed one
    page, deleted ≤1000 objects, then failed: a partial, non-idempotent
    destruction (ADR-0010 §3). A free function, not a method (ADR-0011 D4)."""
    if not isinstance(endpoint, _EndpointBase):
        raise ConfigurationError(
            f"s3dol.delete_bucket() takes an EndpointStore/Reader first; got "
            f"{type(endpoint).__name__}."
        )
    if endpoint.connection.anon:
        raise CredentialsError("Anonymous credentials cannot delete buckets.")
    client = endpoint.client
    with translating_s3_errors(
        endpoint, operation="DeleteBucket", key=name, deny_means_absent=False
    ):
        if force:
            paginator = client.get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=name):
                contents = page.get("Contents", ())
                if contents:
                    client.delete_objects(
                        Bucket=name,
                        Delete={"Objects": [{"Key": row["Key"]} for row in contents]},
                    )
        from botocore.exceptions import ClientError

        try:
            client.delete_bucket(Bucket=name)
        except ClientError as error:
            if code_of(error) == "BucketNotEmpty":
                raise BucketNotEmpty(
                    f"Bucket {name!r} is not empty; pass force=True for the "
                    f"explicit, paginated cascade."
                ) from error
            raise
