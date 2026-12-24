"""``s3dol.testing`` — a shipped in-memory fake and the exported conformance
suite (ADR-0008). Downstream users can test services that take a store as a
dependency with **no network, no docker, no moto**::

    from s3dol.testing import mock_s3

    def test_my_service():
        assert MediaService(mock_s3()).url('a')

The fake is not a re-implementation: :class:`FakeBucketStore` *is* the real
:class:`~s3dol.base.BucketStore` with only the backend protocol (the ``_op_*``
seam of ADR-0002) swapped for a dict — so the prefix arithmetic, key validity,
error taxonomy (the fake raises *synthesized botocore ClientErrors* through
the same translation seam), guards and Mapping semantics are structurally
identical, and drift fails the same conformance suite that gates the real
store.

The suite is parameterized by capability flags: ``mock_s3()`` runs the
structural presign assertion (2a) but not the fetch-it assertion (2b — there
is no HTTP server), so the honest claim is *"the same suite, parameterized by
an ``endpoint_is_fetchable`` capability"* (ADR-0008).
"""

from __future__ import annotations

import pickle
from datetime import datetime, timezone
from typing import Callable, Optional
from urllib.parse import quote

from s3dol.base import BucketStore, ObjectInfo, clamp_expires_in
from s3dol.capabilities import (
    BucketHandles,
    BucketConfig,
    BucketObjectAnnotations,
    BucketInFlightUploads,
    BucketInfo,
    BucketListedInfo,
    BucketObjectMetadata,
    BucketObjectTags,
    BucketObjectVersions,
    BucketUrls,
)
from s3dol.errors import BucketNotFound, KeyNotValid, ObjectNotFound, S3Error
from s3dol.values import as_fileobj, is_bytes_like, reject_str_value
from s3dol.writes import DEFAULT_WRITES, resolve_content_type


def _client_error(code: str, status: int, operation: str):
    """A synthesized botocore ClientError, exactly like the wire produces."""
    from botocore.exceptions import ClientError

    return ClientError(
        {
            "Error": {"Code": code, "Message": "synthesized by s3dol.testing"},
            "ResponseMetadata": {"HTTPStatusCode": status},
        },
        operation,
    )


DEFAULT_CONTENT_TYPE = "binary/octet-stream"  # what S3 stores when none is sent


class _FakeBackend:
    """The shared in-memory 'bucket': absolute (wire) keys -> bytes."""

    def __init__(self, data: Optional[dict] = None, *, bucket_exists: bool = True):
        self.data: dict = dict(data or {})
        self.uploads: dict = {}  # (key, upload_id) -> in-flight multipart upload row
        self.annotations: dict = {}  # wire key -> {name: bytes}
        self.has_annotations = True
        self.config: dict = {}  # client method name of the Put -> wire value
        self.last_copy: Optional[dict] = None  # what the last self-copy carried
        self.metadata: dict = {}  # wire key -> user metadata
        self.tags: dict = {}  # wire key -> {tag: value}
        self.versions: dict = {}  # (key, version_id) -> ListObjectVersions row
        self.content_types: dict = {}  # key -> what the write sent (else the S3 default)
        self.bucket_exists = bucket_exists

    def start_upload(self, key: str, upload_id: Optional[str] = None) -> str:
        """Start an in-flight multipart upload (what an interrupted large write
        leaves behind); returns its id."""
        upload_id = upload_id or f"upload-{len(self.uploads) + 1}"
        self.uploads[(key, upload_id)] = {
            "Key": key,
            "UploadId": upload_id,
            "Initiated": datetime.now(timezone.utc),
            "StorageClass": "STANDARD",
        }
        return upload_id

    def add_version(
        self,
        key: str,
        version_id: str,
        *,
        size: int = 0,
        is_latest: bool = False,
        is_delete_marker: bool = False,
    ) -> None:
        """Record one version (or delete marker) of ``key``, as a versioned bucket would.

        The fake keeps versions apart from its object data: a write to the store
        adds no version, and removing a delete marker does not restore anything.
        It is for exercising the mapping, not for simulating versioning."""
        self.versions[(key, version_id)] = {
            "Key": key,
            "VersionId": version_id,
            "IsLatest": is_latest,
            "LastModified": datetime.now(timezone.utc),
            "Size": size,
            "ETag": '"fake"',
            "StorageClass": "STANDARD",
            "_marker": is_delete_marker,
        }

    def content_type_of(self, key: str) -> str:
        return self.content_types.get(key, DEFAULT_CONTENT_TYPE)

    def record_write(self, key: str, value: bytes, writes) -> None:
        """Store ``value`` and the Content-Type the real strategy would send."""
        self.data[key] = value
        self.tags.pop(key, None)  # an overwrite drops the tags, as on S3
        self.annotations.pop(key, None)
        self.metadata.pop(key, None)
        sent = resolve_content_type(getattr(writes, "content_type", None), key)
        if sent:
            self.content_types[key] = sent
        else:
            self.content_types.pop(key, None)


class _FakeOps:
    """Mixin overriding exactly the ``_op_*`` backend protocol with dict
    operations that raise synthesized ``ClientError``s — everything above the
    seam (guards, taxonomy, key arithmetic) runs unchanged."""

    def __init__(self, *args, backing: Optional[_FakeBackend] = None, **kwargs):
        self._backing = backing if backing is not None else _FakeBackend()
        super().__init__(*args, **kwargs)

    # the fake never builds a client
    @property
    def client(self):
        raise S3Error(
            "s3dol.testing fakes have no boto3 client — a code path reached "
            "the backend outside the _op_* protocol seam (that is a bug worth "
            "reporting)."
        )

    def _check_bucket(self, operation):
        if not self._backing.bucket_exists:
            raise _client_error("NoSuchBucket", 404, operation)

    def _op_list_pages(
        self, *, delimiter: Optional[str] = None, prefix: Optional[str] = None
    ):
        self._check_bucket("ListObjectsV2")
        base = self.prefix if prefix is None else prefix
        keys = sorted(k for k in self._backing.data if k.startswith(base))
        if delimiter is None:
            contents = [
                {
                    "Key": key,
                    "Size": len(self._backing.data[key]),
                    "LastModified": datetime.now(timezone.utc),
                    "ETag": '"fake"',
                }
                for key in keys
            ]
            yield {"Contents": contents}
            return
        seen, prefixes, contents = set(), [], []
        for key in keys:
            rest = key[len(base) :]
            if delimiter in rest:  # a folder marker ('d/') is a prefix too, as on S3
                head = rest.split(delimiter, 1)[0] + delimiter
                if head not in seen:
                    seen.add(head)
                    prefixes.append({"Prefix": f"{base}{head}"})
            else:  # a key at this level: S3 lists it in Contents beside the prefixes
                contents.append(
                    {
                        "Key": key,
                        "Size": len(self._backing.data[key]),
                        "LastModified": datetime.now(timezone.utc),
                        "ETag": '"fake"',
                    }
                )
        yield {"CommonPrefixes": prefixes, "Contents": contents}

    def _op_head_object(self, _id):
        self._check_bucket("HeadObject")
        if _id not in self._backing.data:
            # moto returns a body here; real AWS does not. The fake mimics
            # REAL AWS (code synthesized from the status) so the ambiguity
            # path of ADR-0004 §2 is exercised, which moto cannot do.
            raise _client_error("404", 404, "HeadObject")
        value = self._backing.data[_id]
        return {
            "ContentLength": len(value),
            "LastModified": datetime.now(timezone.utc),
            "ETag": '"fake"',
            "ContentType": self._backing.content_type_of(_id),
            "Metadata": dict(self._backing.metadata.get(_id, {})),
        }

    def _op_head_bucket(self):
        if not self._backing.bucket_exists:
            raise _client_error("404", 404, "HeadBucket")

    def _op_read(self, _id):
        self._check_bucket("GetObject")
        if _id not in self._backing.data:
            raise _client_error("NoSuchKey", 404, "GetObject")
        return self._backing.data[_id]

    def _op_write(self, _id, value):
        self._check_bucket("PutObject")
        if getattr(self.writes, "if_absent", False):
            self._refuse_if_present(_id)
        self._op_write_unconditional(_id, value)

    def _op_write_unconditional(self, _id, value):
        if isinstance(value, str):
            reject_str_value(value)
        if is_bytes_like(value):
            self._backing.record_write(_id, bytes(value), self.writes)
        else:
            with as_fileobj(value) as fileobj:
                self._backing.record_write(_id, fileobj.read(), self.writes)

    def _refuse_if_present(self, _id):
        """The conditional write's 412, as the wire answers it."""
        if _id in self._backing.data:
            raise _client_error("PreconditionFailed", 412, "PutObject")

    def _op_write_if_absent(self, _id, value):
        self._check_bucket("PutObject")
        self._refuse_if_present(_id)
        self._op_write_unconditional(_id, value)

    def _op_delete(self, _id):
        self._check_bucket("DeleteObject")
        self._backing.data.pop(_id, None)  # idempotent, like the wire
        self._backing.tags.pop(_id, None)
        self._backing.metadata.pop(_id, None)

    def _op_bulk_delete(self, _ids):
        self._check_bucket("DeleteObjects")
        deleted = []
        for _id in _ids:
            self._backing.data.pop(_id, None)
            self._backing.tags.pop(_id, None)
            self._backing.metadata.pop(_id, None)
            self._backing.annotations.pop(_id, None)
            deleted.append(_id)  # absent keys report as Deleted, like S3
        return deleted, []

    def _op_create_bucket(self):
        self._backing.bucket_exists = True

    def _op_list_uploads_pages(self, *, prefix=None):
        self._check_bucket("ListMultipartUploads")
        base = self.prefix if prefix is None else prefix
        rows = [
            dict(row)
            for (key, _), row in sorted(self._backing.uploads.items())
            if key.startswith(base)
        ]
        yield {"Uploads": rows}

    def _op_subresource(self, method, **kwargs):
        """The bucket sub-resources, held per table row: a Put stores its value, a
        Get answers it (or the row's 'absent' error, or an empty shape), a Delete clears it."""
        from s3dol.subresources import S3_BUCKET_CONFIG

        self._check_bucket(method)
        for spec in S3_BUCKET_CONFIG:
            if method == spec.put:
                self._backing.config[spec.name] = kwargs[spec.put_param]
                return {}
            if method == spec.delete:
                self._backing.config.pop(spec.name, None)
                return {}
            if method == spec.get:
                if spec.name in self._backing.config:
                    value = self._backing.config[spec.name]
                    return {spec.wrap: value} if spec.wrap else dict(value)
                if spec.absent:
                    raise _client_error(sorted(spec.absent)[0], 404, method)
                return {}
        raise _client_error("NotImplemented", 501, method)

    def _op_replace_metadata(
        self, _id, metadata, carried, *, source_etag=None, source_version=None
    ):
        self._check_bucket("CopyObject")
        if _id not in self._backing.data:
            raise _client_error("NoSuchKey", 404, "CopyObject")
        self._backing.last_copy = dict(carried=carried, etag=source_etag)
        self._backing.metadata[_id] = dict(metadata)

    def _op_has_annotations(self):
        return self._backing.has_annotations

    def _annotations_of(self, _id, operation):
        self._check_bucket(operation)
        if _id not in self._backing.data:
            raise _client_error("NoSuchKey", 404, operation)
        return self._backing.annotations.setdefault(_id, {})

    def _op_list_annotations(self, _id, prefix=""):
        found = self._annotations_of(_id, "ListObjectAnnotations")
        return [n for n in found if n.startswith(prefix)]

    def _op_get_annotation(self, _id, name):
        found = self._annotations_of(_id, "GetObjectAnnotation")
        if name not in found:
            raise _client_error("NoSuchAnnotation", 404, "GetObjectAnnotation")
        return found[name]

    def _op_put_annotation(self, _id, name, payload):
        found = self._annotations_of(_id, "PutObjectAnnotation")
        try:
            bytes(payload).decode("utf-8")  # S3: 415 for anything but UTF-8 text
        except UnicodeDecodeError:
            raise _client_error("UnsupportedMediaType", 415, "PutObjectAnnotation")
        if name not in found and len(found) >= 1000:
            raise _client_error("AnnotationLimitExceeded", 400, "PutObjectAnnotation")
        found[name] = bytes(payload)

    def _op_delete_annotation(self, _id, name):
        self._annotations_of(_id, "DeleteObjectAnnotation").pop(name, None)

    def _op_get_tags(self, _id):
        self._check_bucket("GetObjectTagging")
        if _id not in self._backing.data:
            raise _client_error("NoSuchKey", 404, "GetObjectTagging")
        return dict(self._backing.tags.get(_id, {}))

    def _op_put_tags(self, _id, tags):
        self._check_bucket("PutObjectTagging")
        if _id not in self._backing.data:
            raise _client_error("NoSuchKey", 404, "PutObjectTagging")
        self._backing.tags[_id] = dict(tags)

    def _op_delete_tags(self, _id):
        self._check_bucket("DeleteObjectTagging")
        if _id not in self._backing.data:
            raise _client_error("NoSuchKey", 404, "DeleteObjectTagging")
        self._backing.tags.pop(_id, None)

    def _op_list_versions_pages(self, *, prefix=None):
        self._check_bucket("ListObjectVersions")
        base = self.prefix if prefix is None else prefix
        versions, markers = [], []
        for (key, _), row in sorted(self._backing.versions.items()):
            if key.startswith(base):
                row = dict(row)
                (markers if row.pop("_marker") else versions).append(row)
        yield {"Versions": versions, "DeleteMarkers": markers}

    def _op_delete_version(self, _id, version_id):
        self._check_bucket("DeleteObject")
        self._backing.versions.pop((_id, version_id), None)  # idempotent, like S3

    def _op_abort_upload(self, _id, upload_id):
        self._check_bucket("AbortMultipartUpload")
        if self._backing.uploads.pop((_id, upload_id), None) is None:
            raise _client_error("NoSuchUpload", 404, "AbortMultipartUpload")

    def _op_presign(self, _id, *, expires_in, client_method, **params):
        if self.connection.anon:
            return None
        expires_in = clamp_expires_in(expires_in)  # same guard as the real one
        return (
            f"https://{self.bucket}.mock-s3.invalid/{quote(_id)}"
            f"?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Expires={expires_in}"
            f"&X-Amz-Signature=mock"
        )

    def _sibling_kwargs(self):
        return super()._sibling_kwargs()

    def _make_sibling(self, kind, **options):
        sibling_class = {
            "handles": FakeBucketHandles,
            "urls": FakeBucketUrls,
            "info": FakeBucketInfo,
            "listed_info": FakeBucketListedInfo,
            "in_flight_uploads": FakeBucketInFlightUploads,
            "object_versions": FakeBucketObjectVersions,
            "object_tags": FakeBucketObjectTags,
            "object_metadata": FakeBucketObjectMetadata,
            "bucket_config": FakeBucketConfig,
            "object_annotations": FakeBucketObjectAnnotations,
        }[kind]
        return sibling_class(
            **{**super()._sibling_kwargs(), **options}, backing=self._backing
        )

    def _with(self, **overrides):
        kwargs = super()._sibling_kwargs()
        kwargs["on_missing_bucket"] = self.on_missing_bucket
        kwargs.update(overrides)
        return type(self)(kwargs.pop("bucket"), backing=self._backing, **kwargs)


class FakeObjectHandle:
    """The fake's per-object escape hatch (mirrors ``ObjectHandle``)."""

    def __init__(
        self, bucket: str, key: str, *, backing: _FakeBackend, anon=False, writes=None
    ):
        self.bucket = bucket
        self.key = key
        self._backing = backing
        self._anon = anon
        self.writes = writes if writes is not None else DEFAULT_WRITES

    def __repr__(self):
        return f"{type(self).__name__}({self.bucket!r}, {self.key!r})"

    def _bytes(self) -> bytes:
        self._check_bucket("GetObject")
        if self.key not in self._backing.data:
            raise ObjectNotFound(f"GetObject failed: key={self.key!r}")
        return self._backing.data[self.key]

    def read(self, *, offset=None, length=None) -> bytes:
        data = self._bytes()
        if offset is None and length is None:
            return data
        start = offset or 0
        if start < 0 or start >= len(data):  # S3: 416 for a range starting past the end
            raise _client_error("InvalidRange", 416, "GetObject")
        return data[start : None if length is None else start + length]

    def stream(self, *, chunk_size=8 * 2**20):
        data = self._bytes()
        for start in range(0, len(data), chunk_size):
            yield data[start : start + chunk_size]

    def download_to(self, path) -> str:
        from s3dol.values import Filepath

        target = path.path if isinstance(path, Filepath) else str(path)
        with open(target, "wb") as f:
            f.write(self._bytes())
        return target

    def write(self, value) -> None:
        self._check_bucket("PutObject")
        if isinstance(value, str):
            reject_str_value(value)
        if is_bytes_like(value):
            self._backing.record_write(self.key, bytes(value), self.writes)
        else:
            with as_fileobj(value) as fileobj:
                self._backing.record_write(self.key, fileobj.read(), self.writes)

    def delete(self) -> None:
        self._check_bucket("DeleteObject")
        self._backing.data.pop(self.key, None)

    def exists(self) -> bool:
        self._check_bucket("HeadObject")
        return self.key in self._backing.data

    def _check_bucket(self, operation: str) -> None:
        if not self._backing.bucket_exists:
            raise BucketNotFound(f"{operation} failed: bucket={self.bucket!r}")

    def info(self) -> ObjectInfo:
        return ObjectInfo(
            key=self.key,
            size=len(self._bytes()),
            last_modified=datetime.now(timezone.utc),
            etag='"fake"',
            content_type=self._backing.content_type_of(self.key),
            storage_class="STANDARD",
        )

    def url(self, *, expires_in=3600, client_method="get_object", **params):
        if self._anon:
            return None
        return (
            f"https://{self.bucket}.mock-s3.invalid/{quote(self.key)}"
            f"?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Expires={expires_in}"
            f"&X-Amz-Signature=mock"
        )


class FakeBucketStore(_FakeOps, BucketStore):
    """The real ``BucketStore`` over a dict backend."""


class FakeBucketHandles(_FakeOps, BucketHandles):
    def __getitem__(self, k):
        return FakeObjectHandle(
            self.bucket,
            self._id_of_key(k),
            backing=self._backing,
            anon=self.connection.anon,
            writes=self.writes,
        )


class FakeBucketUrls(_FakeOps, BucketUrls):
    def __getitem__(self, k):
        return self._op_presign(
            self._id_of_key(k),
            expires_in=self.expires_in,
            client_method=self.client_method,
        )


class FakeBucketInfo(_FakeOps, BucketInfo):
    def __getitem__(self, k):
        _id = self._id_of_key(k)
        if _id not in self._backing.data:
            raise ObjectNotFound(f"HeadObject failed: key={k!r}")
        return ObjectInfo(
            key=_id,
            size=len(self._backing.data[_id]),
            last_modified=datetime.now(timezone.utc),
            etag='"fake"',
            content_type=self._backing.content_type_of(_id),
            storage_class="STANDARD",
        )


class FakeBucketListedInfo(_FakeOps, BucketListedInfo):
    pass


class FakeBucketInFlightUploads(_FakeOps, BucketInFlightUploads):
    pass


class FakeBucketObjectVersions(_FakeOps, BucketObjectVersions):
    pass


class FakeBucketObjectTags(_FakeOps, BucketObjectTags):
    pass


class FakeBucketConfig(_FakeOps, BucketConfig):
    pass


class FakeBucketObjectAnnotations(_FakeOps, BucketObjectAnnotations):
    pass


class FakeBucketObjectMetadata(_FakeOps, BucketObjectMetadata):
    pass


def start_upload(store, key: str, upload_id: Optional[str] = None) -> str:
    """Leave an in-flight multipart upload for ``key`` on a ``mock_s3`` store, as an
    interrupted large write would; returns its id."""
    return store._backing.start_upload(store._id_of_key(key), upload_id)


def add_version(store, key: str, version_id: str, **kwargs) -> None:
    """Record a version (or, with ``is_delete_marker=True``, a delete marker) of
    ``key`` on a ``mock_s3`` store, as a versioned bucket would hold it."""
    store._backing.add_version(store._id_of_key(key), version_id, **kwargs)


def mock_s3(
    bucket: str = "mock-bucket",
    *,
    prefix: str = "",
    data: Optional[dict] = None,
    bucket_exists: bool = True,
    anon: bool = False,
    writes=None,
) -> FakeBucketStore:
    """An in-process fake ``BucketStore``: no network, no docker, no moto.

    ``data`` seeds the bucket with *absolute* (wire) keys -> bytes. ``writes`` is
    a write strategy; the fake honours ``put_if_absent_writes()`` (a ``412`` on
    an existing key), so the race path is testable.

    >>> s = mock_s3(data={'logs/a.txt': b'hi', 'other/z': b'no'}, prefix='logs')
    >>> list(s), s['a.txt']
    (['a.txt'], b'hi')
    >>> s['b'] = b'new'; sorted(s)
    ['a.txt', 'b']
    """
    from s3dol.connection import S3Connection

    return FakeBucketStore(
        bucket,
        backing=_FakeBackend(data, bucket_exists=bucket_exists),
        connection=S3Connection(anon=anon) if anon else S3Connection(),
        prefix=prefix,
        writes=writes,
    )


# --------------------------------------------------------------------------- #
# The exported conformance suite (ADR-0008)
# --------------------------------------------------------------------------- #


def run_conformance(
    make_store: Callable[[], object],
    *,
    endpoint_is_fetchable: bool = False,
    normalize: Callable = lambda v: v,
    check_pickle: bool = True,
    check_urls: bool = True,
    secret: Optional[str] = None,
) -> None:
    """Assert the s3dol store laws against a fresh store from ``make_store``.

    ``make_store`` must return an EMPTY, writable store (each call may return
    a new one over the same empty backend). ``normalize`` is the per-layer
    canonical form of ADR-0005 N3 (identity for Layer B; ``json.loads ∘
    json.dumps`` for a json recipe, …). ``secret``, when given, is asserted
    absent from every repr this suite touches.

    Sibling packages and user code are welcome to run this against their own
    stores — that is why it ships in the package rather than in ``tests/``.
    """
    from urllib.parse import urlsplit

    store = make_store()

    # -- Mapping laws + the value law (N3)
    store["a"] = b"alpha"
    store["b/c"] = b"beta"
    assert store["a"] == normalize(b"alpha")
    assert sorted(store) == ["a", "b/c"]
    assert "a" in store and "b/c" in store
    assert "missing" not in store
    # iter/contains agreement — the law EncodingType breaks (ADR-0006 §4)
    assert all(k in store for k in store)
    try:
        store["missing"]
        raise AssertionError("reading an absent key must raise KeyError")
    except KeyError:
        pass
    assert store.get("missing") is None  # the defaulted accessor degrades
    del store["b/c"]
    assert "b/c" not in store
    del store["b/c"]  # idempotent (documented; costs no probe)

    # -- len() raises with guidance (ADR-0008 cost model)
    try:
        len(store)
        raise AssertionError("len(store) must raise TypeError")
    except TypeError:
        pass

    # -- keys that must round-trip (and KeyNotValid before the wire)
    for key in ["plain", "a b", "café", "a+b", "a\rb", "p/x y", "a%20b"]:
        store[key] = b"v"
    assert all(k in store for k in store)
    for bad in ["", 123, "x" * 2000]:
        try:
            store[bad] = b"v"
            raise AssertionError(f"key {bad!r} must be rejected")
        except (KeyNotValid, KeyError, ValueError, TypeError):
            pass

    # -- str values are rejected, loudly (ADR-0005 §2)
    try:
        store["s"] = "a string"
        raise AssertionError("str values must be rejected")
    except TypeError:
        pass

    # -- url assertions (2a: structural, never substring — ADR-0008)
    if check_urls:
        url_for = getattr(store, "url_for", None)
        if callable(url_for):
            url = url_for("a")
            if url is not None:
                parts = urlsplit(url)
                assert "X-Amz-Algorithm=AWS4-HMAC-SHA256" in (parts.query or ""), url
                assert "AWSAccessKeyId" not in url, f"SigV2 tell in {url!r}"
                assert parts.path.split("/")[-1] in ("a", quote("a")), (
                    f"URL path must address the key: {url!r}"
                )
                if endpoint_is_fetchable:
                    import requests

                    assert requests.get(url).content == normalize(b"alpha")

    # -- pickling (ADR-0008 §6): a store must cross a process boundary
    if check_pickle:
        clone = pickle.loads(pickle.dumps(store))
        assert sorted(clone) == sorted(store)

    # -- no secret in repr (ADR-0008 §7)
    if secret is not None:
        assert secret not in repr(store)
        connection = getattr(store, "connection", None)
        if connection is not None:
            assert secret not in repr(connection)
