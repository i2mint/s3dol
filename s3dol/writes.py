"""Write strategies (ADR-0005 §5): how ``s[k] = v`` reaches the wire.

A strategy is a callable ``(client, bucket, key, value) -> None``, injected at
store construction — ``__setitem__`` stays ``__setitem__``; *how* it uploads is
a constructor parameter. This is the answer to "infra-specific optimisation
without polluting the interface": multipart is *transport*, not storage-model.

Strategies are frozen dataclasses, not closures, because every s3dol store
must pickle (ADR-0008 §6 / ADR-0012 D1) and a store carries its strategy.

Every non-``bytes`` source routes through ``upload_fileobj``/``TransferManager``,
never ``PutObject`` — so seekability is s3transfer's problem, and the size
threshold is never consulted for a non-seekable source (where it is undecidable
anyway). Note ``io.UnsupportedOperation`` and botocore's
``UnseekableStreamError`` raise *before the request is built*, so they reach the
caller directly (they are not ``ClientError``s and the error seam does not —
and must not — convert them to ``KeyError``).

Every strategy takes ``content_type``: ``"guess"`` (the default: from the key's
extension, so ``k.mp3`` lands as ``audio/mpeg``; browser-active types such as
html/svg are never guessed), ``None`` (send none, as before
1.1), a fixed MIME string, or a ``callable(key)``.

>>> strategy = transfer_writes(multipart_threshold=16 * 2**20)
>>> import pickle; pickle.loads(pickle.dumps(strategy)) == strategy
True
"""

from __future__ import annotations

import mimetypes
import re
from dataclasses import dataclass
from typing import Any, Callable, Protocol, Union

from s3dol.values import as_fileobj, is_bytes_like, reject_str_value


class WriteStrategy(Protocol):
    def __call__(self, client: Any, bucket: str, key: str, value: Any) -> None: ...


#: ``content_type`` spec: ``"guess"`` (from the key's extension), ``None`` (send
#: nothing: S3 stores ``binary/octet-stream``), a fixed MIME string, or a
#: ``callable(key) -> str | None`` (module-level, so the store still pickles).
ContentTypeSpec = Union[str, None, Callable[[str], Union[str, None]]]

GUESS = "guess"


def resolve_content_type(spec: ContentTypeSpec, key: str) -> Union[str, None]:
    """The ``Content-Type`` to send for ``key``, or ``None`` to send none.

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
    """
    if spec is None:
        return None
    if callable(spec):
        return spec(key)
    if spec == GUESS:
        return _guess(key)
    if "/" not in spec:
        raise ValueError(
            f"content_type must be 'guess', None, a MIME type like 'audio/mpeg', "
            f"or a callable(key); got {spec!r}."
        )
    return spec


#: Types a browser renders *actively* (script can run). Never guessed: an
#: uploaded ``x.html``, ``x.svg`` or ``x.rss`` must still download, not render
#: inline, from a public bucket or presigned URL. Set them explicitly with a fixed
#: or callable ``content_type`` if you mean it. A pattern, not a list: the guess
#: comes from the host's ``mime.types`` files, which name many ``+xml`` types.
_ACTIVE_TYPE = re.compile(
    r"\bxml\b|html|(?:java|ecma|vb)script|\bscript\b|xsl|svg|^message/|shockwave"
    r"|x-component",
    re.IGNORECASE,
)  # ``\bxml\b``: every ``+xml`` and ``text/xml``, not ``openxmlformats`` (Office files)


def _guess(key: str) -> Union[str, None]:
    """The type of ``key`` from its extension, unless a browser would run script in it.

    >>> [_guess(k) for k in ("a.mp3", "a.html", "a.svg", "a.xml", "a.xhtml", "a.js")]
    ['audio/mpeg', None, None, None, None, None]
    """
    mime, encoding = mimetypes.guess_type(key, strict=False)
    if encoding:  # ``a.json.gz``: the type describes the inside, not these bytes
        return "application/gzip" if encoding == "gzip" else None
    return None if mime and _ACTIVE_TYPE.search(mime) else mime


def _put_args(spec: ContentTypeSpec, key: str) -> dict:
    content_type = resolve_content_type(spec, key)
    return {"ContentType": content_type} if content_type else {}


#: boto3's own default multipart threshold (8 MiB).
DEFAULT_MULTIPART_THRESHOLD = 8 * 2**20


@dataclass(frozen=True)
class TransferWrites:
    """The default: small in-memory values take a single ``PutObject``; file
    objects and refs go through ``upload_fileobj`` (which goes multipart above
    the threshold, transparently). The overhead on small objects is one branch.

    Providers that cap multipart parts (Scaleway: 1000 — see the preset's
    ``Capabilities.max_multipart_parts``) may need a larger
    ``multipart_chunksize`` for very large objects: parts ≈ size / chunksize.
    """

    multipart_threshold: int = DEFAULT_MULTIPART_THRESHOLD
    multipart_chunksize: int = DEFAULT_MULTIPART_THRESHOLD
    max_concurrency: int = 10
    use_threads: bool = True
    content_type: ContentTypeSpec = GUESS

    def __call__(self, client, bucket: str, key: str, value) -> None:
        if isinstance(value, str):
            reject_str_value(value)
        if is_bytes_like(value) and len(value) < self.multipart_threshold:
            client.put_object(
                Bucket=bucket,
                Key=key,
                Body=bytes(value),
                **_put_args(self.content_type, key),
            )
            return
        from boto3.s3.transfer import TransferConfig

        config = TransferConfig(
            multipart_threshold=self.multipart_threshold,
            multipart_chunksize=self.multipart_chunksize,
            max_concurrency=self.max_concurrency,
            use_threads=self.use_threads,
        )
        with as_fileobj(value) as fileobj:
            extra = _put_args(self.content_type, key)
            client.upload_fileobj(
                fileobj,
                bucket,
                key,
                Config=config,
                **({"ExtraArgs": extra} if extra else {}),
            )


@dataclass(frozen=True)
class SimpleWrites:
    """Everything through a single ``PutObject`` — refs are materialised in
    memory first. For small-object workloads and providers with no multipart
    at all (``Capabilities.multipart=False``)."""

    content_type: ContentTypeSpec = GUESS

    def __call__(self, client, bucket: str, key: str, value) -> None:
        if isinstance(value, str):
            reject_str_value(value)
        if not is_bytes_like(value):
            with as_fileobj(value) as fileobj:
                value = fileobj.read()
        client.put_object(
            Bucket=bucket,
            Key=key,
            Body=bytes(value),
            **_put_args(self.content_type, key),
        )


@dataclass(frozen=True)
class IfAbsentWrites:
    """Write-once: every put sends ``If-None-Match: *``, so S3 refuses
    (``412``, surfaced as :class:`s3dol.KeyExists`) to overwrite a key that
    exists. The check and the write are one atomic request, which
    ``key in store`` followed by ``store[key] = value`` is not.

    Always a single ``PutObject``: s3transfer's upload path does not accept the
    condition, so a non-``bytes`` source is read into memory first (as
    :class:`SimpleWrites` does) and the S3 cap of 5 GiB per ``PutObject``
    applies. Requires a provider that implements conditional writes
    (AWS S3 since 2024-08; check yours).
    """

    #: read by the in-memory fake (``s3dol.testing``) to honour the condition.
    if_absent = True

    content_type: ContentTypeSpec = GUESS

    def __call__(self, client, bucket: str, key: str, value) -> None:
        if isinstance(value, str):
            reject_str_value(value)
        if not is_bytes_like(value):
            with as_fileobj(value) as fileobj:
                value = fileobj.read()
        client.put_object(
            Bucket=bucket,
            Key=key,
            Body=bytes(value),
            IfNoneMatch="*",
            **_put_args(self.content_type, key),
        )


def transfer_writes(**kwargs) -> TransferWrites:
    """Factory spelling of :class:`TransferWrites` (the constructor-injection
    idiom of ADR-0005 §5: ``BucketStore(..., writes=transfer_writes(...))``)."""
    return TransferWrites(**kwargs)


def put_if_absent_writes(**kwargs) -> IfAbsentWrites:
    """``BucketStore(..., writes=put_if_absent_writes())``: ``s[k] = v`` raises
    :class:`s3dol.KeyExists` instead of overwriting."""
    return IfAbsentWrites(**kwargs)


def simple_writes(**kwargs) -> SimpleWrites:
    return SimpleWrites(**kwargs)


DEFAULT_WRITES = TransferWrites()
