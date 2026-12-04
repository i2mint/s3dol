"""Bucket sub-resources as one mapping, driven by a table (``Subresource`` specs).

S3 exposes a bucket's configuration as a family of Get/Put/Delete call triples
(lifecycle, cors, policy, encryption, tagging, versioning, ...). They all have the
same shape, so one :class:`SubresourceMapping` serves them all from a table of
:class:`Subresource` rows instead of one method each::

    cfg = s3dol.bucket_config(store)
    cfg["lifecycle"] = {"Rules": [...]}     # PutBucketLifecycleConfiguration
    cfg["lifecycle"]                        # GetBucketLifecycleConfiguration
    del cfg["lifecycle"]                    # DeleteBucketLifecycle
    "cors" in cfg                           # False when none is set
    cfg["policy"] = {...}                   # a dict (or a JSON string)

The mapping layer here knows nothing about S3: it takes a table and a ``call``
(``call(method_name, **kwargs) -> response dict``) and an ``is_absent`` predicate,
so the same code serves any boto3 service whose sub-resources follow the triple
(DynamoDB tables, SQS queues, Secrets Manager secrets). :data:`S3_BUCKET_CONFIG` is
the S3 table; ``s3dol.bucket_config`` binds it to a store's client and bucket.

Values are the botocore shapes (what the ``Get`` returns, what the ``Put`` takes),
with the response metadata removed, so nothing is translated that boto's own
documentation does not describe. ``policy`` is the one exception: it is a JSON
string on the wire and a ``dict`` here (a ``str`` is accepted on write).

A refused read (``AccessDenied``) on any row aborts iteration. On AWS, encryption,
public-access-block and ownership controls always have a default, so ``del`` on them
means "back to the default". Iterating tries every row of the table (one request each) and yields the ones that
are set; ``len`` does the same. Prefer ``"name" in cfg`` and ``cfg["name"]``.
"""

from __future__ import annotations

import json
from collections.abc import MutableMapping
from dataclasses import dataclass, field
from typing import Any, Callable, Iterator, Optional

from s3dol.errors import NotSupported


class NotSet(KeyError):
    """The sub-resource is not configured. A ``KeyError`` for ``cfg[name]``; kept
    distinct so ``in`` and iteration never swallow other ``KeyError`` subclasses
    (a missing bucket must not read as "not set")."""


@dataclass(frozen=True)
class Subresource:
    """One row of the table: how a named sub-resource is read, written, removed.

    ``get``/``put``/``delete`` are boto3 client method names (``delete`` is
    ``None`` when the sub-resource cannot be removed, only set to a new value).
    ``wrap`` is the key of the ``Get`` response that holds the value (``None``:
    the whole response). ``put_param`` is the ``Put``'s keyword for it. ``absent``
    holds the error codes that mean "not set" (a ``KeyError``); a sub-resource
    with none is always set, and appears in iteration only when non-empty.
    """

    name: str
    get: str
    put: str
    put_param: str
    delete: Optional[str] = None
    wrap: Optional[str] = None
    absent: frozenset = field(default_factory=frozenset)
    put_extra: tuple = ()  # Get keys that the Put takes as separate top-level keywords
    put_drop: tuple = ()  # Get keys the Put refuses (e.g. versioning's MFADelete)
    to_wire: Optional[Callable[[Any], Any]] = None
    from_wire: Optional[Callable[[Any], Any]] = None


def _policy_to_wire(value) -> str:
    return value if isinstance(value, str) else json.dumps(value)


def _policy_from_wire(value) -> dict:
    return json.loads(value)


def _row(name, get, put, param, delete=None, wrap=None, absent=(), **kw) -> Subresource:
    return Subresource(name, get, put, param, delete, wrap, frozenset(absent), **kw)


#: The S3 bucket sub-resources reachable through the same ``boto3.client('s3')`` a
#: MinIO or R2 user holds (the "endpoint test"); a provider that lacks one answers
#: ``NotImplemented``, which iteration skips.
S3_BUCKET_CONFIG: tuple = (
    _row(
        "lifecycle",
        "get_bucket_lifecycle_configuration",
        "put_bucket_lifecycle_configuration",
        "LifecycleConfiguration",
        "delete_bucket_lifecycle",
        put_extra=("TransitionDefaultMinimumObjectSize",),
        absent=("NoSuchLifecycleConfiguration",),
    ),
    _row(
        "cors",
        "get_bucket_cors",
        "put_bucket_cors",
        "CORSConfiguration",
        "delete_bucket_cors",
        absent=("NoSuchCORSConfiguration",),
    ),
    _row(
        "policy",
        "get_bucket_policy",
        "put_bucket_policy",
        "Policy",
        "delete_bucket_policy",
        wrap="Policy",
        absent=("NoSuchBucketPolicy",),
        to_wire=_policy_to_wire,
        from_wire=_policy_from_wire,
    ),
    _row(
        "encryption",
        "get_bucket_encryption",
        "put_bucket_encryption",
        "ServerSideEncryptionConfiguration",
        "delete_bucket_encryption",
        wrap="ServerSideEncryptionConfiguration",
        absent=("ServerSideEncryptionConfigurationNotFoundError",),
    ),
    _row(
        "tagging",
        "get_bucket_tagging",
        "put_bucket_tagging",
        "Tagging",
        "delete_bucket_tagging",
        absent=("NoSuchTagSet",),
    ),
    _row(
        "website",
        "get_bucket_website",
        "put_bucket_website",
        "WebsiteConfiguration",
        "delete_bucket_website",
        absent=("NoSuchWebsiteConfiguration",),
    ),
    _row(
        "public_access_block",
        "get_public_access_block",
        "put_public_access_block",
        "PublicAccessBlockConfiguration",
        "delete_public_access_block",
        wrap="PublicAccessBlockConfiguration",
        absent=("NoSuchPublicAccessBlockConfiguration",),
    ),
    _row(
        "ownership_controls",
        "get_bucket_ownership_controls",
        "put_bucket_ownership_controls",
        "OwnershipControls",
        "delete_bucket_ownership_controls",
        wrap="OwnershipControls",
        absent=("OwnershipControlsNotFoundError",),
    ),
    _row(
        "replication",
        "get_bucket_replication",
        "put_bucket_replication",
        "ReplicationConfiguration",
        "delete_bucket_replication",
        wrap="ReplicationConfiguration",
        absent=("ReplicationConfigurationNotFoundError",),
    ),
    _row(
        "object_lock",
        "get_object_lock_configuration",
        "put_object_lock_configuration",
        "ObjectLockConfiguration",
        wrap="ObjectLockConfiguration",
        absent=("ObjectLockConfigurationNotFoundError",),
    ),
    # always set (a bucket that never configured them answers an empty shape):
    _row(
        "versioning",
        "get_bucket_versioning",
        "put_bucket_versioning",
        "VersioningConfiguration",
        put_drop=("MFADelete",),  # needs an MFA header we cannot supply
    ),
    _row("logging", "get_bucket_logging", "put_bucket_logging", "BucketLoggingStatus"),
    _row(
        "accelerate",
        "get_bucket_accelerate_configuration",
        "put_bucket_accelerate_configuration",
        "AccelerateConfiguration",
    ),
    _row(
        "request_payment",
        "get_bucket_request_payment",
        "put_bucket_request_payment",
        "RequestPaymentConfiguration",
    ),
    _row(
        "notification",
        "get_bucket_notification_configuration",
        "put_bucket_notification_configuration",
        "NotificationConfiguration",
    ),
)


def _strip_metadata(response: dict) -> dict:
    return {k: v for k, v in response.items() if k != "ResponseMetadata"}


class SubresourceMapping(MutableMapping):
    """A ``MutableMapping[str, Any]`` over a table of sub-resources.

    ``call(method, **kwargs)`` performs one client call and returns the response
    dict; ``is_absent(error, spec)`` says whether an exception means "this
    sub-resource is not set"; ``guard_write(operation)`` (optional) is called before
    any write; ``wrap_errors(operation)`` (optional) is a context manager around each
    call, where a host maps its own error taxonomy.
    """

    def __init__(
        self,
        specs,
        call: Callable[..., dict],
        *,
        is_absent: Callable[[BaseException, Subresource], bool],
        guard_write: Optional[Callable[[str], None]] = None,
        wrap_errors: Optional[Callable[[str], Any]] = None,
    ):
        self._specs = {spec.name: spec for spec in specs}
        self._call_raw = call
        self._is_absent = is_absent
        self._guard_write = guard_write or (lambda operation: None)
        self._wrap_errors = wrap_errors

    def _spec(self, k) -> Subresource:
        try:
            return self._specs[k]
        except (KeyError, TypeError):
            raise KeyError(
                f"unknown bucket sub-resource {k!r}; known: {sorted(self._specs)}"
            ) from None

    def _call(self, method: str, spec: Optional[Subresource] = None, **kwargs):
        """One call; with ``spec``, an "absent" error becomes ``KeyError`` *before* the
        host's error mapping sees it (that mapping would classify it as something else)."""

        def attempt():
            try:
                return self._call_raw(method, **kwargs)
            except Exception as error:
                if spec is not None and spec.absent and self._is_absent(error, spec):
                    raise NotSet(spec.name) from None
                raise

        if self._wrap_errors is None:
            return attempt()
        operation = "".join(part.title() for part in method.split("_"))
        with self._wrap_errors(operation):
            return attempt()

    def _read(self, spec: Subresource):
        """The value, or ``KeyError`` when the sub-resource is not set."""
        response = _strip_metadata(self._call(spec.get, spec))
        value = response.get(spec.wrap) if spec.wrap else response
        if not value and (spec.wrap or not spec.absent):
            # a wrapped row with no value, or an always-set row that is empty
            raise NotSet(spec.name)
        if spec.from_wire is not None:
            value = spec.from_wire(value)
        return value

    def __getitem__(self, k):
        return self._read(self._spec(k))

    def __contains__(self, k) -> bool:
        if k not in self._specs:
            return False
        try:
            return self._is_set(self._specs[k])
        except (NotSet, NotSupported):
            return False

    def _is_set(self, spec: Subresource) -> bool:
        self._read(spec)  # NotSet when absent or empty
        return True

    def clear(self) -> None:
        """Delete every removable sub-resource that is set, once each. (The
        ``MutableMapping`` default loops until empty, which never ends for a
        row that resets to a default, like encryption on AWS.)"""
        for name in list(self):
            if self._specs[name].delete is not None:
                del self[name]

    def __iter__(self) -> Iterator[str]:
        for spec in self._specs.values():
            try:
                if self._is_set(spec):
                    yield spec.name
            except NotSet:
                continue
            except NotSupported:
                continue  # this provider lacks the sub-resource

    def __len__(self) -> int:
        return sum(1 for _ in self)

    def __setitem__(self, k, value) -> None:
        spec = self._spec(k)
        self._guard_write(spec.put)
        extras = {}
        if spec.put_extra or spec.put_drop:
            value = dict(value)
            for name in spec.put_drop:
                value.pop(name, None)
            extras = {n: value.pop(n) for n in spec.put_extra if n in value}
        wire = spec.to_wire(value) if spec.to_wire else value
        self._call(spec.put, **{spec.put_param: wire}, **extras)

    def __delitem__(self, k) -> None:
        spec = self._spec(k)
        if spec.delete is None:
            raise NotSupported(
                f"{spec.name!r} cannot be removed, only set to a new value "
                f"(assign an empty or default configuration)."
            )
        self._guard_write(spec.delete)
        if spec.absent and k not in self:
            raise NotSet(k)
        self._call(spec.delete)
