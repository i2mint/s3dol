"""``handles(s)[k]`` fails as ``s[k]`` and ``k in s`` do."""

import pickle
from functools import partial
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError

import s3dol
from s3dol.base import BucketStore, EndpointStore, ObjectHandle
from s3dol.connection import S3Connection
from s3dol.errors import (
    AccessDenied,
    BucketNotFound,
    ObjectArchived,
    ObjectNotFound,
)
from s3dol.testing import _FakeBackend, FakeBucketStore

pytestmark = pytest.mark.s3_free


@pytest.fixture
def aws(monkeypatch):
    moto = pytest.importorskip("moto")
    for var in ("AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "AWS_PROFILE"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    with moto.mock_aws():
        connection = S3Connection(region_name="us-east-1")
        connection.client.create_bucket(Bucket="there")
        yield connection


class _RefusingClient:
    """Every object call fails with one (code, status), as botocore reports it."""

    def __init__(self, code, status, *, bucket_status=200):
        self.code, self.status, self.bucket_status = code, status, bucket_status
        self.n_head_bucket = 0

    def _fail(self, operation, code, status):
        response = {
            "Error": {"Code": code},
            "ResponseMetadata": {"HTTPStatusCode": status},
        }
        raise ClientError(response, operation)

    def head_object(self, **kwargs):
        self._fail("HeadObject", self.code, self.status)

    def head_bucket(self, **kwargs):
        self.n_head_bucket += 1
        if self.bucket_status != 200:
            self._fail("HeadBucket", str(self.bucket_status), self.bucket_status)

    def _refuse(self, **kwargs):
        self._fail("GetObject", self.code, self.status)

    get_object = put_object = delete_object = restore_object = _refuse

    def download_file(self, bucket, key, target):
        self.head_object()

    class meta:
        endpoint_url = "https://s3.example"


def _store(client, *, prefix="", **connection_kwargs):
    connection = S3Connection(region_name="us-east-1", **connection_kwargs)
    object.__setattr__(connection, "_client", client)
    return BucketStore("b", connection=connection, prefix=prefix)


READS = {
    "read": lambda handle, tmp: handle.read(),
    "ranged read": lambda handle, tmp: handle.read(offset=1, length=2),
    "stream": lambda handle, tmp: handle.stream(),
    "info": lambda handle, tmp: handle.info(),
    "download_to": lambda handle, tmp: handle.download_to(tmp / "out"),
}
reads = pytest.mark.parametrize("read", READS.values(), ids=READS)


@reads
def test_reading_a_missing_object_or_bucket(aws, tmp_path, read):
    there = BucketStore("there", connection=aws)
    with pytest.raises(ObjectNotFound, match="'nope'"):
        read(s3dol.handles(there)["nope"], tmp_path)
    missing = BucketStore("missing", connection=aws)
    with pytest.raises(BucketNotFound):
        read(s3dol.handles(missing)["k"], tmp_path)


def test_exists_answers_only_about_the_object(aws):
    store = BucketStore("there", connection=aws, prefix="p")
    store["k"] = b"v"
    handles = s3dol.handles(store)
    assert handles["k"].exists() is True and handles["nope"].exists() is False

    missing = BucketStore("missing", connection=aws)
    with pytest.raises(BucketNotFound):
        "k" in missing
    with pytest.raises(BucketNotFound):
        s3dol.handles(missing)["k"].exists()
    with pytest.raises(BucketNotFound):
        ObjectHandle("missing", "k", connection=aws).exists()


def test_exists_without_a_body_asks_for_the_bucket_once():
    """Real S3 answers 404 with no code, whether the object or the bucket is missing."""
    client = _RefusingClient("404", 404)
    handles = s3dol.handles(_store(client))
    assert [handles[k].exists() for k in "abc"] == [False] * 3
    assert client.n_head_bucket == 1

    with pytest.raises(BucketNotFound):
        s3dol.handles(_store(_RefusingClient("404", 404, bucket_status=404)))[
            "k"
        ].exists()


@reads
def test_a_refused_read(read, tmp_path):
    refused = _store(_RefusingClient("AccessDenied", 403), prefix="p")
    with pytest.raises(AccessDenied, match="'p/k'"):
        read(s3dol.handles(refused)["k"], tmp_path)
    with pytest.raises(AccessDenied):
        s3dol.handles(refused)["k"].exists()

    absent = _store(_RefusingClient("AccessDenied", 403), deny_means_absent=True)
    with pytest.raises(ObjectNotFound):
        absent["k"]
    with pytest.raises(ObjectNotFound):
        read(s3dol.handles(absent)["k"], tmp_path)
    assert s3dol.handles(absent)["k"].exists() is False


def test_exists_does_not_take_a_failed_request_for_an_absent_object():
    """An expired token: a 400 without a word on it, since a HEAD answer has no body."""
    store = _store(_RefusingClient("400", 400), deny_means_absent=True)
    for ask in (s3dol.handles(store)["k"].exists, lambda: "k" in store):
        with pytest.raises(ClientError):
            ask()


def test_a_missing_object_in_a_bucket_that_may_not_be_asked_for(tmp_path):
    def handle(**kwargs):
        client = _RefusingClient("404", 404, bucket_status=403)
        return s3dol.handles(_store(client, **kwargs))["k"]

    for ask in (
        lambda: handle().exists(),
        lambda: handle().info(),
        lambda: handle().download_to(tmp_path / "out"),
    ):
        with pytest.raises(AccessDenied, match="HeadBucket") as excinfo:
            ask()
        assert excinfo.value.__cause__.operation_name == "HeadBucket"
    assert handle(deny_means_absent=True).exists() is False
    with pytest.raises(ObjectNotFound):
        handle(deny_means_absent=True).info()


@pytest.mark.parametrize("deny_means_absent", [False, True])
def test_a_bucket_that_cannot_be_asked_for_now_is_not_missing(deny_means_absent):
    client = _RefusingClient("404", 404, bucket_status=503)
    handle = s3dol.handles(_store(client, deny_means_absent=deny_means_absent))["k"]
    for ask in (handle.exists, handle.info):
        with pytest.raises(ClientError, match="HeadBucket"):
            ask()


def test_the_error_of_a_download_names_the_request_that_failed(tmp_path):
    class Archived(_RefusingClient):
        def download_file(self, bucket, key, target):
            self.get_object()

    store = _store(Archived("InvalidObjectState", 403))
    with pytest.raises(ObjectArchived, match="GetObject"):
        s3dol.handles(store)["k"].download_to(tmp_path / "out")


def test_messages_show_the_endpoint_without_its_userinfo_and_query():
    client = _RefusingClient("NoSuchKey", 404)
    client.meta = SimpleNamespace(endpoint_url="https://user:word@s3.example:9000?q=v")
    store = _store(client)
    for ask in (s3dol.handles(store)["k"].read, lambda: store["k"]):
        with pytest.raises(ObjectNotFound, match="s3.example:9000") as excinfo:
            ask()
        assert "word" not in str(excinfo.value) and "q=v" not in str(excinfo.value)


@pytest.mark.parametrize(
    "change", [lambda h: h.write(b"v"), lambda h: h.delete(), lambda h: h.restore()]
)
def test_a_refused_change_is_never_an_absent_object(change):
    store = _store(_RefusingClient("AccessDenied", 403), deny_means_absent=True)
    with pytest.raises(AccessDenied):
        change(s3dol.handles(store)["k"])


def test_a_provider_row_applies_to_handles():
    """Its error table is a property of the connection, so handles follow it too."""
    from s3dol.presets import Preset

    preset = Preset(
        name="odd",
        addressing_style="path",
        error_overrides=((("GetObject", "Odd", None), "object_absent"),),
    )
    store = _store(_RefusingClient("Odd", 400), preset=preset)
    with pytest.raises(ObjectNotFound):
        store["k"]
    with pytest.raises(ObjectNotFound):
        s3dol.handles(store)["k"].read()


def test_a_handle_pickles_with_its_error_rules():
    store = BucketStore(
        "b", connection=S3Connection(region_name="us-east-1", deny_means_absent=True)
    )
    handle = s3dol.handles(store)["k"]
    clone = pickle.loads(pickle.dumps(handle))
    assert clone == handle
    assert clone._error_context()["deny_means_absent"] is True


def test_a_handle_pickles_whatever_the_store_reads_with():
    store = BucketStore(
        "b",
        connection=S3Connection(region_name="us-east-1"),
        reads=lambda client, bucket, key: b"",
    )
    handle = s3dol.handles(store)["k"]
    assert pickle.loads(pickle.dumps(handle)) == handle


def test_the_fake_handle_raises_on_a_missing_bucket():
    store = FakeBucketStore("b", backing=_FakeBackend(bucket_exists=False))
    handle = s3dol.handles(store)["k"]
    write = partial(handle.write, b"v")
    for ask in (handle.exists, handle.read, handle.info, write, handle.delete):
        with pytest.raises(BucketNotFound):
            ask()


@pytest.mark.parametrize("deny_means_absent", [False, True])
@pytest.mark.parametrize(
    "change",
    [
        lambda s: s.__setitem__("k", b"v"),
        lambda s: s.__delitem__("k"),
        lambda s: s.update(k=b"v"),
        lambda s: s3dol.put_if_absent(s, "k", b"v"),
    ],
)
def test_a_refused_change_of_a_store_is_never_an_absent_object(
    change, deny_means_absent
):
    client = _RefusingClient("AccessDenied", 403)
    store = _store(client, deny_means_absent=deny_means_absent)
    with pytest.raises(AccessDenied) as excinfo:
        change(store)
    assert not isinstance(excinfo.value, KeyError)
    assert "deny_means_absent" not in str(excinfo.value)  # no hint about reads


@pytest.mark.parametrize("deny_means_absent", [False, True])
def test_a_refused_change_of_an_endpoint_is_never_an_absent_bucket(deny_means_absent):
    def refuse(**kwargs):
        raise ClientError(
            {
                "Error": {"Code": "AccessDenied"},
                "ResponseMetadata": {"HTTPStatusCode": 403},
            },
            "AnyBucketCall",
        )

    def refuse_to_paginate(name):
        return SimpleNamespace(paginate=refuse)

    connection = S3Connection(
        region_name="us-east-1", deny_means_absent=deny_means_absent
    )
    client = SimpleNamespace(
        create_bucket=refuse, delete_bucket=refuse, get_paginator=refuse_to_paginate
    )
    object.__setattr__(connection, "_client", client)
    endpoint = EndpointStore(connection=connection)
    with pytest.raises(AccessDenied):
        endpoint["b"] = {}
    with pytest.raises(AccessDenied):
        del endpoint["b"]
    for force in (False, True):
        with pytest.raises(AccessDenied):
            s3dol.delete_bucket(endpoint, "b", force=force)
