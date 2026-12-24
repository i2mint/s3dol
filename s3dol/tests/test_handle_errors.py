"""``handles(s)[k]`` fails as ``s[k]`` and ``k in s`` do."""

import pickle

import pytest

import s3dol
from s3dol.base import BucketStore, ObjectHandle
from s3dol.connection import S3Connection
from s3dol.errors import (
    AccessDenied,
    BucketNotFound,
    CredentialsError,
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
        from botocore.exceptions import ClientError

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


@pytest.mark.parametrize("code", ["RequestTimeTooSkewed", "ExpiredToken"])
def test_exists_does_not_hide_a_credentials_error(code):
    store = _store(_RefusingClient(code, 403), deny_means_absent=True)
    with pytest.raises(CredentialsError):
        s3dol.handles(store)["k"].exists()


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


def test_the_fake_handle_raises_on_a_missing_bucket():
    store = FakeBucketStore("b", backing=_FakeBackend(bucket_exists=False))
    handle = s3dol.handles(store)["k"]
    for ask in (handle.exists, handle.read, handle.info):
        with pytest.raises(BucketNotFound):
            ask()
