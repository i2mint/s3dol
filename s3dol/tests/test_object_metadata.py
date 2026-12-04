"""User metadata as a MutableMapping[str, str] per object (writes self-copy)."""

import dataclasses

import pytest

import s3dol
from s3dol.errors import CredentialsError
from s3dol.testing import mock_s3

pytestmark = pytest.mark.s3_free


def _meta():
    s = mock_s3(data={"k": b"x"})
    return s, s3dol.object_metadata(s)["k"]


def test_set_get_delete_and_case_insensitive_keys():
    _, m = _meta()
    assert dict(m) == {}
    m["Author"] = "ada"
    assert m["author"] == "ada" and "AUTHOR" in m and dict(m) == {"author": "ada"}
    del m["Author"]
    assert dict(m) == {}
    with pytest.raises(KeyError):
        m["author"]


def test_update_replace_clear_and_one_copy_per_batch():
    _, m = _meta()
    copies = []
    real = m._owner._op_replace_metadata
    m._owner._op_replace_metadata = lambda *a, **kw: (copies.append(a), real(*a, **kw))[1]
    m.update({"a": "1", "b": "2"}, c="3")
    assert len(copies) == 1 and dict(m) == {"a": "1", "b": "2", "c": "3"}
    m.update({"a": "1"})  # no change: no copy
    assert len(copies) == 1
    m.replace({"z": "9"})
    assert dict(m) == {"z": "9"}
    m.clear()
    assert dict(m) == {}


def test_the_copy_carries_the_standard_headers():
    s = mock_s3(data={"k": b"x"})
    m = s3dol.object_metadata(s)["k"]
    owner = m._owner
    seen = {}
    real_head = owner._op_head_object
    owner._op_head_object = lambda _id: {
        **real_head(_id),
        "CacheControl": "max-age=5",
        "ContentDisposition": None,
        "StorageClass": "STANDARD_IA",
        "ServerSideEncryption": "aws:kms",
        "SSEKMSKeyId": "key-1",
        "ETag": '"abc"',
        "VersionId": "v9",
    }
    owner._op_replace_metadata = lambda _id, md, carried, **kw: seen.update(
        md=md, carried=carried, **kw
    )
    m["a"] = "1"
    assert seen["md"] == {"a": "1"}
    assert seen["carried"]["CacheControl"] == "max-age=5"
    assert seen["carried"]["StorageClass"] == "STANDARD_IA"
    assert seen["carried"]["ServerSideEncryption"] == "aws:kms"
    assert seen["carried"]["SSEKMSKeyId"] == "key-1"
    assert (seen["source_etag"], seen["source_version"]) == ('"abc"', "v9")
    assert seen["carried"]["ContentType"] == "binary/octet-stream"
    assert "ContentDisposition" not in seen["carried"]


def test_types_ascii_and_missing_object():
    s, m = _meta()
    with pytest.raises(TypeError):
        m["a"] = 1
    with pytest.raises(s3dol.ConfigurationError):
        m["a"] = "é"
    gone = s3dol.object_metadata(s)["nope"]
    for call in (lambda: dict(gone), lambda: gone.get("a"), lambda: gone.pop("a", None)):
        with pytest.raises(s3dol.S3Error):
            call()
    with pytest.raises(s3dol.S3Error):
        gone["a"] = "b"


def test_anonymous_cannot_write_and_overwrite_resets_metadata():
    with pytest.raises(CredentialsError):
        s3dol.object_metadata(mock_s3(data={"k": b"x"}, anon=True))["k"]["a"] = "b"
    s, m = _meta()
    m["a"] = "b"
    s["k"] = b"new"
    assert dict(m) == {}


def test_a_refused_read_or_write_is_never_a_missing_object(monkeypatch):
    from botocore.exceptions import ClientError

    s, m = _meta()
    owner = m._owner

    def refuse(*args, **kwargs):
        raise ClientError(
            {"Error": {"Code": "AccessDenied", "Message": "no"}, "ResponseMetadata": {"HTTPStatusCode": 403}},
            "CopyObject",
        )

    monkeypatch.setattr(owner, "_op_replace_metadata", refuse)
    owner.connection = dataclasses.replace(owner.connection, deny_means_absent=True)
    with pytest.raises(s3dol.AccessDenied):
        m["a"] = "b"
    monkeypatch.setattr(owner, "_op_head_object", refuse)
    with pytest.raises(s3dol.AccessDenied):
        dict(m)


def test_against_moto(monkeypatch):
    moto = pytest.importorskip("moto")
    for var in ("AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "AWS_PROFILE"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    from s3dol.base import BucketStore
    from s3dol.connection import S3Connection

    with moto.mock_aws():
        connection = S3Connection(region_name="us-east-1")
        client = connection.client
        client.create_bucket(Bucket="meta-bucket")
        store = BucketStore("meta-bucket", connection=connection, prefix="p/")
        client.put_object(
            Bucket="meta-bucket", Key="p/a", Body=b"data", ContentType="audio/mpeg",
            CacheControl="max-age=9",
        )
        m = s3dol.object_metadata(store)["a"]
        m["Artist"] = "x"
        m.update(year="2026")
        head = client.head_object(Bucket="meta-bucket", Key="p/a")
        assert head["Metadata"] == {"artist": "x", "year": "2026"}
        assert head["ContentType"] == "audio/mpeg" and head["CacheControl"] == "max-age=9"
        assert store["a"] == b"data"
        del m["artist"]
        m.clear()
        assert dict(m) == {}
        with pytest.raises(s3dol.S3Error):
            dict(s3dol.object_metadata(store)["missing"])


def _client_error(code, status, op):
    from botocore.exceptions import ClientError

    return ClientError(
        {"Error": {"Code": code, "Message": "x"}, "ResponseMetadata": {"HTTPStatusCode": status}},
        op,
    )


def test_a_bodyless_404_on_the_internal_head_is_a_missing_object(monkeypatch):
    s, m = _meta()

    def head(_id):
        raise _client_error("404", 404, "HeadObject")

    monkeypatch.setattr(m._owner, "_op_head_object", head)
    with pytest.raises(s3dol.S3Error):
        m.replace({"a": "b"})
    with pytest.raises(s3dol.S3Error):
        m["a"] = "b"


def test_a_change_between_read_and_copy_is_a_conflict_not_a_lost_update(monkeypatch):
    s, m = _meta()

    def copy(*a, **kw):
        raise _client_error("PreconditionFailed", 412, "CopyObject")

    monkeypatch.setattr(m._owner, "_op_replace_metadata", copy)
    with pytest.raises(s3dol.S3Error, match="changed since"):
        m["a"] = "b"


def test_limits_before_the_wire(monkeypatch):
    s, m = _meta()
    real = m._owner._op_head_object
    monkeypatch.setattr(m._owner, "_op_head_object", lambda _id: {**real(_id), "ContentLength": 6 * 2**30})
    with pytest.raises(s3dol.ConfigurationError, match="5 GiB"):
        m["a"] = "b"
    monkeypatch.setattr(m._owner, "_op_head_object", lambda _id: {**real(_id), "SSECustomerAlgorithm": "AES256"})
    with pytest.raises(s3dol.NotSupported, match="SSE-C"):
        m["a"] = "b"
    monkeypatch.undo()
    with pytest.raises(s3dol.ConfigurationError, match="2048"):
        m["a"] = "x" * 2100
    for bad in ({"a b": "v"}, {"A": "1", "a": "2"}, {"k": "line\nbreak"}):
        with pytest.raises(s3dol.ConfigurationError):
            m.replace(bad)
