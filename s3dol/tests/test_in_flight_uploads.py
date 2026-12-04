"""In-flight multipart uploads as a mapping: list, look up, abort by ``del``."""

import pickle

import pytest

import s3dol
from s3dol.errors import CredentialsError
from s3dol.testing import mock_s3, start_upload

pytestmark = pytest.mark.s3_free


def test_lists_in_flight_uploads_as_key_id_pairs():
    s = mock_s3()
    a = start_upload(s, "big/a.bin")
    b = start_upload(s, "big/b.bin")
    uploads = s3dol.in_flight_uploads(s)
    assert sorted(uploads) == [("big/a.bin", a), ("big/b.bin", b)]
    assert sum(1 for _ in uploads) == 2  # no __len__: a length is a full listing
    info = uploads[("big/a.bin", a)]
    assert isinstance(info, s3dol.InFlightUpload)
    assert (info.key, info.upload_id) == ("big/a.bin", a) and info.initiated


def test_del_aborts_and_the_cleanup_loop_works():
    s = mock_s3()
    for name in "abc":
        start_upload(s, name)
    uploads = s3dol.in_flight_uploads(s)
    for k in list(uploads):
        del uploads[k]
    assert list(uploads) == []


def test_del_of_a_gone_upload_is_a_keyerror():
    s = mock_s3()
    uploads = s3dol.in_flight_uploads(s)
    with pytest.raises(KeyError):
        del uploads[("nope", "id")]
    uid = start_upload(s, "k")
    del uploads[("k", uid)]
    with pytest.raises(KeyError):
        del uploads[("k", uid)]


def test_lookup_and_membership():
    s = mock_s3()
    uid = start_upload(s, "k")
    uploads = s3dol.in_flight_uploads(s)
    assert ("k", uid) in uploads and ("k", "other") not in uploads
    assert ("other", uid) not in uploads
    with pytest.raises(KeyError):
        uploads[("k", "other")]
    with pytest.raises(KeyError):
        uploads["not-a-pair"]
    assert "not-a-pair" not in uploads


def test_a_prefix_scoped_store_sees_only_its_uploads_with_relative_keys():
    s = mock_s3()
    inside = start_upload(s3dol.sub(s, "p/"), "x")
    start_upload(s, "q/y")
    uploads = s3dol.in_flight_uploads(s3dol.sub(s, "p/"))
    assert list(uploads) == [("x", inside)]


def test_a_key_that_is_only_a_prefix_of_another_is_not_matched():
    s = mock_s3()
    uid = start_upload(s, "ab")
    uploads = s3dol.in_flight_uploads(s)
    assert ("a", uid) not in uploads


def test_anonymous_stores_cannot_abort():
    s = mock_s3(anon=True)
    uploads = s3dol.in_flight_uploads(s)
    with pytest.raises(CredentialsError):
        del uploads[("k", "id")]


def test_refuses_a_wrapped_store():
    from dol import wrap_kvs

    with pytest.raises(s3dol.ConfigurationError):
        s3dol.in_flight_uploads(wrap_kvs(mock_s3(), key_decoder=str))



def test_the_wire_calls():
    class Client:
        def __init__(self):
            self.calls = []

        def get_paginator(self, name):
            outer = self

            class P:
                def paginate(self, **kw):
                    outer.calls.append((name, kw))
                    return [
                        {"Uploads": [{"Key": "p/k", "UploadId": "u1"}]},
                        {"Uploads": []},
                    ]

            return P()

        def abort_multipart_upload(self, **kw):
            self.calls.append(("abort", kw))

    from s3dol.capabilities import BucketInFlightUploads

    client = Client()
    uploads = BucketInFlightUploads(bucket="in-flight-bucket", prefix="p/")
    type(uploads).client = property(lambda self: client)
    try:
        assert list(uploads) == [("k", "u1")]
        del uploads[("k", "u1")]
    finally:
        del type(uploads).client
    assert client.calls[0] == (
        "list_multipart_uploads",
        {"Bucket": "in-flight-bucket", "Prefix": "p/"},
    )
    assert client.calls[1] == (
        "abort",
        {"Bucket": "in-flight-bucket", "Key": "p/k", "UploadId": "u1"},
    )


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
        client.create_bucket(Bucket="in-flight-bucket")
        store = BucketStore("in-flight-bucket", connection=connection, prefix="p/")
        uid = client.create_multipart_upload(Bucket="in-flight-bucket", Key="p/big")[
            "UploadId"
        ]
        client.create_multipart_upload(Bucket="in-flight-bucket", Key="other/x")
        uploads = s3dol.in_flight_uploads(store)
        assert list(uploads) == [("big", uid)]
        assert uploads[("big", uid)].initiated is not None
        del uploads[("big", uid)]
        assert list(uploads) == []
        with pytest.raises(KeyError):
            del uploads[("big", uid)]


def test_items_and_values_come_from_one_listing():
    s = mock_s3()
    uid = start_upload(s, "k")
    uploads = s3dol.in_flight_uploads(s)
    calls = []
    real = uploads._op_list_uploads_pages
    uploads._op_list_uploads_pages = lambda **kw: (calls.append(kw), real(**kw))[1]
    [(key, upload)] = list(uploads.items())
    assert key == ("k", uid) and upload.upload_id == uid
    assert [u.upload_id for u in uploads.values()] == [uid]
    assert len(calls) == 2  # one listing each, not one per upload


def test_a_missing_bucket_is_not_a_silent_false():
    s = mock_s3(bucket_exists=False)
    with pytest.raises(s3dol.BucketNotFound):
        ("k", "id") in s3dol.in_flight_uploads(s)


def test_a_refused_abort_is_never_a_keyerror(monkeypatch):
    from botocore.exceptions import ClientError

    s = mock_s3()
    uploads = s3dol.in_flight_uploads(s)

    def refuse(_id, upload_id):
        raise ClientError(
            {"Error": {"Code": "AccessDenied", "Message": "no"},
             "ResponseMetadata": {"HTTPStatusCode": 403}},
            "AbortMultipartUpload",
        )

    monkeypatch.setattr(uploads, "_op_abort_upload", refuse)
    import dataclasses

    uploads.connection = dataclasses.replace(
        uploads.connection, deny_means_absent=True
    )
    with pytest.raises(s3dol.AccessDenied):
        del uploads[("k", "id")]


def test_a_provider_without_multipart_says_not_supported():
    s = mock_s3()
    uploads = s3dol.in_flight_uploads(s)
    from types import SimpleNamespace

    row = SimpleNamespace(name="nomp", capabilities=SimpleNamespace(multipart=False))
    uploads._resolution = lambda: SimpleNamespace(preset=row)
    with pytest.raises(s3dol.NotSupported):
        list(uploads)
    with pytest.raises(s3dol.NotSupported):
        del uploads[("k", "id")]


def test_an_upload_at_the_prefix_itself_is_skipped_and_odd_keys_survive():
    s = mock_s3()
    scoped = s3dol.sub(s, "p/")
    start_upload(s, "p/")  # the exact-prefix marker
    odd = start_upload(scoped, "a b+c%d é")
    uploads = s3dol.in_flight_uploads(scoped)
    assert list(uploads) == [("a b+c%d é", odd)]
    del uploads[("a b+c%d é", odd)]
    assert list(uploads) == []


def test_pickle_round_trip_lists_the_same_uploads():
    s = mock_s3()
    uid = start_upload(s, "k")
    uploads = s3dol.in_flight_uploads(s)
    again = pickle.loads(pickle.dumps(uploads))
    assert list(again) == [("k", uid)]
