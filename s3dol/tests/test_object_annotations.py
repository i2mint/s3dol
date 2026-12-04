"""Per-object annotations: a nested MutableMapping[str, bytes] (AWS only)."""

import pytest

import s3dol
from s3dol.errors import CredentialsError
from s3dol.testing import mock_s3

pytestmark = pytest.mark.s3_free


def _ann():
    s = mock_s3(data={"k": b"x"})
    return s, s3dol.object_annotations(s)["k"]


def test_set_get_list_delete():
    _, a = _ann()
    assert list(a) == [] and len(a) == 0 and "e" not in a
    a["embedding"] = b"AQI="
    a["note"] = bytearray(b"hi")
    assert a["embedding"] == b"AQI=" and a["note"] == b"hi"
    assert set(a) == {"embedding", "note"} and len(a) == 2 and "note" in a
    del a["note"]
    assert list(a) == ["embedding"]
    with pytest.raises(KeyError):
        a["note"]
    with pytest.raises(KeyError):
        del a["note"]


def test_payload_and_name_validation_before_the_wire():
    _, a = _ann()
    with pytest.raises(s3dol.ConfigurationError):
        a["e"] = b""
    with pytest.raises(s3dol.ConfigurationError):
        a["e"] = b"x" * (2**20 + 1)
    with pytest.raises(s3dol.ConfigurationError, match="UTF-8"):
        a["e"] = b"\xff\xfe"
    for bad in ("aws-x", "S3thing", "n" * 513):
        with pytest.raises(s3dol.ConfigurationError):
            a[bad] = b"x"
    with pytest.raises(TypeError):
        a["e"] = "text"
    with pytest.raises(TypeError):
        a[""] = b"x"


def test_a_missing_object_is_not_a_keyerror():
    s, _ = _ann()
    gone = s3dol.object_annotations(s)["nope"]
    for call in (lambda: list(gone), lambda: gone.get("a"), lambda: "a" in gone):
        with pytest.raises(s3dol.S3Error):
            call()
    with pytest.raises(s3dol.S3Error):
        gone["a"] = b"x"


def test_anonymous_cannot_write_and_overwrite_drops_annotations():
    with pytest.raises(CredentialsError):
        s3dol.object_annotations(mock_s3(data={"k": b"x"}, anon=True))["k"]["a"] = b"x"
    s, a = _ann()
    a["e"] = b"1"
    s["k"] = b"new"
    assert list(a) == []


def test_a_client_without_the_calls_is_not_supported_with_the_reason():
    s, a = _ann()
    s._backing.has_annotations = False
    with pytest.raises(s3dol.NotSupported, match="botocore"):
        list(a)


def test_only_the_aws_preset_declares_annotations():
    from s3dol.presets import _BUILTIN_PRESETS, DEFAULT_CAPABILITIES

    assert {p.name for p in _BUILTIN_PRESETS if p.capabilities.object_annotations} == {"aws"}
    assert DEFAULT_CAPABILITIES.object_annotations is False


def _row(name):
    import datetime

    return {"AnnotationName": name, "LastModified": datetime.datetime(2026, 1, 1), "Size": 1}


def _stubbed(stubber_setup):
    """A BucketStore whose client is a real boto3 client under a Stubber, so the
    parameter names and shapes are validated against botocore's own model."""
    import boto3
    from botocore.stub import Stubber

    from s3dol.base import BucketStore

    client = boto3.client("s3", region_name="us-east-1", aws_access_key_id="a", aws_secret_access_key="b")
    if not hasattr(client, "put_object_annotation"):
        pytest.skip("botocore without object annotations")
    stubber = Stubber(client)
    stubber_setup(stubber)
    stubber.activate()
    owner = s3dol.object_annotations(BucketStore("b", prefix="p/"))
    owner.__class__ = type("W", (type(owner),), {"client": property(lambda self: client)})
    return owner, stubber


def test_wire_shapes_are_validated_by_botocore_and_pages_are_followed():
    import io

    from botocore.response import StreamingBody

    def setup(st):
        st.add_response(
            "list_object_annotations",
            {"Annotations": [_row("a")], "NextContinuationToken": "t"},
            {"Bucket": "b", "Key": "p/k"},
        )
        st.add_response(
            "list_object_annotations",
            {"Annotations": [_row("b")]},
            {"Bucket": "b", "Key": "p/k", "ContinuationToken": "t"},
        )
        st.add_response(
            "get_object_annotation",
            {"AnnotationPayload": StreamingBody(io.BytesIO(b"payload"), 7)},
            {"Bucket": "b", "Key": "p/k", "AnnotationName": "a"},
        )
        st.add_response(
            "put_object_annotation",
            {},
            {"Bucket": "b", "Key": "p/k", "AnnotationName": "a", "AnnotationPayload": b"z"},
        )

    owner, stubber = _stubbed(setup)
    a = owner["k"]
    assert [n for n in a] == ["a", "b"]  # a comprehension: list(a) would also call len()
    assert a["a"] == b"payload"
    a["a"] = b"z"
    stubber.assert_no_pending_responses()


def test_absent_annotation_is_a_keyerror_and_other_404s_are_not():
    def setup(st):
        st.add_client_error("get_object_annotation", "NoSuchAnnotation", http_status_code=404)
        st.add_client_error("get_object_annotation", "NoSuchKey", http_status_code=404)
        st.add_client_error("get_object_annotation", "SomethingElse", http_status_code=404)

    owner, _ = _stubbed(setup)
    a = owner["k"]
    with pytest.raises(KeyError):
        a["x"]
    with pytest.raises(s3dol.S3Error):
        a["x"]
    with pytest.raises(Exception) as info:
        a["x"]
    assert not isinstance(info.value, KeyError)


def test_an_aws_regional_endpoint_is_not_refused():
    from s3dol.base import BucketStore
    from s3dol.connection import S3Connection

    connection = S3Connection(
        endpoint_url="https://s3.us-east-1.amazonaws.com", anon=True
    )
    owner = s3dol.object_annotations(BucketStore("b", connection=connection))
    owner._require_annotations("X")  # no NotSupported
    other = S3Connection(
        endpoint_url="https://play.example.org", anon=True)
    with pytest.raises(s3dol.NotSupported, match="AWS only"):
        s3dol.object_annotations(BucketStore("b", connection=other))._require_annotations("X")


def test_against_the_installed_botocore_model():
    import boto3

    client = boto3.client("s3", region_name="us-east-1", aws_access_key_id="a", aws_secret_access_key="b")
    if not hasattr(client, "put_object_annotation"):
        pytest.skip("botocore without object annotations")
    model = client.meta.service_model
    for op, needed in (
        ("PutObjectAnnotation", {"AnnotationName", "AnnotationPayload"}),
        ("GetObjectAnnotation", {"AnnotationName"}),
        ("DeleteObjectAnnotation", {"AnnotationName"}),
        ("ListObjectAnnotations", set()),
    ):
        members = set(model.operation_model(op).input_shape.members)
        assert needed <= members and {"Bucket", "Key"} <= members
