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
    a["embedding"] = b"\x01\x02"
    a["note"] = bytearray(b"hi")
    assert a["embedding"] == b"\x01\x02" and a["note"] == b"hi"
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


def test_wire_calls_with_a_recording_client():
    calls = []

    class Body:
        def read(self):
            return b"payload"

    class Client:
        def list_object_annotations(self, **kw):
            calls.append(("list", kw))
            if "ContinuationToken" not in kw:
                return {"Annotations": [{"AnnotationName": "a"}], "NextContinuationToken": "t"}
            return {"Annotations": [{"AnnotationName": "b"}]}

        def get_object_annotation(self, **kw):
            calls.append(("get", kw))
            return {"AnnotationPayload": Body()}

        def put_object_annotation(self, **kw):
            calls.append(("put", kw))

        def delete_object_annotation(self, **kw):
            calls.append(("delete", kw))

    from s3dol.base import BucketStore

    store = BucketStore("b", prefix="p/")
    owner = s3dol.object_annotations(store)
    owner.__class__ = type("W", (type(owner),), {"client": property(lambda self: Client())})
    a = owner["k"]
    assert list(a) == ["a", "b"]  # two pages
    assert a["a"] == b"payload"
    a["a"] = b"z"
    assert calls[-1] == (
        "put",
        {"Bucket": "b", "Key": "p/k", "AnnotationName": "a", "AnnotationPayload": b"z"},
    )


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
