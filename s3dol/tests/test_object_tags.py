"""Object tags as a MutableMapping[str, str] per object."""

import dataclasses
from types import SimpleNamespace

import pytest

import s3dol
from s3dol.errors import CredentialsError
from s3dol.testing import mock_s3

pytestmark = pytest.mark.s3_free


def _tags(**kw):
    s = mock_s3(data={"k": b"x", "other": b"y"})
    return s, s3dol.object_tags(s)["k"]


def test_set_get_delete_and_iterate():
    _, t = _tags()
    assert dict(t) == {}
    t["env"] = "prod"
    t["team"] = "a"
    assert t["env"] == "prod" and "team" in t and len(t) == 2
    del t["env"]
    assert dict(t) == {"team": "a"}
    with pytest.raises(KeyError):
        t["env"]
    with pytest.raises(KeyError):
        del t["env"]


def test_tags_are_per_object_and_replace_clear_update():
    s, t = _tags()
    other = s3dol.object_tags(s)["other"]
    t.update({"a": "1", "b": "2"}, c="3")
    assert dict(t) == {"a": "1", "b": "2", "c": "3"} and dict(other) == {}
    t.replace({"z": "9"})
    assert dict(t) == {"z": "9"}
    t.clear()
    assert dict(t) == {}


def test_update_is_one_read_modify_write():
    s, t = _tags()
    owner = t._owner
    puts = []
    real = owner._op_put_tags
    owner._op_put_tags = lambda _id, tags: (puts.append(tags), real(_id, tags))[1]
    t.update({"a": "1", "b": "2"})
    assert len(puts) == 1


def test_limits_and_types():
    _, t = _tags()
    with pytest.raises(s3dol.ConfigurationError):
        t.replace({str(i): "v" for i in range(11)})
    with pytest.raises(TypeError):
        t["a"] = 1


def test_a_missing_object_is_not_a_keyerror_so_defaults_cannot_hide_it():
    s = mock_s3()
    t = s3dol.object_tags(s)["nope"]
    for call in (lambda: dict(t), lambda: t.get("a"), lambda: t.pop("a", None), lambda: "a" in t):
        with pytest.raises(s3dol.S3Error):
            call()
    with pytest.raises(s3dol.S3Error):
        t["a"] = "b"


def test_invalid_tags_are_refused_before_the_wire():
    _, t = _tags()
    for bad in ({"aws:x": "v"}, {"": "v"}, {"k" * 129: "v"}, {"k": "v" * 257}):
        with pytest.raises(s3dol.ConfigurationError):
            t.replace(bad)


def test_a_noop_update_writes_nothing_and_an_overwrite_drops_tags():
    s, t = _tags()
    t["a"] = "1"
    puts = []
    real = t._owner._op_put_tags
    t._owner._op_put_tags = lambda _id, tags: (puts.append(tags), real(_id, tags))[1]
    t.update({"a": "1"})
    assert puts == []
    s["k"] = b"new"
    assert dict(t) == {}


def test_a_refused_read_is_never_a_missing_object(monkeypatch):
    from botocore.exceptions import ClientError

    s, t = _tags()

    def refuse(_id):
        raise ClientError(
            {"Error": {"Code": "AccessDenied", "Message": "no"}, "ResponseMetadata": {"HTTPStatusCode": 403}},
            "GetObjectTagging",
        )

    monkeypatch.setattr(t._owner, "_op_get_tags", refuse)
    t._owner.connection = dataclasses.replace(t._owner.connection, deny_means_absent=True)
    with pytest.raises(s3dol.AccessDenied):
        dict(t)


def test_anonymous_cannot_write_and_deleting_the_object_drops_its_tags():
    s = mock_s3(data={"k": b"x"}, anon=True)
    with pytest.raises(CredentialsError):
        s3dol.object_tags(s)["k"]["a"] = "b"
    s2, t = _tags()
    t["a"] = "b"
    del s2["k"]
    s2["k"] = b"new"
    assert dict(s3dol.object_tags(s2)["k"]) == {}


def test_a_provider_without_tagging_says_not_supported():
    s, t = _tags()
    row = SimpleNamespace(name="no", capabilities=SimpleNamespace(object_tagging=False))
    t._owner._resolution = lambda: SimpleNamespace(preset=row)
    with pytest.raises(s3dol.NotSupported):
        dict(t)
    with pytest.raises(s3dol.NotSupported):
        t["a"] = "b"


def test_a_refused_write_is_never_a_keyerror(monkeypatch):
    from botocore.exceptions import ClientError

    s, t = _tags()
    owner = t._owner

    def refuse(_id, tags):
        raise ClientError(
            {
                "Error": {"Code": "AccessDenied", "Message": "no"},
                "ResponseMetadata": {"HTTPStatusCode": 403},
            },
            "PutObjectTagging",
        )

    monkeypatch.setattr(owner, "_op_put_tags", refuse)
    owner.connection = dataclasses.replace(owner.connection, deny_means_absent=True)
    with pytest.raises(s3dol.AccessDenied):
        t["a"] = "b"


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
        connection.client.create_bucket(Bucket="tagged-bucket")
        store = BucketStore("tagged-bucket", connection=connection, prefix="p/")
        store["a"] = b"x"
        tags = s3dol.object_tags(store)["a"]
        tags["env"] = "prod"
        tags.update(team="t")
        raw = connection.client.get_object_tagging(Bucket="tagged-bucket", Key="p/a")
        assert {t["Key"]: t["Value"] for t in raw["TagSet"]} == {"env": "prod", "team": "t"}
        del tags["env"]
        tags.clear()
        assert dict(tags) == {}
        with pytest.raises(s3dol.S3Error):
            dict(s3dol.object_tags(store)["missing"])
