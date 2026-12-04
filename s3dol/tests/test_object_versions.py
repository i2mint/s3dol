"""Object versions and delete markers as a mapping: list, look up, remove one."""

import dataclasses
import pickle
from types import SimpleNamespace

import pytest

import s3dol
from s3dol.errors import CredentialsError
from s3dol.testing import add_version, mock_s3

pytestmark = pytest.mark.s3_free


def _store():
    s = mock_s3()
    add_version(s, "doc.txt", "v1", size=3)
    add_version(s, "doc.txt", "v2", size=5, is_latest=True)
    add_version(s, "gone.txt", "d1", is_delete_marker=True, is_latest=True)
    return s


def test_lists_versions_and_delete_markers_as_key_id_pairs():
    versions = s3dol.object_versions(_store(), permanent_delete=True)
    assert sorted(versions) == [("doc.txt", "v1"), ("doc.txt", "v2"), ("gone.txt", "d1")]
    v = versions[("doc.txt", "v2")]
    assert isinstance(v, s3dol.ObjectVersion)
    assert (v.size, v.is_latest, v.is_delete_marker) == (5, True, False)
    assert versions[("gone.txt", "d1")].is_delete_marker


def test_del_removes_one_version_only():
    s = _store()
    versions = s3dol.object_versions(s, permanent_delete=True)
    del versions[("doc.txt", "v1")]
    assert ("doc.txt", "v1") not in versions and ("doc.txt", "v2") in versions
    del versions[("doc.txt", "v1")]  # idempotent, like the store's own del


def test_lookup_membership_and_bad_keys():
    versions = s3dol.object_versions(_store(), permanent_delete=True)
    assert ("doc.txt", "v2") in versions and ("doc.txt", "nope") not in versions
    with pytest.raises(KeyError):
        versions[("doc.txt", "nope")]
    with pytest.raises(KeyError):
        versions["doc.txt"]
    assert "doc.txt" not in versions


def test_a_key_that_is_a_prefix_of_another_is_not_matched():
    s = mock_s3()
    add_version(s, "ab", "v1")
    assert ("a", "v1") not in s3dol.object_versions(s)


def test_scoped_stores_see_relative_keys():
    s = mock_s3()
    add_version(s3dol.sub(s, "p/"), "x", "v1")
    add_version(s, "q/y", "v1")
    assert list(s3dol.object_versions(s3dol.sub(s, "p/"))) == [("x", "v1")]


def test_items_and_values_come_from_one_listing():
    versions = s3dol.object_versions(_store(), permanent_delete=True)
    calls = []
    real = versions._op_list_versions_pages
    versions._op_list_versions_pages = lambda **kw: (calls.append(kw), real(**kw))[1]
    assert len(list(versions.items())) == 3
    assert len(list(versions.values())) == 3
    assert len(calls) == 2


def test_anonymous_cannot_remove_and_missing_bucket_is_not_a_silent_false():
    with pytest.raises(CredentialsError):
        del s3dol.object_versions(mock_s3(anon=True), permanent_delete=True)[("k", "v")]
    with pytest.raises(s3dol.BucketNotFound):
        ("k", "v") in s3dol.object_versions(mock_s3(bucket_exists=False))


def test_a_provider_without_versioning_says_not_supported():
    versions = s3dol.object_versions(_store(), permanent_delete=True)
    row = SimpleNamespace(name="nov", capabilities=SimpleNamespace(versioning=False))
    versions._resolution = lambda: SimpleNamespace(preset=row)
    with pytest.raises(s3dol.NotSupported):
        list(versions)
    with pytest.raises(s3dol.NotSupported):
        del versions[("k", "v")]


def test_a_refused_delete_is_never_a_keyerror(monkeypatch):
    from botocore.exceptions import ClientError

    versions = s3dol.object_versions(_store(), permanent_delete=True)

    def refuse(_id, version_id):
        raise ClientError(
            {
                "Error": {"Code": "AccessDenied", "Message": "no"},
                "ResponseMetadata": {"HTTPStatusCode": 403},
            },
            "DeleteObject",
        )

    monkeypatch.setattr(versions, "_op_delete_version", refuse)
    versions.connection = dataclasses.replace(versions.connection, deny_means_absent=True)
    with pytest.raises(s3dol.AccessDenied):
        del versions[("doc.txt", "v1")]


def test_pickle_round_trip():
    versions = s3dol.object_versions(_store(), permanent_delete=True)
    assert sorted(pickle.loads(pickle.dumps(versions))) == sorted(versions)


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
        client.create_bucket(Bucket="versioned-bucket")
        client.put_bucket_versioning(
            Bucket="versioned-bucket", VersioningConfiguration={"Status": "Enabled"}
        )
        store = BucketStore("versioned-bucket", connection=connection, prefix="p/")
        v1 = client.put_object(Bucket="versioned-bucket", Key="p/a", Body=b"1")["VersionId"]
        v2 = client.put_object(Bucket="versioned-bucket", Key="p/a", Body=b"22")["VersionId"]
        client.put_object(Bucket="versioned-bucket", Key="other/b", Body=b"x")
        marker = client.delete_object(Bucket="versioned-bucket", Key="p/a")["VersionId"]
        versions = s3dol.object_versions(store, permanent_delete=True)
        assert sorted(versions) == sorted([("a", v1), ("a", v2), ("a", marker)])
        assert versions[("a", marker)].is_delete_marker and versions[("a", marker)].is_latest
        assert versions[("a", v2)].size == 2
        del versions[("a", marker)]  # the object comes back
        assert store["a"] == b"22"
        del versions[("a", v1)]
        assert sorted(versions) == sorted([("a", v2)])


def test_del_is_refused_unless_permanent_delete_is_set():
    s = _store()
    versions = s3dol.object_versions(s)
    with pytest.raises(s3dol.NotSupported, match="permanent_delete"):
        del versions[("doc.txt", "v1")]
    assert ("doc.txt", "v1") in versions


def test_bad_key_messages_name_the_id():
    with pytest.raises(KeyError, match="version_id"):
        s3dol.object_versions(_store())["x"]
