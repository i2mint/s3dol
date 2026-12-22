"""A folder to a store and back: content, links, resuming, corruption, bad manifests."""

import json
import os

import pytest

import s3dol
from s3dol.testing import mock_s3

pytestmark = pytest.mark.s3_free


@pytest.fixture
def hub(tmp_path):
    """A Hugging Face style cache: a snapshot links to a blob, which links to a shared one."""
    root = tmp_path / "hub"
    for folder in ("blobs/aa", "m1/blobs", "m1/snapshots/r1", "m2", "ab"):
        (root / folder).mkdir(parents=True)
    (root / "blobs/aa/w").write_bytes(b"weights")
    (root / "m1/blobs/w").symlink_to("../../blobs/aa/w")
    (root / "m1/snapshots/r1/model.bin").symlink_to("../../blobs/w")
    (root / "m2/abs").symlink_to(root / "m1/snapshots/r1/model.bin")  # absolute
    (root / "m2/empty").write_bytes(b"")
    (root / "ab/x.lock").write_bytes(b"")
    return root


def test_round_trip_keeps_content_and_links(hub, tmp_path):
    manifest = json.loads(json.dumps(s3dol.tree_manifest(hub)))
    store = mock_s3(prefix="p/")
    s3dol.push_tree(store, hub, manifest)
    assert s3dol.verify_tree(store, manifest) == {}
    back = tmp_path / "elsewhere"
    s3dol.pull_tree(store, back, manifest)
    assert s3dol.tree_manifest(back) == manifest
    # the absolute link was made relative, so it holds in the new place
    assert (back / "m2/abs").resolve() == (back / "blobs/aa/w").resolve()
    assert (back / "m2/abs").read_bytes() == b"weights"


def test_only_follows_links_and_nothing_else(hub, tmp_path):
    manifest = s3dol.tree_manifest(hub)
    store = mock_s3()
    s3dol.push_tree(store, hub, manifest)
    back = tmp_path / "back"
    created = s3dol.pull_tree(store, back, manifest, only=["m1"])
    assert sorted(created) == ["blobs/aa/w", "m1/blobs/w", "m1/snapshots/r1/model.bin"]
    assert s3dol.pull_tree(store, back, manifest, only=["m1"]) == []
    with pytest.raises(KeyError, match="nope"):
        s3dol.pull_tree(store, back, manifest, only=["nope"])


def test_a_complete_local_tree_needs_no_store(hub):
    manifest = s3dol.tree_manifest(hub)
    assert s3dol.pull_tree(None, hub, manifest) == []


def test_exclude(hub):
    manifest = s3dol.tree_manifest(hub, exclude=["*.lock"])
    assert "ab/x.lock" not in manifest["files"] and "m2/empty" in manifest["files"]


def test_push_resumes_and_resends_what_changed(hub):
    manifest = s3dol.tree_manifest(hub)
    store = mock_s3()
    store["blobs/aa/w"] = b"weights"
    assert "blobs/aa/w" not in s3dol.push_tree(store, hub, manifest)
    (hub / "blobs/aa/w").write_bytes(b"WEIGHTS")  # same size, new content
    new = s3dol.tree_manifest(hub)
    assert s3dol.push_tree(store, hub, new, previous=manifest) == ["blobs/aa/w"]
    assert s3dol.verify_tree(store, new) == {}


def test_verify_names_the_missing_and_the_corrupt(hub):
    manifest = s3dol.tree_manifest(hub)
    store = mock_s3()
    s3dol.push_tree(store, hub, manifest)
    store["blobs/aa/w"] = b"wrights"
    del store["m2/empty"]
    assert s3dol.verify_tree(store, manifest) == {
        "blobs/aa/w": "sha256 differs",
        "m2/empty": "missing",
    }


def test_a_corrupt_download_leaves_no_file(hub, tmp_path):
    manifest = s3dol.tree_manifest(hub)
    store = mock_s3()
    s3dol.push_tree(store, hub, manifest)
    store["blobs/aa/w"] = b"wrights"
    back = tmp_path / "back"
    with pytest.raises(ValueError, match="sha256"):
        s3dol.pull_tree(store, back, manifest, only=["blobs"])
    assert [f for _, _, files in os.walk(back) for f in files] == []


def test_pull_checks_the_disk_first(hub, tmp_path):
    manifest = s3dol.tree_manifest(hub)
    manifest["files"]["blobs/aa/w"]["size"] = 2**62
    with pytest.raises(OSError, match="free"):
        s3dol.pull_tree(mock_s3(), tmp_path / "back", manifest)


@pytest.mark.parametrize("bad", ["../x", "/etc/x", "a/../../x", "a\\..\\x", "C:/x", ""])
def test_a_manifest_cannot_write_outside_the_root(bad, tmp_path):
    entry = {"size": 1, "sha256": "0"}
    with pytest.raises(ValueError, match="inside the tree"):
        s3dol.pull_tree(mock_s3(), tmp_path / "r", {"files": {bad: entry}, "links": {}})
    with pytest.raises(ValueError, match="inside the tree"):
        links = {"ok": bad}
        s3dol.pull_tree(mock_s3(), tmp_path / "r", {"files": {}, "links": links})
    assert not (tmp_path / "r").exists()


def test_links_that_cannot_be_restored_are_refused(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (tmp_path / "outside").write_bytes(b"x")
    (root / "l").symlink_to("../outside")
    with pytest.raises(ValueError, match="outside the tree"):
        s3dol.tree_manifest(root)
    (root / "l").unlink()
    (root / "l").symlink_to("gone")
    with pytest.raises(ValueError, match="not in the tree"):
        s3dol.tree_manifest(root)


def test_a_missing_folder_is_an_error_not_an_empty_tree(tmp_path):
    with pytest.raises(NotADirectoryError):
        s3dol.tree_manifest(tmp_path / "nope")


def test_round_trip_through_boto3(hub, tmp_path, monkeypatch):
    """The real client (moto), with a file large enough to go in parts."""
    moto = pytest.importorskip("moto")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    (hub / "big").write_bytes(os.urandom(9 * 2**20))
    with moto.mock_aws():
        store = s3dol.s3_store("tree-bucket", prefix="p/", on_missing_bucket="create")
        store["probe"] = b""  # makes the bucket
        manifest = s3dol.tree_manifest(hub)
        assert s3dol.push_tree(store, hub, manifest) == list(manifest["files"])
        assert s3dol.push_tree(store, hub, manifest) == []
        assert s3dol.verify_tree(store, manifest) == {}
        s3dol.pull_tree(store, tmp_path / "back", manifest)
    assert s3dol.tree_manifest(tmp_path / "back") == manifest
