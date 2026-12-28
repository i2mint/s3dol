"""A folder to a store and back: content, links, resuming, corruption, bad manifests."""

import errno
import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor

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
    problems = s3dol.verify_tree(store, manifest)
    s3dol.push_tree(store, hub, manifest, keys=problems)
    assert s3dol.verify_tree(store, manifest) == {}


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


@pytest.mark.parametrize("bad", ["../x", "/etc/x", "a/../../x", "", "."])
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
    with pytest.raises(ValueError, match="broken"):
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


# -- what an adversarial review broke in the first version


def _round_trip(root, back, **pull):
    store, manifest = mock_s3(), s3dol.tree_manifest(root)
    s3dol.push_tree(store, root, manifest)
    assert s3dol.verify_tree(store, manifest) == {}
    s3dol.pull_tree(store, back, manifest, **pull)
    assert s3dol.tree_manifest(back) == manifest


def test_a_bare_string_is_one_pattern_not_its_characters(hub):
    manifest = s3dol.tree_manifest(hub, exclude="*.lock")
    assert "blobs/aa/w" in manifest["files"] and "ab/x.lock" not in manifest["files"]


@pytest.mark.skipif(os.name == "nt", reason="names Windows does not allow")
def test_odd_names_empty_folders_and_executables_come_back(tmp_path):
    root = tmp_path / "root"
    (root / "empty/inner").mkdir(parents=True)
    for name in ("back\\slash", "co:lon", "sp ace", "é", "run.sh"):
        (root / name).write_text(name)
    (root / "run.sh").chmod(0o755)
    (root / "model:latest").symlink_to("co:lon")
    _round_trip(root, tmp_path / "back")
    assert os.access(tmp_path / "back/run.sh", os.X_OK)
    assert not os.access(tmp_path / "back/sp ace", os.X_OK)


def test_links_through_linked_folders_reach_the_same_file(tmp_path):
    root = tmp_path / "root"
    (root / "deep/dir").mkdir(parents=True)
    (root / "a").mkdir()
    (root / "deep/x").write_text("RIGHT")
    (root / "deep/dir/y").write_text("y")
    (root / "a/x").write_text("WRONG")
    (root / "a/d").symlink_to("../deep/dir")
    (root / "a/l").symlink_to("d/../x")  # the system goes to deep/x, not a/x
    (root / "a/m").symlink_to("d/y")
    store, manifest = mock_s3(), s3dol.tree_manifest(root)
    s3dol.push_tree(store, root, manifest)
    s3dol.pull_tree(store, tmp_path / "back", manifest)
    assert (tmp_path / "back/a/l").read_text() == "RIGHT"
    assert (tmp_path / "back/a/m").read_text() == "y"


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="no named pipes here")
def test_a_pipe_or_a_loop_is_refused_not_skipped(tmp_path):
    os.mkfifo(tmp_path / "pipe")
    with pytest.raises(ValueError, match="pipe"):
        s3dol.tree_manifest(tmp_path)
    loop = tmp_path / "loop"
    loop.mkdir()
    (loop / "a").symlink_to("b")
    (loop / "b").symlink_to("a")
    with pytest.raises(ValueError, match="broken"):
        s3dol.tree_manifest(loop)


@pytest.mark.parametrize("fail_on", ["link", "target_parent"])
def test_pull_retries_a_link_replaced_during_resolution(tmp_path, monkeypatch, fail_on):
    target = tmp_path / "folder" / "blob"
    target.parent.mkdir()
    target.write_bytes(b"data")
    link = tmp_path / "latest"
    manifest = {"files": {}, "links": {"latest": "folder/blob"}}
    busy = link if fail_on == "link" else target.parent
    realpath = os.path.realpath
    failures = 0

    def replaced(path, *args, **kwargs):
        nonlocal failures
        if path == busy and failures < 2:
            failures += 1
            raise OSError(errno.EINVAL, "link replaced")
        return realpath(path, *args, **kwargs)

    monkeypatch.setattr(os.path, "realpath", replaced)
    assert s3dol.pull_tree(mock_s3(), tmp_path, manifest) == ["latest"]
    assert failures == 2
    assert link.read_bytes() == b"data"
    assert s3dol.pull_tree(mock_s3(), tmp_path, manifest) == []


@pytest.mark.parametrize("code, attempts", [(errno.EINVAL, 3), (errno.EACCES, 1)])
def test_pull_propagates_resolution_errors(tmp_path, monkeypatch, code, attempts):
    realpath = os.path.realpath
    calls = 0

    def fail(path, *args, **kwargs):
        nonlocal calls
        if path == tmp_path / "latest":
            calls += 1
            raise OSError(code, "cannot resolve")
        return realpath(path, *args, **kwargs)

    monkeypatch.setattr(os.path, "realpath", fail)
    manifest = {"files": {}, "links": {"latest": "blob"}}
    with pytest.raises(OSError) as exc:
        s3dol.pull_tree(mock_s3(), tmp_path, manifest)
    assert exc.value.errno == code
    assert calls == attempts


def test_concurrent_pulls_of_one_tree(hub, tmp_path):
    for i in range(100):
        (hub / f"m2/l{i}").symlink_to("empty")
    manifest = s3dol.tree_manifest(hub)
    store = mock_s3()
    s3dol.push_tree(store, hub, manifest)
    for i in range(5):
        back = tmp_path / f"back{i}"
        with ThreadPoolExecutor(8) as pool:
            jobs = [
                pool.submit(s3dol.pull_tree, store, back, manifest) for _ in range(8)
            ]
        assert [j.result() is not None for j in jobs] == [True] * 8
        assert s3dol.tree_manifest(back) == manifest


def test_a_local_file_that_differs_is_not_silently_replaced(hub, tmp_path):
    manifest = s3dol.tree_manifest(hub)
    store = mock_s3()
    s3dol.push_tree(store, hub, manifest)
    local = hub / "blobs/aa/w"
    local.write_bytes(b"weights, and work not pushed yet")
    with pytest.raises(FileExistsError, match="blobs/aa/w"):
        s3dol.pull_tree(store, hub, manifest)
    assert s3dol.pull_tree(store, hub, manifest, differing="keep") == []
    assert local.read_bytes().endswith(b"pushed yet")
    local.write_bytes(b"WEIGHTS")  # the same size: only a hash can tell
    assert s3dol.pull_tree(store, hub, manifest) == []
    pull = dict(check="sha256", differing="replace")
    assert s3dol.pull_tree(store, hub, manifest, **pull) == ["blobs/aa/w"]
    assert local.read_bytes() == b"weights"


def test_a_broken_link_is_repaired(hub, tmp_path):
    back = tmp_path / "back"
    (back / "m1/blobs").mkdir(parents=True)
    (back / "m1/blobs/w").symlink_to("gone")
    _round_trip(hub, back)


def test_pull_does_not_write_through_a_link_that_leaves_the_root(hub, tmp_path):
    manifest = s3dol.tree_manifest(hub)
    store = mock_s3()
    s3dol.push_tree(store, hub, manifest)
    (tmp_path / "back").mkdir()
    (tmp_path / "outside").mkdir()
    (tmp_path / "back/m2").symlink_to(tmp_path / "outside")
    with pytest.raises(ValueError, match="outside"):
        s3dol.pull_tree(store, tmp_path / "back", manifest)
    assert not list((tmp_path / "outside").iterdir())


class _CutConnection(Exception):
    pass


def test_a_cut_connection_is_retried_and_verify_goes_on(hub, monkeypatch):
    from s3dol.testing import FakeObjectHandle

    trees = sys.modules["s3dol.trees"]
    monkeypatch.setattr(trees.time, "sleep", lambda seconds: None)
    manifest = s3dol.tree_manifest(hub)
    store = mock_s3()
    s3dol.push_tree(store, hub, manifest)
    read, cuts = FakeObjectHandle.read, []

    def flaky(self, **kwargs):
        cuts.append(self.key)
        if len(cuts) < needed:
            raise _CutConnection()
        return read(self, **kwargs)

    monkeypatch.setattr(FakeObjectHandle, "read", flaky)
    needed = 3
    assert s3dol.verify_tree(store, manifest) == {}
    cuts.clear()
    needed = 10**9
    problems = s3dol.verify_tree(store, manifest)
    assert (
        list(problems) == ["blobs/aa/w"] and "_CutConnection" in problems["blobs/aa/w"]
    )


def test_an_error_stops_the_files_not_started():
    import time

    from s3dol.trees import _for_each

    started = []

    def work(i):
        started.append(i)
        time.sleep(0.5 if i == 0 else 0.01)
        if i == 1:
            raise OSError("denied")

    with pytest.raises(OSError, match="denied"):
        _for_each(work, range(500), max_workers=2)
    assert len(started) < 100


# -- and what the second review broke


def test_a_link_that_leads_elsewhere_differs(hub, tmp_path):
    root = tmp_path / "root"
    for v in ("v1", "v2"):
        (root / v).mkdir(parents=True)
        (root / v / "x").write_text(v)
    (root / "latest").symlink_to("v2")
    store, manifest = mock_s3(), s3dol.tree_manifest(root)
    s3dol.push_tree(store, root, manifest)
    (root / "latest").unlink()
    (root / "latest").symlink_to("v1")
    with pytest.raises(FileExistsError, match="latest"):
        s3dol.pull_tree(store, root, manifest)
    assert s3dol.pull_tree(store, root, manifest, differing="keep") == []
    assert s3dol.pull_tree(store, root, manifest, differing="replace") == ["latest"]
    assert (root / "latest/x").read_text() == "v2"
    back = tmp_path / "back"  # and when what it should lead to is not here yet
    (back / "v1").mkdir(parents=True)
    (back / "latest").symlink_to("v1")
    with pytest.raises(FileExistsError, match="latest"):
        s3dol.pull_tree(store, back, manifest)
    s3dol.pull_tree(store, back, manifest, differing="replace")
    assert s3dol.tree_manifest(back) == manifest


def test_links_made_inside_a_locally_linked_folder_resolve(tmp_path):
    root, back = tmp_path / "root", tmp_path / "back"
    (root / "d").mkdir(parents=True)
    (root / "x").write_text("x")
    (root / "d/l").symlink_to("../x")
    store, manifest = mock_s3(), s3dol.tree_manifest(root)
    s3dol.push_tree(store, root, manifest)
    (back / "real/deep").mkdir(parents=True)
    (back / "d").symlink_to("real/deep")
    assert s3dol.pull_tree(store, back, manifest) == ["x", "d/l"]
    assert (back / "d/l").read_text() == "x"
    assert s3dol.pull_tree(store, back, manifest) == []


def test_nothing_is_made_outside_before_the_refusal(tmp_path):
    root, back, outside = (tmp_path / n for n in ("root", "back", "outside"))
    (root / "out/sub/deep").mkdir(parents=True)
    (root / "a").write_text("a")
    (root / "out/sub/deep/f").write_text("f")
    store, manifest = mock_s3(), s3dol.tree_manifest(root)
    s3dol.push_tree(store, root, manifest)
    back.mkdir(), outside.mkdir()
    (back / "out").symlink_to(outside)
    with pytest.raises(ValueError, match="outside"):
        s3dol.pull_tree(store, back, manifest)
    assert not list(outside.iterdir()) and not (back / "a").exists()


def test_a_file_another_process_just_brought_does_not_differ(
    hub, tmp_path, monkeypatch
):
    from pathlib import Path

    trees = sys.modules["s3dol.trees"]
    manifest = s3dol.tree_manifest(hub)
    store = mock_s3()
    s3dol.push_tree(store, hub, manifest)
    back, real = tmp_path / "back", Path.stat
    late = back / "blobs/aa/w"

    def stat(self, **kwargs):
        if self == late and not real(tmp_path).st_mode & 0o1000:
            tmp_path.chmod(0o1755)  # the first look only
            late.parent.mkdir(parents=True)
            late.write_bytes(b"weights")
            raise FileNotFoundError(str(self))
        return real(self, **kwargs)

    monkeypatch.setattr(trees.Path, "stat", stat)
    s3dol.pull_tree(store, back, manifest)
    monkeypatch.undo()
    assert s3dol.tree_manifest(back) == manifest


def test_unfinished_downloads_are_not_part_of_a_tree(hub):
    manifest = s3dol.tree_manifest(hub)
    (hub / "blobs/.s3dol-0a.part").write_text("half")
    (hub / ".s3dol-0b.part").write_text("half")
    assert s3dol.tree_manifest(hub) == manifest


def test_the_last_read_error_is_an_s3_error(hub, tmp_path, monkeypatch):
    from s3dol.testing import FakeObjectHandle

    monkeypatch.setattr(sys.modules["s3dol.trees"].time, "sleep", lambda seconds: None)
    manifest = s3dol.tree_manifest(hub)
    store = mock_s3()
    s3dol.push_tree(store, hub, manifest)

    def cut(self, **kwargs):
        raise _CutConnection()

    monkeypatch.setattr(FakeObjectHandle, "read", cut)
    with pytest.raises(s3dol.S3Error, match="blobs/aa/w"):
        s3dol.pull_tree(store, tmp_path / "back", manifest)
