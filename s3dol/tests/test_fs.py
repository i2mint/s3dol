"""The fsspec adapter: an s3dol store as an AbstractFileSystem, and back."""

import pytest

fsspec = pytest.importorskip("fsspec")

import s3dol  # noqa: E402
from s3dol.fs import from_fsspec, to_fsspec  # noqa: E402
from s3dol.testing import mock_s3  # noqa: E402

pytestmark = pytest.mark.s3_free

DATA = {
    "a.txt": b"hello world",
    "d/b.txt": b"bee",
    "d/e/c.txt": b"sea",
}


def _fs():
    store = mock_s3(data=DATA)
    return store, to_fsspec(store)


def test_ls_files_and_directories():
    _, fs = _fs()
    assert sorted(fs.ls("", detail=False)) == ["a.txt", "d"]
    assert sorted(fs.ls("d", detail=False)) == ["d/b.txt", "d/e"]
    kinds = {row["name"]: row["type"] for row in fs.ls("/d/")}
    assert kinds == {"d/b.txt": "file", "d/e": "directory"}
    assert fs.ls("a.txt", detail=False) == ["a.txt"]
    with pytest.raises(FileNotFoundError):
        fs.ls("nope")


def test_info_exists_isdir_and_protocol_stripping():
    _, fs = _fs()
    assert fs.info("a.txt")["size"] == 11
    assert fs.info("s3dol://d")["type"] == "directory"
    assert fs.exists("d/e/c.txt") and not fs.exists("d/zzz")
    assert fs.isdir("d") and fs.isfile("a.txt")
    with pytest.raises(FileNotFoundError):
        fs.info("nope")


def test_cat_and_ranges():
    _, fs = _fs()
    assert fs.cat_file("a.txt") == b"hello world"
    assert fs.cat_file("a.txt", start=6) == b"world"
    assert fs.cat_file("a.txt", start=0, end=5) == b"hello"
    assert fs.cat_file("a.txt", start=-5) == b"world"
    assert fs.cat_file("a.txt", start=3, end=3) == b""
    with pytest.raises(FileNotFoundError):
        fs.cat_file("nope")


def test_open_read_and_write_and_remove():
    store, fs = _fs()
    with fs.open("a.txt", "rb") as f:
        assert f.read(5) == b"hello"
        f.seek(6)
        assert f.read() == b"world"
    with fs.open("new/x.bin", "wb") as f:
        f.write(b"abc")
        f.write(b"def")
    assert store["new/x.bin"] == b"abcdef"
    fs.pipe_file("p.txt", b"piped")
    assert store["p.txt"] == b"piped"
    fs.rm("p.txt")
    assert "p.txt" not in store
    with pytest.raises(NotImplementedError):
        fs.open("a.txt", "ab")
    with pytest.raises(FileNotFoundError):
        fs.open("nope", "rb")


def test_mkdir_is_a_noop_and_glob_walks():
    _, fs = _fs()
    fs.mkdir("anything")
    fs.makedirs("a/b", exist_ok=True)
    assert not fs.exists("anything")
    assert sorted(fs.find("d")) == ["d/b.txt", "d/e/c.txt"]


def test_a_prefixed_store_is_scoped():
    store = mock_s3(data={"p/x": b"1", "q/y": b"2"}, prefix="p/")
    fs = to_fsspec(store)
    assert fs.ls("", detail=False) == ["x"]
    assert fs.cat_file("x") == b"1"


def test_a_wrapped_store_is_refused_not_silently_unwrapped():
    from dol import wrap_kvs

    with pytest.raises(s3dol.ConfigurationError):
        to_fsspec(wrap_kvs(mock_s3(), obj_of_data=lambda v: v))


def test_from_fsspec_is_a_mutable_mapping(tmp_path):
    local = fsspec.filesystem("file")
    mapping = from_fsspec(local, str(tmp_path), create=True)
    mapping["k"] = b"v"
    assert mapping["k"] == b"v" and list(mapping) == ["k"]
    del mapping["k"]
    assert list(mapping) == []


def test_a_pandas_style_round_trip_through_the_filesystem():
    store, fs = _fs()
    import io

    with fs.open("table.csv", "wb") as f:
        f.write(b"a,b\n1,2\n")
    with fs.open("table.csv", "rb") as f:
        assert io.TextIOWrapper(f).read() == "a,b\n1,2\n"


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
        connection.client.create_bucket(Bucket="fs-bucket")
        store = BucketStore("fs-bucket", connection=connection, prefix="root/")
        for key, value in DATA.items():
            store[key] = value
        fs = to_fsspec(store)
        assert sorted(fs.ls("", detail=False)) == ["a.txt", "d"]
        assert sorted(fs.find("")) == ["a.txt", "d/b.txt", "d/e/c.txt"]
        assert fs.info("d")["type"] == "directory" and fs.info("a.txt")["size"] == 11
        assert fs.cat_file("a.txt", start=6, end=9) == b"wor"
        with fs.open("out/y.bin", "wb") as f:
            f.write(b"zz")
        assert store["out/y.bin"] == b"zz"
        fs.rm("out/y.bin")
        assert not fs.exists("out/y.bin")
        with pytest.raises(FileNotFoundError):
            fs.cat_file("missing")
        assert fs.cat_file("a.txt", start=50) == b""  # InvalidRange (416) -> empty
        fs.pipe_file("zero", b"")
        assert fs.cat_file("zero", start=0, end=4) == b""
        fs.copy("a.txt", "c2.txt")
        assert store["c2.txt"] == b"hello world"
        store["mk/"] = b""
        store["mk/k"] = b"1"
        assert sorted(fs.find("mk")) == ["mk/k"]
        with pytest.raises(RuntimeError):
            with fs.open("part", "wb") as f:
                f.write(b"x")
                raise RuntimeError
        assert not fs.exists("part")


def test_a_failed_write_uploads_nothing_and_a_transaction_commits_at_the_end():
    store, fs = _fs()
    with pytest.raises(RuntimeError):
        with fs.open("partial.bin", "wb") as f:
            f.write(b"half")
            raise RuntimeError("boom")
    assert "partial.bin" not in store
    with fs.transaction:
        with fs.open("t.bin", "wb") as f:
            f.write(b"tx")
        assert "t.bin" not in store
    assert store["t.bin"] == b"tx"
    with pytest.raises(RuntimeError):
        with fs.transaction:
            with fs.open("t2.bin", "wb") as f:
                f.write(b"no")
            raise RuntimeError("abort")
    assert "t2.bin" not in store


def test_ranges_past_the_end_are_empty_not_errors():
    store, fs = _fs()
    store["empty"] = b"x"  # replaced below by a real empty object
    fs.pipe_file("empty", b"")
    assert fs.cat_file("a.txt", start=50) == b""
    assert fs.cat_file("a.txt", start=-100) == b"hello world"
    assert fs.cat_file("empty", start=0, end=10) == b""


def test_copy_move_rm_and_create_mode():
    store, fs = _fs()
    fs.copy("a.txt", "copy.txt")
    assert store["copy.txt"] == b"hello world" and store["a.txt"] == b"hello world"
    fs.mv("copy.txt", "moved.txt")
    assert "copy.txt" not in store and store["moved.txt"] == b"hello world"
    fs.rm("d", recursive=True)
    assert not fs.exists("d")
    with pytest.raises(FileNotFoundError):
        fs.rm("nope")
    with pytest.raises(FileExistsError):
        fs.pipe_file("a.txt", b"x", mode="create")
    fs.pipe_file("fresh.txt", b"x", mode="create")
    with pytest.raises(TypeError):
        fs.pipe_file("s.txt", "text")


def test_folder_markers_are_directories_not_files_and_lists_are_stripped():
    store = mock_s3(data={"d/": b"", "d/x": b"1", "k": b"2"})
    fs = to_fsspec(store)
    assert sorted(fs.ls("", detail=False)) == ["d", "k"]
    assert sorted(fs.find("")) == ["d/x", "k"]
    assert fs._strip_protocol(["/a/", "s3dol://b"]) == ["a", "b"]


def test_the_filesystem_pickles():
    import pickle

    _, fs = _fs()
    again = pickle.loads(pickle.dumps(fs))
    assert again.cat_file("a.txt") == b"hello world"
