"""Writes send a ``Content-Type`` (#35): guessed from the key, off, fixed, or computed."""

import io
import pickle

import pytest

import s3dol

from s3dol.writes import (
    IfAbsentWrites,
    SimpleWrites,
    TransferWrites,
    simple_writes,
    transfer_writes,
)

pytestmark = pytest.mark.s3_free


class _Client:
    def __init__(self):
        self.calls = []

    def put_object(self, **kw):
        self.calls.append(("put", kw))

    def upload_fileobj(self, fileobj, bucket, key, **kw):
        self.calls.append(("upload", dict(Key=key, **kw)))


def _csv_or_none(key):
    return "text/csv" if key.endswith(".dat") else None


@pytest.mark.parametrize("cls", [TransferWrites, SimpleWrites, IfAbsentWrites])
def test_default_guesses_from_the_extension(cls):
    c = _Client()
    cls()(c, "b", "song.mp3", b"v")
    assert c.calls[0][1]["ContentType"] == "audio/mpeg"


@pytest.mark.parametrize("cls", [TransferWrites, SimpleWrites, IfAbsentWrites])
def test_unguessable_key_sends_nothing(cls):
    c = _Client()
    cls()(c, "b", "noext", b"v")
    assert "ContentType" not in c.calls[0][1]


@pytest.mark.parametrize("cls", [TransferWrites, SimpleWrites, IfAbsentWrites])
def test_none_keeps_the_old_behaviour(cls):
    c = _Client()
    cls(content_type=None)(c, "b", "song.mp3", b"v")
    assert "ContentType" not in c.calls[0][1]


def test_fixed_and_callable():
    c = _Client()
    SimpleWrites(content_type="application/x-foo")(c, "b", "a.mp3", b"v")
    SimpleWrites(content_type=_csv_or_none)(c, "b", "a.dat", b"v")
    assert [k["ContentType"] for _, k in c.calls] == ["application/x-foo", "text/csv"]


def test_streamed_upload_passes_extra_args():
    c = _Client()
    transfer_writes()(c, "b", "clip.mp4", io.BytesIO(b"x"))
    kind, kw = c.calls[0]
    assert kind == "upload" and kw["ExtraArgs"] == {"ContentType": "video/mp4"}


def test_streamed_upload_without_type_has_no_extra_args():
    c = _Client()
    transfer_writes()(c, "b", "noext", io.BytesIO(b"x"))
    assert "ExtraArgs" not in c.calls[0][1]


def test_large_bytes_go_through_upload_with_the_type():
    c = _Client()
    TransferWrites(multipart_threshold=1)(c, "b", "a.json", b"xx")
    assert c.calls[0][1]["ExtraArgs"] == {"ContentType": "application/json"}


def test_strategies_with_content_type_pickle():
    for s in (simple_writes(content_type=_csv_or_none), TransferWrites(content_type="a/b")):
        assert pickle.loads(pickle.dumps(s)) == s


@pytest.mark.parametrize(
    "key, expected",
    [("a.json.gz", "application/gzip"), ("a.tar.bz2", None), ("p.html", None), ("i.svg", None)],
)
def test_guess_never_mislabels_compressed_or_active_types(key, expected):
    c = _Client()
    SimpleWrites()(c, "b", key, b"v")
    assert c.calls[0][1].get("ContentType") == expected


def test_active_type_can_be_set_explicitly():
    c = _Client()
    SimpleWrites(content_type="text/html")(c, "b", "p.html", b"v")
    assert c.calls[0][1]["ContentType"] == "text/html"


def test_a_typo_spec_is_refused():
    with pytest.raises(ValueError, match="content_type"):
        SimpleWrites(content_type="mp3")(_Client(), "b", "a.mp3", b"v")


def test_a_stores_put_if_absent_follows_its_content_type():
    from types import SimpleNamespace

    from s3dol.base import BucketStore

    for spec, expect in [(None, None), ("x/y", "x/y"), ("guess", "audio/mpeg")]:
        c = _Client()
        me = SimpleNamespace(writes=SimpleWrites(content_type=spec), client=c, bucket="b")
        BucketStore._op_write_if_absent(me, "a.mp3", b"v")
        assert c.calls[0][1].get("ContentType") == expect


def test_the_fake_records_what_the_strategy_sends():
    from s3dol.testing import mock_s3

    s = mock_s3()
    s["song.mp3"] = b"x"
    s["noext"] = b"x"
    s["page.html"] = b"x"
    info = s3dol.info(s)
    assert info["song.mp3"].content_type == "audio/mpeg"
    assert info["noext"].content_type == "binary/octet-stream"
    assert info["page.html"].content_type == "binary/octet-stream"
    s2 = mock_s3(writes=simple_writes(content_type="x/y"))
    s2["a.mp3"] = b"x"
    assert s3dol.info(s2)["a.mp3"].content_type == "x/y"
    s3 = mock_s3(writes=simple_writes(content_type=None))
    s3["a.mp3"] = b"x"
    assert s3dol.info(s3)["a.mp3"].content_type == "binary/octet-stream"
    s3dol.handles(s)["clip.mp4"].write(b"x")
    assert s3dol.info(s)["clip.mp4"].content_type == "video/mp4"


def test_a_handle_writes_with_its_stores_strategy():
    from s3dol.testing import mock_s3

    s = mock_s3(writes=simple_writes(content_type="x/y"))
    s3dol.handles(s)["a.mp3"].write(b"x")
    assert s3dol.info(s)["a.mp3"].content_type == "x/y"


def test_a_real_handle_sends_the_stores_strategy():
    c = _Client()
    h = s3dol.ObjectHandle("b", "a.mp3", writes=simple_writes(content_type=None))
    h.connection = type("C", (), {"client": c, "anon": False})()
    h.write(b"x")
    assert "ContentType" not in c.calls[0][1]
    default = s3dol.ObjectHandle("b", "a.mp3")
    default.connection = h.connection
    default.write(b"x")
    assert c.calls[1][1]["ContentType"] == "audio/mpeg"


@pytest.mark.parametrize(
    "key",
    ["feed.rss", "feed.atom", "a.xsl", "a.xslt", "a.mathml", "a.rdf", "a.xhtml", "a.mht"],
)
def test_guess_never_gives_a_type_a_browser_runs_script_in(key, monkeypatch):
    """Every ``+xml`` type, XSL and ``message/*`` (mhtml) is left unset, so the object
    downloads instead of rendering inline. The types are pinned here, since the host's
    ``mime.types`` decides what a guess finds."""
    from s3dol import writes

    table = {
        "rss": "application/rss+xml",
        "atom": "application/atom+xml",
        "xsl": "application/xslt+xml",
        "xslt": "application/xslt+xml",
        "mathml": "application/mathml+xml",
        "rdf": "application/rdf+xml",
        "xhtml": "application/xhtml+xml",
        "mht": "message/rfc822",
    }
    monkeypatch.setattr(
        writes.mimetypes,
        "guess_type",
        lambda k, strict=False: (table[k.rsplit(".", 1)[1]], None),
    )
    assert writes.resolve_content_type("guess", key) is None


@pytest.mark.parametrize(
    "key, mime",
    [
        ("a.docx", "application/vnd.openxmlformats-officedocument.wordprocessingml.document"),
        ("a.xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
        ("a.pptx", "application/vnd.openxmlformats-officedocument.presentationml.presentation"),
        ("a.epub", "application/epub+zip"),
        ("a.ps", "application/postscript"),
    ],
)
def test_types_browsers_only_download_keep_their_type(key, mime, monkeypatch):
    """The active-type pattern must not catch Office files (``openxmlformats``), epub
    or PostScript: browsers download them, and they had their type before."""
    from s3dol import writes

    monkeypatch.setattr(writes.mimetypes, "guess_type", lambda k, strict=False: (mime, None))
    assert writes.resolve_content_type("guess", key) == mime
