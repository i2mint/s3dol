"""Writes send a ``Content-Type`` (#35): guessed from the key, off, fixed, or computed."""

import io
import pickle

import pytest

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
