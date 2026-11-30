"""Conditional writes: put-if-absent as a function and as a write strategy."""

import pickle

import pytest

import s3dol
from s3dol.errors import KeyExists, ObjectNotFound, classify_client_error
from s3dol.testing import _client_error, mock_s3
from s3dol.writes import IfAbsentWrites, put_if_absent_writes

pytestmark = pytest.mark.s3_free


def test_put_if_absent_writes_once_and_reports_it():
    s = mock_s3()
    assert s3dol.put_if_absent(s, "k", b"first") is True
    assert s3dol.put_if_absent(s, "k", b"second") is False
    assert s["k"] == b"first"  # the loser did not overwrite


def test_put_if_absent_resolves_the_stores_prefix():
    s = mock_s3(prefix="p/")
    assert s3dol.put_if_absent(s, "k", b"v")
    assert s._backing.data == {"p/k": b"v"}


def test_put_if_absent_refuses_anonymous_stores():
    with pytest.raises(s3dol.CredentialsError):
        s3dol.put_if_absent(mock_s3(anon=True), "k", b"v")


def test_put_if_absent_refuses_a_read_only_store():
    reader = s3dol.handles(mock_s3())  # a sibling store: not a writable BucketStore
    with pytest.raises(s3dol.ConfigurationError):
        s3dol.put_if_absent(reader, "k", b"v")


def test_put_if_absent_accepts_a_file_ref(tmp_path):
    path = tmp_path / "f.bin"
    path.write_bytes(b"from a file")
    s = mock_s3()
    assert s3dol.put_if_absent(s, "k", s3dol.Filepath(str(path)))
    assert s["k"] == b"from a file"


def test_put_if_absent_creates_a_missing_bucket_when_asked():
    s = mock_s3(bucket_exists=False)
    s.on_missing_bucket = "create"
    assert s3dol.put_if_absent(s, "k", b"v")


# -- the strategy: every s[k] = v is write-once


def test_the_strategy_makes_setitem_raise_key_exists():
    s = mock_s3(writes=put_if_absent_writes())
    s["k"] = b"first"
    with pytest.raises(KeyExists) as info:
        s["k"] = b"second"
    assert s["k"] == b"first"
    assert "k" in str(info.value)


def test_key_exists_is_not_a_key_error():
    # A present key must not look like a missing one to `.get(k, default)` callers.
    assert issubclass(KeyExists, s3dol.S3Error)
    assert not issubclass(KeyExists, KeyError)


def test_default_stores_still_overwrite():
    s = mock_s3()
    s["k"] = b"1"
    s["k"] = b"2"
    assert s["k"] == b"2"


def test_the_strategy_pickles_like_every_strategy():
    strategy = put_if_absent_writes()
    assert pickle.loads(pickle.dumps(strategy)) == strategy == IfAbsentWrites()


# -- the wire: what the real strategy sends, and how a 412 is classified


class _Client:
    def __init__(self):
        self.calls = []

    def put_object(self, **kwargs):
        self.calls.append(kwargs)


def test_the_strategy_sends_if_none_match_star():
    client = _Client()
    put_if_absent_writes()(client, "b", "k", b"v")
    assert client.calls == [dict(Bucket="b", Key="k", Body=b"v", IfNoneMatch="*")]


def test_the_strategy_reads_a_stream_into_memory():
    import io

    client = _Client()
    put_if_absent_writes()(client, "b", "k", io.BytesIO(b"streamed"))
    assert client.calls[0]["Body"] == b"streamed"
    assert client.calls[0]["IfNoneMatch"] == "*"


@pytest.mark.parametrize("code, status", [("PreconditionFailed", 412), ("412", 412)])
def test_a_412_on_put_classifies_as_key_exists(code, status):
    assert classify_client_error("PutObject", code, status).kind == "key_exists"


def test_a_412_elsewhere_is_left_alone():
    assert classify_client_error("GetObject", "PreconditionFailed", 412).kind == "unknown"


def test_the_racing_writers_get_exactly_one_winner():
    s = mock_s3()
    results = [s3dol.put_if_absent(s, "slot", str(i).encode()) for i in range(5)]
    assert results.count(True) == 1 and results.index(True) == 0
