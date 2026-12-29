"""What a ``Resolution`` and the report of ``diagnose()`` show of the values they were given
(made-up ones). No AWS, no network."""

import dataclasses
import io
import pickle
import re
from pathlib import Path
from types import SimpleNamespace

import pytest

from s3dol._diagnose import diagnose
from s3dol.base import BucketReader
from s3dol.connection import S3Connection, resolve
from s3dol.errors import (
    ConfigurationError,
    InvalidEndpoint,
    PresetHostMismatch,
    redact_url,
)
from s3dol.presets import detect_preset
from s3dol.tests import test_connection

pytestmark = pytest.mark.s3_free

#: The values of the same test for the repr of a connection
_TEXTS = next(
    mark.args[1]
    for mark in test_connection.test_repr_shows_no_userinfo_or_query_in_any_field.pytestmark
    if mark.args[0] == "text"
)
_SETTINGS = {
    **test_connection._FIELDS,
    "addressing_style": lambda text: S3Connection(addressing_style=text),
    "checksum": lambda text: S3Connection(checksum=text),
    "preset": lambda text: S3Connection(preset=text),
    "client_kwargs value": lambda text: S3Connection(client_kwargs={"x": text}),
    "pinned region": lambda text: S3Connection(preset="tigris", region_name=text),
}
_ENVIRON = (
    "AWS_ENDPOINT_URL_S3",
    "AWS_ENDPOINT_URL",
    "AWS_DEFAULT_REGION",
    "AWS_PROFILE",
    "AWS_REQUEST_CHECKSUM_CALCULATION",
)


def _all_texts_shown(make, environ):
    """What is shown of a connection: its resolution, the report, and their errors"""
    try:
        spec = make()
        yield diagnose(spec, environ=environ, aws_config={}, file=io.StringIO())
        resolution = resolve(spec, environ)
        yield from (repr(resolution), str(resolution), str(resolution.notes))
        yield resolution.credential_provenance
        for f in dataclasses.fields(resolution):
            yield repr(getattr(resolution, f.name))
    except ValueError as error:
        yield str(error)


@pytest.mark.parametrize("text", _TEXTS)
@pytest.mark.parametrize("field", _SETTINGS)
def test_resolution_and_report_are_display_safe_for_any_field(field, text):
    for shown in _all_texts_shown(lambda: _SETTINGS[field](text), {}):
        assert "sEkR3t" not in shown and "VALUE" not in shown


@pytest.mark.parametrize("text", _TEXTS)
@pytest.mark.parametrize("name", _ENVIRON)
@pytest.mark.parametrize("preset", [None, "aws", "r2"])
def test_resolution_and_report_are_display_safe_for_the_environment(name, text, preset):
    for shown in _all_texts_shown(lambda: S3Connection(preset=preset), {name: text}):
        assert "sEkR3t" not in shown and "VALUE" not in shown


@pytest.mark.parametrize("text", _TEXTS)
@pytest.mark.parametrize(
    "name", ["endpoint_url", "region_name", "profile_name", "profile", "preset"]
)
def test_the_arguments_of_the_report_are_display_safe(name, text):
    for environ in ({}, {"AWS_ACCESS_KEY_ID": "AK", "AWS_SECRET_ACCESS_KEY": "x"}):
        report = diagnose(
            environ=environ, aws_config={}, file=io.StringIO(), **{name: text}
        )
        assert "sEkR3t" not in report and "VALUE" not in report


def test_names_are_shown_only_as_names():
    text = "AKIAEXAMPLE:sEkR3tVALUE"
    for field in ("region_name", "profile", "credentials"):
        spec = test_connection._FIELDS[field](text)
        report = diagnose(spec, environ={}, aws_config={}, file=io.StringIO())
        for shown in (repr(resolve(spec, {})), report):
            assert "sEkR3tVALUE" not in shown and "REDACTED" in shown


def test_ordinary_values_are_shown_as_given():
    spec = S3Connection(
        endpoint_url="https://minio.internal:9000/base",
        region_name="us-east-1",
        profile="me@corp",
        verify="/opt/openssl@3/corp-ca.pem",
    )
    resolution = resolve(spec, {"AWS_PROFILE": "corp/admin"})
    report = diagnose(
        spec, environ={"AWS_PROFILE": "corp/admin"}, aws_config={}, file=io.StringIO()
    )
    for text in (repr(resolution), report):
        for shown in (
            "'https://minio.internal:9000/base'",
            "'us-east-1'",
            "profile:me@corp",
            "'/opt/openssl@3/corp-ca.pem'",
            "corp/admin",
        ):
            assert shown in text
    # what is used is what was given
    assert resolution.endpoint_url.value == "https://minio.internal:9000/base"
    assert tuple(resolution.verify) == ("/opt/openssl@3/corp-ca.pem", "verify=", True)


def test_an_endpoint_holds_no_at_sign():
    user_info = "user:p/w"
    for text in (f"https://{user_info}@minio.internal", "https://minio.internal/a@b"):
        with pytest.raises(InvalidEndpoint) as error:
            S3Connection(endpoint_url=text)
        assert "p/w" not in str(error.value)


USER_INFO = "user:sEkR3tVALUE"


@pytest.mark.parametrize(
    "endpoint, shown",
    [
        ("https://s3.eu-central-1.wasabisys.com/a@b", None),
        (f"https://{USER_INFO}@s3.eu-central-1.wasabisys.com", None),
        (f"//{USER_INFO}@s3.eu-central-1.wasabisys.com", None),
        ("https://user:p/sEkR3tVALUE@s3.eu-central-1.wasabisys.com", "REDACTED"),
        ("//sEkR3tVALUE@s3.eu-central-1.wasabisys.com", "REDACTED"),
        ("s3.eu-central-1.wasabisys.com#sEkR3tVALUE", None),
    ],
)
def test_the_endpoint_of_the_environment_is_used_as_it_is(endpoint, shown):
    """What is read from it is read from ``redact_url``, not from the form to display"""
    for source in ({"environ": {"AWS_ENDPOINT_URL": endpoint}}, _aws_config(endpoint)):
        resolution = resolve(S3Connection(), **{"environ": {}, **source})
        assert resolution.endpoint_url.value == redact_url(endpoint)
        assert "sEkR3tVALUE" not in repr(resolution)
        assert shown is None or shown in repr(resolution)
        detected = detect_preset(redact_url(endpoint))
        if detected is not None:
            assert resolution.preset is detected
            assert resolution.region_name.value == "eu-central-1"


def _aws_config(endpoint):
    return {"aws_config": {"profiles": {"default": {"endpoint_url": endpoint}}}}


def test_the_guard_sees_the_endpoint_of_the_environment_as_it_is():
    environ = {"AWS_ENDPOINT_URL": "https://s3.eu-central-1.wasabisys.com/a@b"}
    with pytest.raises(PresetHostMismatch):
        resolve(S3Connection(preset="aws"), environ)


def test_a_region_is_shown_as_a_name_by_its_own_repr_too():
    spec = S3Connection(region_name="AKIAEXAMPLE:sEkR3tVALUE")
    region = resolve(spec, {}).region_name
    assert repr(region) == (
        "Sourced(value='REDACTED', source='region_name=', passed=True)"
    )
    assert region.value == "AKIAEXAMPLE:sEkR3tVALUE"
    assert pickle.loads(pickle.dumps(region)) == region


@pytest.mark.parametrize(
    "value", [("AKIA", "sEkR3tVALUE"), {"a": "sEkR3tVALUE"}, b"sEkR3tVALUE"], ids=str
)
@pytest.mark.parametrize(
    "name", ["profile", "region_name", "verify", "signature_version", "preset"]
)
def test_what_is_no_text_is_shown_by_its_type(name, value):
    report = diagnose(environ={}, aws_config={}, file=io.StringIO(), **{name: value})
    assert "sEkR3tVALUE" not in report and f"<{type(value).__name__}>" in report


@pytest.mark.parametrize(
    "name, value",
    [
        ("verify", True),
        ("verify", None),
        ("verify", Path("/etc/ca.pem")),
        ("anon", True),
    ],
)
def test_plain_arguments_are_shown(name, value):
    report = diagnose(environ={}, aws_config={}, file=io.StringIO(), **{name: value})
    shown = str(value) if isinstance(value, Path) else value
    assert re.search(rf"\b{name} += {re.escape(repr(shown))}", report)


@pytest.mark.parametrize("name", ["addressing_style", "checksum"])
def test_a_wrong_setting_is_quoted_only_if_it_is_a_name(name):
    with pytest.raises(ConfigurationError, match="got 'auto'"):
        S3Connection(**{name: "auto"})
    with pytest.raises(ConfigurationError, match="got 'REDACTED'"):
        S3Connection(**{name: "AKIAEXAMPLE:sEkR3tVALUE"})


def test_an_endpoint_that_cannot_be_split_is_refused_without_its_text():
    with pytest.raises(InvalidEndpoint) as error:
        S3Connection(endpoint_url=f"https://{USER_INFO}@ho\u2100st")
    assert "sEkR3tVALUE" not in str(error.value)


def test_stores_show_the_endpoint_display_safe(monkeypatch):
    endpoint = "https://user:p/sEkR3tVALUE@minio.internal"
    monkeypatch.setenv("AWS_ENDPOINT_URL_S3", endpoint)
    store = BucketReader("bucket")
    assert "sEkR3tVALUE" not in f"{store!r} {store._endpoint_label()}"
    built = SimpleNamespace(meta=SimpleNamespace(endpoint_url=endpoint))
    object.__setattr__(store.connection, "_client", built)
    assert "sEkR3tVALUE" not in f"{store!r} {store._endpoint_label()}"
