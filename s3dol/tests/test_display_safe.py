"""What a ``Resolution`` and the report of ``diagnose()`` show of the values they were given
(made-up ones). No AWS, no network."""

import dataclasses
import io

import pytest

from s3dol._diagnose import diagnose
from s3dol.connection import S3Connection, resolve
from s3dol.errors import InvalidEndpoint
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
