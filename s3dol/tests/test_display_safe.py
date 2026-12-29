"""What a ``Resolution`` and the report of ``diagnose()`` show of the values they were given
(made-up ones). No AWS, no network."""

import copy
import dataclasses
import io
import pickle
import re
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest

from s3dol._diagnose import diagnose
from s3dol.base import BucketReader, EndpointReader
from s3dol.capabilities import BucketObjectAnnotations
from s3dol.connection import S3Connection, StaticCredentials, resolve
from s3dol.errors import (
    ConfigurationError,
    InvalidEndpoint,
    PresetConflict,
    PresetHostMismatch,
    redact_url,
)
from s3dol.presets import Preset, detect_preset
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
SPLIT_INFO = "user:p/sEkR3tVALUE"


@pytest.mark.parametrize(
    "endpoint, shown",
    [
        ("https://s3.eu-central-1.wasabisys.com/a@b", None),
        (f"https://{USER_INFO}@s3.eu-central-1.wasabisys.com", None),
        (f"//{USER_INFO}@s3.eu-central-1.wasabisys.com", None),
        (f"https://{SPLIT_INFO}@s3.eu-central-1.wasabisys.com", "REDACTED"),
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
    endpoint = f"https://{SPLIT_INFO}@minio.internal"
    monkeypatch.setenv("AWS_ENDPOINT_URL_S3", endpoint)
    store = BucketReader("bucket")
    assert "sEkR3tVALUE" not in f"{store!r} {store._endpoint_label()}"
    built = SimpleNamespace(meta=SimpleNamespace(endpoint_url=endpoint))
    object.__setattr__(store.connection, "_client", built)
    assert "sEkR3tVALUE" not in f"{store!r} {store._endpoint_label()}"


@pytest.mark.parametrize(
    "text, shown",
    [
        (f"https://{USER_INFO}#x@minio.internal:9000", "https://REDACTED@"),
        (f"https://{SPLIT_INFO.replace('/', '#')}@minio.internal", "https://REDACTED@"),
        ("https://sEkR3tVALUE?x@minio.internal", "https://REDACTED@"),
        ("sEkR3tVALUE@minio.internal", "REDACTED@minio.internal"),
        ("//sEkR3tVALUE/x@minio.internal", "//REDACTED@minio.internal"),
        ("https://key:sEkR3tVALUE", "https://REDACTED"),
        ("https://key:sEkR3tVALUE.r2.example.invalid/x", "https://REDACTED/x"),
        ("sEkR3tVALUE://key@minio.internal", "REDACTED@minio.internal"),
        ("https://minio.internal#sEkR3tVALUE", "https://minio.internal"),
        *(
            (url, url)
            for url in (
                "https://minio.internal:9000",
                "http://[::1]:9000/base/x",
                "http://[fe80::1%eth0]",
                "http://[FE80::1%25br-lan.100]:9000",
                "http://[::ffff:10.0.0.1]",
                "https://s3.us-gov-west-1.amazonaws.com",
                "minio.internal:9000/",
                "HTTPS://Minio",
            )
        ),
    ],
)
def test_an_endpoint_of_the_environment_is_shown_from_its_own_text(text, shown):
    environ = {"AWS_ENDPOINT_URL": text}
    resolution = resolve(S3Connection(), environ)
    assert resolution.endpoint_url.value == redact_url(text)
    assert resolution.endpoint_url.displayed().value == shown
    for same in (
        resolution.endpoint_url,
        pickle.loads(pickle.dumps(resolution.endpoint_url)),
        copy.copy(resolution.endpoint_url),
    ):
        assert repr(same).startswith(f"Sourced(value={shown!r}, source='env:")
    report = diagnose(environ=environ, aws_config={}, file=io.StringIO())
    assert "sEkR3tVALUE" not in repr(resolution) + report


def test_an_endpoint_of_the_environment_that_cannot_be_split():
    environ = {"AWS_ENDPOINT_URL": f"https://{USER_INFO}@ho\u2100st"}
    with pytest.raises(InvalidEndpoint, match="^AWS_ENDPOINT_URL is not") as error:
        resolve(S3Connection(), environ)
    assert error.value.__suppress_context__
    report = diagnose(environ=environ, aws_config={}, file=io.StringIO())
    assert "sEkR3tVALUE" not in report


def test_a_url_that_cannot_be_split_is_not_quoted():
    with pytest.raises(ValueError, match="^Not a readable URL.$") as error:
        redact_url(f"https://{USER_INFO}@ho\u2100st")
    assert error.value.__suppress_context__


def test_the_host_that_decides_on_annotations_is_the_one_used(monkeypatch):
    host = "s3.us-gov-west-1.amazonaws.com"
    monkeypatch.setenv("AWS_ENDPOINT_URL_S3", f"https://{host}/a@b")
    store = BucketReader("bucket", connection=S3Connection(preset="generic-s3"))
    assert urlsplit(store._endpoint()).hostname == host
    assert urlsplit(store._endpoint_label()).hostname != host
    monkeypatch.setattr(BucketObjectAnnotations, "_op_has_annotations", lambda s: True)
    annotations = BucketObjectAnnotations("bucket", connection=store.connection)
    annotations._require_annotations("GetObjectAnnotation")


def test_a_dataclass_that_extends_a_connection_shows_no_more():
    @dataclasses.dataclass(frozen=True)
    class Extended(S3Connection):
        password: str = None
        label: str = None

    connection = Extended(
        credentials=StaticCredentials("AKIAEXAMPLE", "sEkR3tVALUE"),
        password="sEkR3tVALUE",
        label="mine",
    )
    text = repr(connection)
    assert text.startswith("Extended(") and "sEkR3tVALUE" not in text
    assert "password='***'" in text and "label='mine'" in text


def test_a_class_that_extends_a_connection_keeps_what_it_says_of_its_repr():
    @dataclasses.dataclass(frozen=True)
    class Hidden(S3Connection):
        pin: str = dataclasses.field(default=None, repr=False)

    class Own(S3Connection):
        def __repr__(self):
            return "mine"

    class Child(Own):
        pass

    @dataclasses.dataclass(frozen=True)
    class DataChild(Own):
        pin: str = None

    class Mixin:
        def __repr__(self):
            return "mixed in"

    class Mixed(Mixin, S3Connection):
        pass

    class Plain(S3Connection):
        pass

    class Diamond(Plain, DataChild):
        pass

    @dataclasses.dataclass(frozen=True, slots=True)
    class Slots(S3Connection):
        pin: str = dataclasses.field(default=None, repr=False)

    assert repr(Diamond(pin="1")) == "mine"
    assert repr(Slots(pin="1", anon=True)) == "Slots(anon=True)"
    assert repr(Hidden(pin="1", anon=True)) == "Hidden(anon=True)"
    assert repr(Own()) == repr(Child()) == repr(DataChild(pin="1")) == "mine"
    assert repr(Mixed()) == "mixed in"


@pytest.mark.parametrize(
    "url", ["https://[k:sEkR3tVALUE]", "https://k:sEkR3tVALUE\u2100", "https://[::1"]
)
def test_an_endpoint_that_is_no_url_is_not_quoted(url):
    with pytest.raises(InvalidEndpoint, match="is not a readable URL") as error:
        S3Connection(endpoint_url=url)
    assert error.value.__suppress_context__
    report = diagnose(environ={}, aws_config={}, file=io.StringIO(), endpoint_url=url)
    assert "sEkR3tVALUE" not in report


def test_a_class_that_extends_a_connection_passes_on_what_its_definition_takes():
    class Named:
        def __init_subclass__(cls, name=None, **kwargs):
            super().__init_subclass__(**kwargs)
            cls.name = name

    class Mine(S3Connection, Named, name="mine"):
        pass

    assert Mine.name == "mine"


@pytest.mark.parametrize("host", ["[zz:1]", "[1:2]", "[beef:cafe]", "[1.2.3.4]"])
def test_a_store_has_a_repr_whatever_the_endpoint_of_the_environment(monkeypatch, host):
    monkeypatch.setenv("AWS_ENDPOINT_URL_S3", f"https://a/b@{host}")
    assert repr(BucketReader("bucket")).startswith("BucketReader('bucket'")


def test_the_endpoint_of_a_built_client_is_used_as_it_is():
    store = BucketReader("bucket", connection=S3Connection())
    endpoint = "https://s3.us-gov-west-1.amazonaws.com/a@b"
    built = SimpleNamespace(meta=SimpleNamespace(endpoint_url=endpoint))
    object.__setattr__(store.connection, "_client", built)
    assert store._endpoint() == endpoint != store._endpoint_label()


def test_the_names_of_client_options_are_names():
    connection = S3Connection(client_kwargs={"a=sEkR3tVALUE": 1, "use_ssl": True})
    assert "sEkR3tVALUE" not in repr(connection) and "'use_ssl'" in repr(connection)


ODD_NAME = "AKIAEXAMPLE:sEkR3tVALUE"


def test_the_errors_of_presets_quote_names_only():
    pinned = Preset("mine", "path", "https://minio.internal", ODD_NAME, verified=True)
    with pytest.raises(PresetConflict) as error:
        resolve(S3Connection(preset=pinned, region_name=f"{ODD_NAME}x"), {})
    assert "sEkR3tVALUE" not in str(error.value)
    with pytest.raises(ConfigurationError) as error:
        Preset("mine", addressing_style=ODD_NAME)
    assert "sEkR3tVALUE" not in str(error.value)
    environ = {
        "AWS_ENDPOINT_URL": "https://sEkR3tVALUE/x@s3.eu-central-1.wasabisys.com"
    }
    with pytest.raises(PresetHostMismatch) as error:
        resolve(
            S3Connection(preset="aws"),
            {"AWS_ENDPOINT_URL": "https://s3.eu-central-1.wasabisys.com/sEkR3tVALUE@b"},
        )
    assert "sEkR3tVALUE" not in str(error.value)
    assert "sEkR3tVALUE" not in repr(resolve(S3Connection(), environ))


@pytest.mark.parametrize("key", ["AWS_PROFILE", "AWS_DEFAULT_REGION"])
def test_a_name_of_the_environment_is_shown_as_a_name(key):
    resolution = resolve(S3Connection(), {key: ODD_NAME})
    assert (key, "REDACTED") in resolution.environ_consulted
    assert (key, "prod-1") in resolve(S3Connection(), {key: "prod-1"}).environ_consulted


@pytest.mark.parametrize(
    "arguments",
    [
        {"region_name": ODD_NAME, "endpoint_url": "https://minio.internal"},
        {"region_name": ODD_NAME, "skip_bucket_exists_check": True},
        {"profile_name": ODD_NAME, "resource_kwargs": {"region_name": ODD_NAME}},
        {"profile_name": ODD_NAME, "aws_access_key_id": "AKIAEXAMPLE"},
        {"endpoint_url": f"https://{USER_INFO}"},
    ],
    ids=str,
)
def test_the_comparison_with_v0_shows_names_only(arguments):
    environ = {"AWS_PROFILE": ODD_NAME, "AWS_DEFAULT_REGION": f"{ODD_NAME}y"}
    report = diagnose(environ=environ, aws_config={}, file=io.StringIO(), **arguments)
    assert "sEkR3tVALUE" not in report


def test_the_stores_of_an_endpoint_show_it_display_safe(monkeypatch):
    monkeypatch.setenv("AWS_ENDPOINT_URL_S3", "https://sEkR3tVALUE/x@minio.internal")
    assert (
        repr(EndpointReader())
        == "EndpointReader(endpoint='https://REDACTED@minio.internal')"
    )
