"""Bucket configuration as one mapping, from a table of sub-resources."""

import dataclasses
import pickle

import pytest

import s3dol
from s3dol.errors import CredentialsError
from s3dol.subresources import S3_BUCKET_CONFIG, Subresource, SubresourceMapping
from s3dol.testing import mock_s3

pytestmark = pytest.mark.s3_free

CORS = {"CORSRules": [{"AllowedMethods": ["GET"], "AllowedOrigins": ["*"]}]}


def test_set_get_delete_and_membership():
    cfg = s3dol.bucket_config(mock_s3())
    assert "cors" not in cfg and list(cfg) == []
    with pytest.raises(KeyError):
        cfg["cors"]
    cfg["cors"] = CORS
    assert cfg["cors"] == CORS and "cors" in cfg and list(cfg) == ["cors"]
    del cfg["cors"]
    assert "cors" not in cfg
    with pytest.raises(KeyError):
        del cfg["cors"]


def test_policy_is_a_dict_here_and_a_string_on_the_wire():
    s = mock_s3()
    cfg = s3dol.bucket_config(s)
    cfg["policy"] = {"Version": "2012-10-17", "Statement": []}
    assert s._backing.config["policy"] == '{"Version": "2012-10-17", "Statement": []}'
    assert cfg["policy"] == {"Version": "2012-10-17", "Statement": []}
    cfg["policy"] = '{"Version": "x"}'  # a str is accepted on write
    assert cfg["policy"] == {"Version": "x"}


def test_always_set_rows_appear_only_when_non_empty_and_cannot_be_removed():
    cfg = s3dol.bucket_config(mock_s3())
    assert "versioning" not in cfg
    with pytest.raises(KeyError):
        cfg["versioning"]
    assert cfg.get("versioning", "d") == "d"
    cfg["versioning"] = {"Status": "Enabled"}
    assert "versioning" in cfg and list(cfg) == ["versioning"]
    with pytest.raises(s3dol.NotSupported, match="cannot be removed"):
        del cfg["versioning"]


def test_unknown_names_are_a_keyerror_naming_the_known_ones():
    cfg = s3dol.bucket_config(mock_s3())
    with pytest.raises(KeyError, match="known"):
        cfg["nope"]
    with pytest.raises(KeyError):
        cfg["nope"] = {}
    assert "nope" not in cfg


def test_len_and_iteration_count_what_is_set():
    cfg = s3dol.bucket_config(mock_s3())
    cfg["cors"] = CORS
    cfg["tagging"] = {"TagSet": [{"Key": "a", "Value": "b"}]}
    assert len(cfg) == 2 and set(cfg) == {"cors", "tagging"}


def test_anonymous_cannot_write_and_a_missing_bucket_is_not_a_silent_false():
    with pytest.raises(CredentialsError):
        s3dol.bucket_config(mock_s3(anon=True))["cors"] = CORS
    with pytest.raises(s3dol.BucketNotFound):
        "cors" in s3dol.bucket_config(mock_s3(bucket_exists=False))


def test_a_provider_without_a_sub_resource_is_skipped_in_iteration():
    from botocore.exceptions import ClientError

    s = mock_s3()
    cfg = s3dol.bucket_config(s)
    cfg["cors"] = CORS
    real = cfg._call_raw

    def call(method, **kw):
        if method == "get_bucket_replication":
            raise ClientError(
                {"Error": {"Code": "NotImplemented", "Message": "x"}, "ResponseMetadata": {"HTTPStatusCode": 501}},
                method,
            )
        return real(method, **kw)

    cfg._call_raw = call
    assert list(cfg) == ["cors"]


def test_a_refused_read_is_access_denied_not_absent():
    from botocore.exceptions import ClientError

    cfg = s3dol.bucket_config(mock_s3())

    def call(method, **kw):
        raise ClientError(
            {"Error": {"Code": "AccessDenied", "Message": "no"}, "ResponseMetadata": {"HTTPStatusCode": 403}},
            method,
        )

    cfg._call_raw = call
    cfg.connection = dataclasses.replace(cfg.connection, deny_means_absent=True)
    with pytest.raises(s3dol.AccessDenied):
        cfg["cors"]


def test_put_extra_and_drop_are_applied():
    s = mock_s3()
    cfg = s3dol.bucket_config(s)
    seen = []
    real = cfg._call_raw
    cfg._call_raw = lambda m, **kw: (seen.append((m, kw)), real(m, **kw))[1]
    cfg["lifecycle"] = {"Rules": [], "TransitionDefaultMinimumObjectSize": "all_storage_classes_128K"}
    cfg["versioning"] = {"Status": "Enabled", "MFADelete": "Disabled"}
    assert seen[0][1]["TransitionDefaultMinimumObjectSize"] == "all_storage_classes_128K"
    assert seen[0][1]["LifecycleConfiguration"] == {"Rules": []}
    assert seen[1][1]["VersioningConfiguration"] == {"Status": "Enabled"}


def test_clear_deletes_each_removable_row_once_and_terminates():
    cfg = s3dol.bucket_config(mock_s3())
    cfg["cors"] = CORS
    cfg["versioning"] = {"Status": "Enabled"}
    cfg.clear()
    assert list(cfg) == ["versioning"]


def test_pickles():
    cfg = s3dol.bucket_config(mock_s3())
    again = pickle.loads(pickle.dumps(cfg))
    again["cors"] = CORS
    assert list(again) == ["cors"]


def test_the_mapping_is_boto_generic():
    """Any service whose sub-resources are Get/Put/Delete triples can use the table."""
    store: dict = {}
    spec = Subresource("secret_policy", "get_p", "put_p", "Policy", "delete_p", wrap="Policy", absent=frozenset({"Gone"}))

    class Gone(Exception):
        pass

    def call(method, **kw):
        if method == "put_p":
            store["p"] = kw["Policy"]
            return {}
        if method == "delete_p":
            store.pop("p", None)
            return {}
        if "p" not in store:
            raise Gone()
        return {"Policy": store["p"], "ResponseMetadata": {}}

    m = SubresourceMapping([spec], call, is_absent=lambda e, s: isinstance(e, Gone))
    assert "secret_policy" not in m
    m["secret_policy"] = "x"
    assert m["secret_policy"] == "x" and list(m) == ["secret_policy"]
    del m["secret_policy"]
    assert len(m) == 0


def test_the_table_has_unique_names_and_real_client_methods():
    import boto3

    client = boto3.client("s3", region_name="us-east-1", aws_access_key_id="a", aws_secret_access_key="b")
    names = [spec.name for spec in S3_BUCKET_CONFIG]
    assert len(names) == len(set(names))
    for spec in S3_BUCKET_CONFIG:
        for method in (spec.get, spec.put, spec.delete):
            assert method is None or hasattr(client, method), method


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
        connection.client.create_bucket(Bucket="config-bucket")
        cfg = s3dol.bucket_config(BucketStore("config-bucket", connection=connection))
        assert "cors" not in cfg and "lifecycle" not in cfg and "policy" not in cfg
        cfg["cors"] = CORS
        assert cfg["cors"]["CORSRules"][0]["AllowedMethods"] == ["GET"]
        cfg["lifecycle"] = {
            "Rules": [{"ID": "r", "Status": "Enabled", "Filter": {"Prefix": "tmp/"}, "Expiration": {"Days": 1}}]
        }
        assert cfg["lifecycle"]["Rules"][0]["ID"] == "r"
        cfg["lifecycle"] = cfg["lifecycle"]  # a Get value is a valid Put value
        cfg["tagging"] = {"TagSet": [{"Key": "env", "Value": "t"}]}
        cfg["policy"] = {"Version": "2012-10-17", "Statement": []}
        assert cfg["policy"]["Version"] == "2012-10-17"
        cfg["versioning"] = {"Status": "Enabled"}
        assert cfg["versioning"]["Status"] == "Enabled"
        assert {"cors", "lifecycle", "tagging", "policy", "versioning"} <= set(cfg)
        for name in ("cors", "lifecycle", "tagging", "policy"):
            del cfg[name]
            assert name not in cfg
        with pytest.raises(KeyError):
            cfg["cors"]
