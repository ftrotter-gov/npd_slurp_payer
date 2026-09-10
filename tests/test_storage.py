"""A15/A16: storage backends -- local dir + versioned S3 (moto), identical tree."""

import csv

import boto3
import pytest
from moto import mock_aws

from storage import LocalDirBackend, S3Backend, make_backend


# --- A15: local backend ------------------------------------------------------
def test_local_backend_write_exists(tmp_path):
    b = LocalDirBackend(root=str(tmp_path))
    assert b.exists(rel_path="a/b.json") is False
    b.write(rel_path="a/b.json", data=b'{"x":1}')
    assert b.exists(rel_path="a/b.json") is True
    assert (tmp_path / "a" / "b.json").read_bytes() == b'{"x":1}'


def test_local_backend_append(tmp_path):
    b = LocalDirBackend(root=str(tmp_path))
    with b.open_append(rel_path="report.csv") as fh:
        w = csv.writer(fh)
        w.writerow(["h1", "h2"])
        w.writerow(["a", "b"])
    with b.open_append(rel_path="report.csv") as fh:
        csv.writer(fh).writerow(["c", "d"])
    rows = list(csv.reader((tmp_path / "report.csv").open()))
    assert rows == [["h1", "h2"], ["a", "b"], ["c", "d"]]


# --- A16: S3 backend against moto --------------------------------------------
@mock_aws
def test_s3_backend_write_exists():
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-test")
    b = S3Backend(bucket="payer-test", prefix="raw", client=client)
    assert b.exists(rel_path="host/x.json") is False
    b.write(rel_path="host/x.json", data=b'{"y":2}')
    assert b.exists(rel_path="host/x.json") is True
    got = client.get_object(Bucket="payer-test", Key="raw/host/x.json")["Body"].read()
    assert got == b'{"y":2}'


@mock_aws
def test_s3_backend_append_read_modify_write():
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-test")
    b = S3Backend(bucket="payer-test", prefix="", client=client)
    with b.open_append(rel_path="report.csv") as fh:
        csv.writer(fh).writerow(["h1", "h2"])
    with b.open_append(rel_path="report.csv") as fh:
        csv.writer(fh).writerow(["a", "b"])
    body = client.get_object(Bucket="payer-test", Key="report.csv")["Body"].read()
    rows = list(csv.reader(body.decode().splitlines()))
    assert rows == [["h1", "h2"], ["a", "b"]]


# --- A15/A16: identical rel_path + bytes -> identical object tree -------------
@mock_aws
def test_local_and_s3_produce_same_tree(tmp_path):
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-test")
    local = make_backend(kind="local", root=str(tmp_path))
    s3 = make_backend(kind="s3", bucket="payer-test", client=client)

    payloads = {"host/a/b.json": b'{"a":1}', "host/c.json": b'{"c":3}'}
    for rel, data in payloads.items():
        local.write(rel_path=rel, data=data)
        s3.write(rel_path=rel, data=data)

    for rel, data in payloads.items():
        assert (tmp_path / rel).read_bytes() == data
        assert client.get_object(Bucket="payer-test", Key=rel)["Body"].read() == data


# --- factory validation ------------------------------------------------------
def test_make_backend_requires_root_for_local():
    with pytest.raises(ValueError):
        make_backend(kind="local")


def test_make_backend_requires_bucket_for_s3():
    with pytest.raises(ValueError):
        make_backend(kind="s3")


def test_make_backend_unknown_kind():
    with pytest.raises(ValueError):
        make_backend(kind="ftp", root="x")
