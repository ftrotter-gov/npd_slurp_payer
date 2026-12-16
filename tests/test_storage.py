"""A15/A16: storage backends -- local dir + versioned S3 (moto), identical tree."""

import csv
from datetime import datetime, timezone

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


# --- streaming write_fileobj (bounded-RAM manifest upload, OOM fix) -----------
def test_local_backend_write_fileobj(tmp_path):
    """LocalDirBackend.write_fileobj streams a file object to rel_path without a
    full-payload in-memory copy, and is idempotent (last write wins)."""
    import io as _io
    b = LocalDirBackend(root=str(tmp_path))
    b.write_fileobj(rel_path="host/manifest.csv", fileobj=_io.BytesIO(b"a,b\n1,2\n"))
    assert (tmp_path / "host" / "manifest.csv").read_bytes() == b"a,b\n1,2\n"
    # overwrite (last write wins), and no leftover .tmp sibling
    b.write_fileobj(rel_path="host/manifest.csv", fileobj=_io.BytesIO(b"a,b\n3,4\n"))
    assert (tmp_path / "host" / "manifest.csv").read_bytes() == b"a,b\n3,4\n"
    assert not (tmp_path / "host" / "manifest.csv.tmp").exists()


def test_local_backend_write_fileobj_from_tempfile(tmp_path):
    """The exact step_30 shape: spill rows to a NamedTemporaryFile, then stream
    it up by reopening in binary mode."""
    import os as _os
    import tempfile as _tf
    b = LocalDirBackend(root=str(tmp_path))
    t = _tf.NamedTemporaryFile(mode="w", encoding="utf-8", newline="", delete=False)
    try:
        w = csv.writer(t)
        w.writerow(["source_url", "resource_type"])
        w.writerow(["https://p.example/x", "Practitioner"])
        t.flush()
        t.close()
        with open(t.name, "rb") as fh:
            b.write_fileobj(rel_path="lineage/data_lineage.csv", fileobj=fh)
    finally:
        try:
            _os.unlink(t.name)
        except OSError:
            pass
    rows = list(csv.reader((tmp_path / "lineage" / "data_lineage.csv").open()))
    assert rows == [["source_url", "resource_type"],
                    ["https://p.example/x", "Practitioner"]]


@mock_aws
def test_s3_backend_write_fileobj():
    """S3Backend.write_fileobj uses the boto3 managed transfer (upload_fileobj)
    so a large manifest streams to S3 in parts instead of a single in-RAM body."""
    import io as _io
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-test")
    b = S3Backend(bucket="payer-test", prefix="split", client=client)
    b.write_fileobj(rel_path="host/data_lineage.csv",
                    fileobj=_io.BytesIO(b"col\nv1\nv2\n"))
    got = client.get_object(
        Bucket="payer-test", Key="split/host/data_lineage.csv")["Body"].read()
    assert got == b"col\nv1\nv2\n"


@mock_aws
def test_local_and_s3_write_fileobj_agree(tmp_path):
    """Same file object bytes -> identical object at the same rel_path on both
    backends (config-only backend swap holds for the streaming path too)."""
    import io as _io
    payload = b"a,b,c\n" + b"1,2,3\n" * 1000
    local = LocalDirBackend(root=str(tmp_path))
    local.write_fileobj(rel_path="h/m.csv", fileobj=_io.BytesIO(payload))
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-test")
    s3 = S3Backend(bucket="payer-test", prefix="", client=client)
    s3.write_fileobj(rel_path="h/m.csv", fileobj=_io.BytesIO(payload))
    assert (tmp_path / "h" / "m.csv").read_bytes() == payload
    assert client.get_object(Bucket="payer-test", Key="h/m.csv")["Body"].read() == payload


# --- streaming read_fileobj (bounded-RAM shard consume, Step-50 merge OOM fix) --
def test_local_backend_read_fileobj(tmp_path):
    """LocalDirBackend.read_fileobj streams an object INTO a file object and reports
    True; a missing key reports False and writes nothing."""
    import io as _io
    b = LocalDirBackend(root=str(tmp_path))
    b.write(rel_path="host/shard.csv", data=b"col\nv1\nv2\n")
    buf = _io.BytesIO()
    assert b.read_fileobj(rel_path="host/shard.csv", fileobj=buf) is True
    assert buf.getvalue() == b"col\nv1\nv2\n"
    miss = _io.BytesIO()
    assert b.read_fileobj(rel_path="host/nope.csv", fileobj=miss) is False
    assert miss.getvalue() == b""


@mock_aws
def test_s3_backend_read_fileobj():
    """S3Backend.read_fileobj uses the boto3 managed transfer (download_fileobj)
    and returns False (not an exception) for a missing key, mirroring read()->None."""
    import io as _io
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-test")
    b = S3Backend(bucket="payer-test", prefix="split", client=client)
    b.write(rel_path="host/shard.csv", data=b"col\nv1\nv2\n")
    buf = _io.BytesIO()
    assert b.read_fileobj(rel_path="host/shard.csv", fileobj=buf) is True
    assert buf.getvalue() == b"col\nv1\nv2\n"
    miss = _io.BytesIO()
    assert b.read_fileobj(rel_path="host/nope.csv", fileobj=miss) is False
    assert miss.getvalue() == b""


@mock_aws
def test_read_fileobj_round_trips_write_fileobj(tmp_path):
    """write_fileobj then read_fileobj is an identity on both backends -- the merge
    step relies on this pair to move a multi-GB shard at bounded RAM."""
    import io as _io
    payload = b"a,b,c\n" + b"1,2,3\n" * 5000
    local = LocalDirBackend(root=str(tmp_path))
    local.write_fileobj(rel_path="h/m.csv", fileobj=_io.BytesIO(payload))
    lbuf = _io.BytesIO()
    assert local.read_fileobj(rel_path="h/m.csv", fileobj=lbuf) is True
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-test")
    s3 = S3Backend(bucket="payer-test", prefix="", client=client)
    s3.write_fileobj(rel_path="h/m.csv", fileobj=_io.BytesIO(payload))
    sbuf = _io.BytesIO()
    assert s3.read_fileobj(rel_path="h/m.csv", fileobj=sbuf) is True
    assert lbuf.getvalue() == payload
    assert sbuf.getvalue() == payload


# --- connection-pool sizing (throughput ceiling for parallel entity PUTs) ----
@mock_aws
def test_s3_backend_pool_matches_write_workers(monkeypatch):
    """A 64-worker Step-30 run must not be throttled to botocore's default pool
    of 10; the backend sizes max_pool_connections from SPLIT_WRITE_WORKERS."""
    monkeypatch.setenv("SPLIT_WRITE_WORKERS", "64")
    b = S3Backend(bucket="payer-test", prefix="split")
    assert b._client.meta.config.max_pool_connections == 64


@mock_aws
def test_s3_backend_pool_floor_is_ten(monkeypatch):
    """Below-default worker counts never shrink the pool under 10."""
    monkeypatch.setenv("SPLIT_WRITE_WORKERS", "1")
    b = S3Backend(bucket="payer-test", prefix="split")
    assert b._client.meta.config.max_pool_connections == 10


@mock_aws
def test_s3_backend_pool_explicit_param(monkeypatch):
    """An explicit max_pool_connections wins over the env."""
    monkeypatch.setenv("SPLIT_WRITE_WORKERS", "64")
    b = S3Backend(bucket="payer-test", max_pool_connections=32)
    assert b._client.meta.config.max_pool_connections == 32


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


# --- read / delete / mtime (Fargate-retry checkpoint rehydration) ------------
def test_local_backend_read_delete_mtime(tmp_path):
    b = LocalDirBackend(root=str(tmp_path))
    # Absent: read -> None, mtime -> None, delete -> no-op (idempotent).
    assert b.read(rel_path="c/k.json") is None
    assert b.mtime(rel_path="c/k.json") is None
    b.delete(rel_path="c/k.json")  # must not raise
    # Present: read round-trips, mtime is tz-aware UTC and ~now.
    b.write(rel_path="c/k.json", data=b'{"n":1}')
    assert b.read(rel_path="c/k.json") == b'{"n":1}'
    mt = b.mtime(rel_path="c/k.json")
    assert mt is not None and mt.tzinfo is not None
    assert abs((datetime.now(timezone.utc) - mt).total_seconds()) < 60
    # Delete removes it.
    b.delete(rel_path="c/k.json")
    assert b.exists(rel_path="c/k.json") is False


def test_local_backend_delete_confined_to_root(tmp_path):
    # A `..`-bearing rel_path must not delete anything outside the root.
    outside = tmp_path / "outside.txt"
    outside.write_text("keep")
    root = tmp_path / "root"
    root.mkdir()
    b = LocalDirBackend(root=str(root))
    with pytest.raises(ValueError):
        b.delete(rel_path="../outside.txt")
    assert outside.exists()


@mock_aws
def test_s3_backend_read_delete_mtime():
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-test")
    b = S3Backend(bucket="payer-test", prefix="raw", client=client)
    # Absent.
    assert b.read(rel_path="host/k.json") is None
    assert b.mtime(rel_path="host/k.json") is None
    b.delete(rel_path="host/k.json")  # idempotent on S3
    # Present: read round-trips, mtime is tz-aware UTC.
    b.write(rel_path="host/k.json", data=b'{"n":2}')
    assert b.read(rel_path="host/k.json") == b'{"n":2}'
    mt = b.mtime(rel_path="host/k.json")
    assert mt is not None and mt.tzinfo is not None
    # Delete removes it.
    b.delete(rel_path="host/k.json")
    assert b.exists(rel_path="host/k.json") is False


# --- iter_files: read-side enumeration (Steps 20/30 raw walk) ----------------
def test_local_backend_iter_files(tmp_path):
    b = LocalDirBackend(root=str(tmp_path))
    for rel in ["host/a/b.json", "host/c.json", "host2/index.json"]:
        b.write(rel_path=rel, data=b"{}")
    # Deterministic (sorted) order, POSIX rel_paths that round-trip through read().
    got = list(b.iter_files())
    assert got == ["host/a/b.json", "host/c.json", "host2/index.json"]
    for rel in got:
        assert b.read(rel_path=rel) == b"{}"


def test_local_backend_iter_files_prefix(tmp_path):
    b = LocalDirBackend(root=str(tmp_path))
    for rel in ["host/a.json", "host2/b.json"]:
        b.write(rel_path=rel, data=b"{}")
    assert list(b.iter_files(prefix="host")) == ["host/a.json"]


def test_local_backend_iter_files_empty_root(tmp_path):
    assert list(LocalDirBackend(root=str(tmp_path / "nope")).iter_files()) == []


@mock_aws
def test_s3_backend_iter_files_strips_prefix():
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-test")
    b = S3Backend(bucket="payer-test", prefix="raw", client=client)
    for rel in ["host/a/b.json", "host/c.json", "host2/index.json"]:
        b.write(rel_path=rel, data=b"{}")
    got = list(b.iter_files())
    # rel_paths come back WITHOUT the "raw/" store prefix and round-trip.
    assert got == ["host/a/b.json", "host/c.json", "host2/index.json"]
    for rel in got:
        assert b.read(rel_path=rel) == b"{}"


@mock_aws
def test_s3_backend_iter_files_no_prefix_and_subprefix():
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-test")
    b = S3Backend(bucket="payer-test", prefix="", client=client)
    for rel in ["h1/a.json", "h2/b.json"]:
        b.write(rel_path=rel, data=b"{}")
    assert list(b.iter_files()) == ["h1/a.json", "h2/b.json"]
    assert list(b.iter_files(prefix="h1")) == ["h1/a.json"]


@mock_aws
def test_local_and_s3_iter_files_agree(tmp_path):
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-test")
    local = make_backend(kind="local", root=str(tmp_path))
    s3 = make_backend(kind="s3", bucket="payer-test", prefix="raw", client=client)
    for rel in ["host/a/b.json", "host/c.json"]:
        local.write(rel_path=rel, data=b"{}")
        s3.write(rel_path=rel, data=b"{}")
    assert list(local.iter_files()) == list(s3.iter_files())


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
