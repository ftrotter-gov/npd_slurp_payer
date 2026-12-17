"""merge_shards: concatenate per-shard `_shards/<stem>.<i>.csv` reports back into
the canonical single-writer `<stem>.csv`, keeping one header row."""

import glob
import tempfile as _tf

import boto3
from moto import mock_aws

from merge_shards import merge, _group_stem
from storage import LocalDirBackend, S3Backend


def test_group_stem():
    assert _group_stem("_shards/data_lineage.3.csv") == "data_lineage"
    assert _group_stem("_shards/classification.0.csv") == "classification"


def test_merge_concatenates_and_keeps_one_header(tmp_path):
    b = LocalDirBackend(root=str(tmp_path))
    header = "uuid5,source_url\n"
    b.write(rel_path="_shards/data_lineage.0.csv",
            data=(header + "a,https://a/\n").encode())
    b.write(rel_path="_shards/data_lineage.1.csv",
            data=(header + "b,https://b/\nc,https://c/\n").encode())

    result = merge(split_backend=b)

    assert result == {"data_lineage": {"shards": 2, "rows": 3}}
    merged = b.read(rel_path="data_lineage.csv").decode().splitlines()
    assert merged[0] == "uuid5,source_url"          # exactly one header
    assert merged.count("uuid5,source_url") == 1
    assert set(merged[1:]) == {"a,https://a/", "b,https://b/", "c,https://c/"}


def test_merge_handles_multiple_groups(tmp_path):
    b = LocalDirBackend(root=str(tmp_path))
    b.write(rel_path="_shards/classification.0.csv",
            data=b"raw_path,classification\nx,fhir-plannet\n")
    b.write(rel_path="_shards/data_lineage.0.csv",
            data=b"uuid5,source_url\nu,https://u/\n")

    result = merge(split_backend=b)

    assert set(result) == {"classification", "data_lineage"}
    assert b.read(rel_path="classification.csv").decode().splitlines() == \
        ["raw_path,classification", "x,fhir-plannet"]


def test_merge_no_shards_is_noop(tmp_path):
    b = LocalDirBackend(root=str(tmp_path))
    assert merge(split_backend=b) == {}


def test_merge_skips_later_headers_without_trailing_newline(tmp_path):
    """A shard whose final row lacks a trailing newline must not fuse with the next
    shard's header: the streaming merge normalizes each line's terminator and drops
    every later shard's header row, so exactly one header survives and no rows glue."""
    b = LocalDirBackend(root=str(tmp_path))
    b.write(rel_path="_shards/data_lineage.0.csv",
            data=b"uuid5,source_url\na,https://a/")           # NO trailing \n
    b.write(rel_path="_shards/data_lineage.1.csv",
            data=b"uuid5,source_url\nb,https://b/\n")

    result = merge(split_backend=b)

    assert result == {"data_lineage": {"shards": 2, "rows": 2}}
    merged = b.read(rel_path="data_lineage.csv").decode().splitlines()
    assert merged.count("uuid5,source_url") == 1
    assert set(merged[1:]) == {"a,https://a/", "b,https://b/"}


def test_merge_header_only_shards_yield_zero_rows(tmp_path):
    b = LocalDirBackend(root=str(tmp_path))
    b.write(rel_path="_shards/data_lineage.0.csv", data=b"uuid5,source_url\n")
    b.write(rel_path="_shards/data_lineage.1.csv", data=b"uuid5,source_url\n")
    result = merge(split_backend=b)
    assert result == {"data_lineage": {"shards": 2, "rows": 0}}
    assert b.read(rel_path="data_lineage.csv").decode().splitlines() == \
        ["uuid5,source_url"]


@mock_aws
def test_merge_streams_s3_shards_bounded_and_no_temp_leak():
    """Production path: an S3 split backend. merge() streams each shard via
    read_fileobj -> temp file -> merged temp -> write_fileobj (the bounded-RAM path
    that replaces the OOM'ing read()+join()), lands one canonical object, and leaves
    no merge/shard temp files behind."""
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-merge-test")
    b = S3Backend(bucket="payer-merge-test", prefix="split", client=client)
    header = b"uuid5,source_url\n"
    b.write(rel_path="_shards/data_lineage.0.csv",
            data=header + b"".join(b"r%d,https://x/%d\n" % (i, i) for i in range(500)))
    b.write(rel_path="_shards/data_lineage.1.csv",
            data=header + b"".join(b"s%d,https://y/%d\n" % (i, i) for i in range(500)))

    tmpdir = _tf.gettempdir()
    before = set(glob.glob(tmpdir + "/data_lineage.merged.*")) | \
        set(glob.glob(tmpdir + "/shard.*"))
    result = merge(split_backend=b)
    after = set(glob.glob(tmpdir + "/data_lineage.merged.*")) | \
        set(glob.glob(tmpdir + "/shard.*"))

    assert result == {"data_lineage": {"shards": 2, "rows": 1000}}
    body = client.get_object(
        Bucket="payer-merge-test", Key="split/data_lineage.csv")["Body"].read()
    lines = body.decode().splitlines()
    assert lines.count("uuid5,source_url") == 1
    assert len(lines) == 1001  # header + 1000 data rows
    assert after == before     # every temp file cleaned up
