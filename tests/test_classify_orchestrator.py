"""Step 20 orchestrator: single-writer classification.csv over the raw mirror,
and preservation of Step-10's URLParser invalid-URL halt + excluded domains."""

import csv

import boto3
import pytest
from moto import mock_aws

from storage import LocalDirBackend, S3Backend
from step_20_classify import ClassifyOrchestrator
from step_10_download import URLParser, ExcludedDomains


def test_classify_orchestrator_writes_report(raw_mirror, tmp_path):
    split_root = tmp_path / "split"
    backend = LocalDirBackend(root=str(split_root))
    counts = ClassifyOrchestrator.run(
        raw_root=str(raw_mirror), split_backend=backend,
        report_rel_path="classification.csv", sample_every_n=500)

    assert counts["fhir-plannet"] == 2      # bundle.json + single.json
    assert counts["machine-readable-json"] == 1
    assert counts["index"] == 1
    assert counts["other"] == 1

    report = split_root / "classification.csv"
    assert report.exists()
    rows = list(csv.DictReader(report.open()))
    assert len(rows) == 5
    # source_url reconstructed back to https for a nested path.
    bundle = [r for r in rows if r["raw_path"].endswith("bundle.json")][0]
    assert bundle["source_url"] == "https://example.org/data/bundle.json"
    assert bundle["classification"] == "fhir-plannet"


def test_a1_classification_report_idempotent(raw_mirror, tmp_path):
    """A1 fail-closed: Step 20 is the SINGLE writer of classification.csv and now
    truncate-and-rewrites it. Running twice must leave the row count STABLE and
    introduce NO duplicate raw_path (the pre-fix open_append doubled every row)."""
    split_root = tmp_path / "split"
    backend = LocalDirBackend(root=str(split_root))
    ClassifyOrchestrator.run(
        raw_root=str(raw_mirror), split_backend=backend,
        report_rel_path="classification.csv", sample_every_n=500)
    rows1 = list(csv.DictReader((split_root / "classification.csv").open()))
    ClassifyOrchestrator.run(
        raw_root=str(raw_mirror), split_backend=backend,
        report_rel_path="classification.csv", sample_every_n=500)
    rows2 = list(csv.DictReader((split_root / "classification.csv").open()))

    assert len(rows1) == 5
    assert len(rows2) == 5, "re-run must not append duplicate classification rows"
    paths = [r["raw_path"] for r in rows2]
    assert len(paths) == len(set(paths)), "re-run must not duplicate any raw_path"


# --- RAW_BACKEND=s3: Step 20 reads the raw mirror from S3 --------------------
@mock_aws
def test_classify_reads_raw_from_s3(raw_mirror, tmp_path, monkeypatch):
    """With RAW_BACKEND=s3, Step 20 iterates + reads the raw mirror from S3 and
    produces the SAME classification as the local walk (the companion-gap fix)."""
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-raw-test")
    # Seed S3 with the exact raw_mirror content under the "raw" store prefix.
    raw_s3 = S3Backend(bucket="payer-raw-test", prefix="raw", client=client)
    for path in sorted(raw_mirror.rglob("*")):
        if path.is_file():
            raw_s3.write(rel_path=path.relative_to(raw_mirror).as_posix(),
                         data=path.read_bytes())

    monkeypatch.setenv("RAW_BACKEND", "s3")
    monkeypatch.setenv("RAW_S3_BUCKET", "payer-raw-test")
    monkeypatch.setenv("RAW_S3_PREFIX", "raw")

    split_root = tmp_path / "split"
    backend = LocalDirBackend(root=str(split_root))
    # raw_root is unused under RAW_BACKEND=s3 (bucket/prefix come from env).
    counts = ClassifyOrchestrator.run(
        raw_root="unused-under-s3", split_backend=backend,
        report_rel_path="classification.csv", sample_every_n=500)

    assert counts["fhir-plannet"] == 2
    assert counts["machine-readable-json"] == 1
    assert counts["index"] == 1
    assert counts["other"] == 1
    rows = list(csv.DictReader((split_root / "classification.csv").open()))
    assert len(rows) == 5
    bundle = [r for r in rows if r["raw_path"].endswith("bundle.json")][0]
    assert bundle["source_url"] == "https://example.org/data/bundle.json"


# --- preserved Step-10 behavior ----------------------------------------------
def test_urlparser_halts_on_invalid_url(tmp_path):
    csv_path = tmp_path / "urls.csv"
    csv_path.write_text("URL\nhttps://ok.org/a\nnot a url\n")
    with pytest.raises(ValueError):
        URLParser.parse_csv(csv_path=str(csv_path))


def test_urlparser_requires_url_column(tmp_path):
    csv_path = tmp_path / "urls.csv"
    csv_path.write_text("NOTURL\nhttps://ok.org/a\n")
    with pytest.raises(ValueError):
        URLParser.parse_csv(csv_path=str(csv_path))


def test_urlparser_parses_and_splits(tmp_path):
    csv_path = tmp_path / "urls.csv"
    csv_path.write_text("URL\nhttps://a.org/x https://b.org/y\n\nhttps://c.org/z\n")
    urls = URLParser.parse_csv(csv_path=str(csv_path))
    assert urls == ["https://a.org/x", "https://b.org/y", "https://c.org/z"]


def test_excluded_domains_matching():
    ExcludedDomains._excluded_domains = {"blocked.com"}
    ExcludedDomains._loaded = True
    assert ExcludedDomains.is_excluded(url="https://blocked.com/a") is True
    assert ExcludedDomains.is_excluded(url="https://sub.blocked.com/a") is True
    assert ExcludedDomains.is_excluded(url="https://allowed.org/a") is False
