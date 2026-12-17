"""Dashboard data layer + snapshot tests.

Builds a tiny local corpus (the three CSVs the pipeline emits) and asserts the
DuckDB helpers return the right raw<->split joins and errored-URL filters, and
that the static snapshot renders valid, self-contained HTML with every section.
No network, no S3 -- the S3 path is exercised structurally via resolve_sources.
"""

import csv
from pathlib import Path

from dashboard.data import DashboardData, Sources, resolve_sources
from dashboard import snapshot as snap

CLASS_COLS = ["raw_path", "source_url", "classification",
              "resource_type", "num_entries", "num_bytes"]
LINEAGE_COLS = ["uuid5", "source_url", "source_host", "bundle_source_file",
                "format", "resource_type", "resource_id", "npi", "npi_valid",
                "retrieved_at", "split_at", "sha256", "split_path"]
DQ_COLS = ["url", "probe_url", "reason_code", "detail", "source_host",
           "timestamp", "http_status", "contract_id"]


def _write_csv(path, cols, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for r in rows:
            w.writerow(r)


def _corpus(tmp_path):
    """A 2-host corpus: pay.example.org (2 raw objs, 3 split) + big.example.org."""
    split_root = tmp_path / "split"
    raw_root = tmp_path / "raw"

    _write_csv(split_root / "classification.csv", CLASS_COLS, [
        {"raw_path": "pay.example.org/api/Practitioner/0001.json",
         "source_url": "https://pay.example.org/api/Practitioner",
         "classification": "fhir_bundle", "resource_type": "Practitioner",
         "num_entries": "2", "num_bytes": "512"},
        {"raw_path": "pay.example.org/api/Location/0001.json",
         "source_url": "https://pay.example.org/api/Location",
         "classification": "fhir_bundle", "resource_type": "Location",
         "num_entries": "1", "num_bytes": "256"},
        {"raw_path": "big.example.org/mr.json",
         "source_url": "https://big.example.org/mr.json",
         "classification": "mrjson", "resource_type": "mixed",
         "num_entries": "1", "num_bytes": "1024"},
    ])

    _write_csv(split_root / "data_lineage.csv", LINEAGE_COLS, [
        {"uuid5": "u1", "source_url": "https://pay.example.org/api/Practitioner",
         "source_host": "pay.example.org",
         "bundle_source_file": "pay.example.org/api/Practitioner/0001.json",
         "format": "fhir", "resource_type": "Practitioner", "resource_id": "p1",
         "npi": "1234567893", "npi_valid": "true", "retrieved_at": "",
         "split_at": "", "sha256": "aa",
         "split_path": "pay.example.org/fhir/Practitioner/u1.json"},
        {"uuid5": "u2", "source_url": "https://pay.example.org/api/Practitioner",
         "source_host": "pay.example.org",
         "bundle_source_file": "pay.example.org/api/Practitioner/0001.json",
         "format": "fhir", "resource_type": "Practitioner", "resource_id": "p2",
         "npi": "", "npi_valid": "false", "retrieved_at": "", "split_at": "",
         "sha256": "bb", "split_path": "pay.example.org/fhir/Practitioner/u2.json"},
        {"uuid5": "u3", "source_url": "https://pay.example.org/api/Location",
         "source_host": "pay.example.org",
         "bundle_source_file": "pay.example.org/api/Location/0001.json",
         "format": "fhir", "resource_type": "Location", "resource_id": "l1",
         "npi": "", "npi_valid": "", "retrieved_at": "", "split_at": "",
         "sha256": "cc", "split_path": "pay.example.org/fhir/Location/u3.json"},
        {"uuid5": "u4", "source_url": "https://big.example.org/mr.json",
         "source_host": "big.example.org",
         "bundle_source_file": "big.example.org/mr.json",
         "format": "mrjson", "resource_type": "Organization", "resource_id": "o1",
         "npi": "", "npi_valid": "", "retrieved_at": "", "split_at": "",
         "sha256": "dd", "split_path": "big.example.org/mrjson/Organization/u4.json"},
    ])

    _write_csv(raw_root / "_harvest" / "data_quality_report.csv", DQ_COLS, [
        {"url": "https://bad.example.org/api/Practitioner?_count=1000",
         "probe_url": "https://bad.example.org/api/Practitioner",
         "reason_code": "count-unsupported-fell-back", "detail": "HTTP 400",
         "source_host": "bad.example.org", "timestamp": "2026-01-01T00:00:00+00:00",
         "http_status": "400", "contract_id": "H1234"},
        {"url": "https://down.example.org/api", "probe_url": "",
         "reason_code": "pagination-error", "detail": "HTTP 503",
         "source_host": "down.example.org", "timestamp": "2026-01-01T00:00:00+00:00",
         "http_status": "503", "contract_id": "H9999"},
    ])
    return split_root, raw_root


def _db(tmp_path):
    split_root, raw_root = _corpus(tmp_path)
    src = resolve_sources(split_root=str(split_root), raw_root=str(raw_root))
    return DashboardData(src), src


def test_summary_counts(tmp_path):
    db, _ = _db(tmp_path)
    try:
        s = db.summary()
        assert s["raw_objects"] == 3
        assert s["hosts"] == 2
        assert s["split_entities"] == 4
        assert s["errors"] == 2
        reasons = {r["reason_code"] for r in s["by_reason"]}
        assert reasons == {"count-unsupported-fell-back", "pagination-error"}
    finally:
        db.close()


def test_list_hosts_counts(tmp_path):
    db, _ = _db(tmp_path)
    try:
        hosts = {h["host"]: h for h in db.list_hosts()}
        assert hosts["pay.example.org"]["raw_objects"] == 2
        assert hosts["pay.example.org"]["split_entities"] == 3
        assert hosts["big.example.org"]["split_entities"] == 1
        # host search narrows the list
        only = db.list_hosts(search="big")
        assert [h["host"] for h in only] == ["big.example.org"]
    finally:
        db.close()


def test_raw_to_split_join(tmp_path):
    db, _ = _db(tmp_path)
    try:
        raws = db.raw_objects(host="pay.example.org")
        by_path = {r["raw_path"]: r for r in raws}
        # The Practitioner raw object produced 2 split entities.
        prac = by_path["pay.example.org/api/Practitioner/0001.json"]
        assert prac["split_entities"] == 2
        splits = db.split_entities(
            raw_path="pay.example.org/api/Practitioner/0001.json")
        assert {s["uuid5"] for s in splits} == {"u1", "u2"}
        assert {s["resource_type"] for s in splits} == {"Practitioner"}
    finally:
        db.close()


def test_split_to_raw_reverse_join(tmp_path):
    db, _ = _db(tmp_path)
    try:
        rows = db.raw_for_split(
            split_path="pay.example.org/fhir/Practitioner/u2.json")
        assert rows and rows[0]["raw_path"] == \
            "pay.example.org/api/Practitioner/0001.json"
        assert rows[0]["classification"] == "fhir_bundle"
    finally:
        db.close()


def test_errored_url_filters(tmp_path):
    db, _ = _db(tmp_path)
    try:
        assert len(db.errored_urls()) == 2
        assert len(db.errored_urls(http_status="400")) == 1
        assert len(db.errored_urls(reason_code="pagination-error")) == 1
        assert len(db.errored_urls(contract_id="H1234")) == 1
        assert len(db.errored_urls(host="down.example.org")) == 1
        # facets feed the dropdowns
        fac = db.error_facets()
        assert set(fac["http_status"]) == {"400", "503"}
        assert set(fac["contract_id"]) == {"H1234", "H9999"}
    finally:
        db.close()


def test_snapshot_html_has_all_sections(tmp_path):
    db, src = _db(tmp_path)
    try:
        html = snap.build_html(db, src)
    finally:
        db.close()
    assert html.startswith("<!doctype html>")
    # summary cards
    assert "payers / hosts" in html and "errored URLs" in html
    # full errored-URL table content
    assert "count-unsupported-fell-back" in html
    assert "bad.example.org" in html and "H1234" in html
    # raw->split evidence sample
    assert "Raw &rarr; split" in html or "Raw → split" in html
    assert "pay.example.org/fhir/Practitioner/u1.json" in html
    # self-contained: no external resource fetches
    assert "http://" not in html.split("</style>")[0]  # no external CSS/js in head
    assert "<style>" in html


def test_clean_run_no_report_yields_empty_errors(tmp_path):
    """A missing DQ report (clean run) resolves to None and the errors view is
    empty rather than raising."""
    split_root, raw_root = _corpus(tmp_path)
    # Delete the report to simulate a clean run.
    (raw_root / "_harvest" / "data_quality_report.csv").unlink()
    src = resolve_sources(split_root=str(split_root), raw_root=str(raw_root))
    assert src.dq_report is None and src.has_errors is False
    db = DashboardData(src)
    try:
        assert db.errored_urls() == []
        assert db.summary()["errors"] == 0
    finally:
        db.close()


def test_resolve_sources_s3_urls(monkeypatch):
    """S3 selectors build s3:// URLs for DuckDB httpfs (structural check)."""
    monkeypatch.setenv("SPLIT_BACKEND", "s3")
    monkeypatch.setenv("SPLIT_S3_BUCKET", "npd-payer-slurp-split-dev")
    monkeypatch.setenv("SPLIT_S3_PREFIX", "split")
    monkeypatch.setenv("RAW_BACKEND", "s3")
    monkeypatch.setenv("RAW_S3_BUCKET", "npd-payer-slurp-raw-dev")
    monkeypatch.setenv("RAW_S3_PREFIX", "raw")
    src = resolve_sources()
    assert src.classification == \
        "s3://npd-payer-slurp-split-dev/split/classification.csv"
    assert src.lineage == "s3://npd-payer-slurp-split-dev/split/data_lineage.csv"
    assert src.dq_report == \
        "s3://npd-payer-slurp-raw-dev/raw/_harvest/data_quality_report.csv"
