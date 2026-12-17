"""Phase 2 -- Step 40 advisory validation (ACs F18, F19, F20, F22, A23).

The advisory suite is exercised end-to-end over a REAL split tree (built by the
real Step-30 splitter), plus negative fixtures that prove specific expectations
CATCH bad data. Nothing here is a blocking gate -- F18 asserts the advisory stance
explicitly.
"""

import json
import shutil

import boto3
import pytest
from moto import mock_aws

import step_40_validate as s40
from storage import S3Backend
from conftest import (
    build_split_tree, complete_plannet_bundle_bytes, rich_mrjson_bytes,
    _spec_entry, spec_mrjson_bad_maplanid_bytes, spec_mrjson_bad_state_bytes,
    spec_mrjson_bad_zip_bytes,
)


def _run(tmp_path, split_root):
    """Run Step 40's core over `split_root`; return (exit_code, work_dir)."""
    work = tmp_path / "_val"
    rc = s40.run(
        split_root=str(split_root),
        db_path=str(work / "payer.duckdb"),
        docs_dir=str(work / "docs"),
        inlaw_dir="inlaw_tests",
    )
    return rc, work


# --------------------------------------------------------------------------- #
# SPLIT_BACKEND=s3 -- hydrate the split layer from S3 to local scratch so the
# local DuckDB/GX validators can read it (AWS-native run).
# --------------------------------------------------------------------------- #
@mock_aws
def test_hydrate_split_from_s3(tmp_path):
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-split-test")
    b = S3Backend(bucket="payer-split-test", prefix="split", client=client)
    b.write(rel_path="host/fhir-plannet/Practitioner/u1.json", data=b'{"a":1}')
    b.write(rel_path="host/machine-readable-json/entry/u2.json", data=b'{"b":2}')
    b.write(rel_path="_validation/payer_slurp.duckdb", data=b"DUCKDB")  # must skip
    b.write(rel_path="classification.csv", data=b"raw_path\n")           # root file kept

    dest = tmp_path / "hydrated"
    n = s40._hydrate_split_from_s3(backend=b, dest_root=str(dest))

    assert n == 3  # two entities + classification.csv; _validation skipped
    assert (dest / "host/fhir-plannet/Practitioner/u1.json").read_bytes() == b'{"a":1}'
    assert (dest / "host/machine-readable-json/entry/u2.json").read_bytes() == b'{"b":2}'
    assert not (dest / "_validation").exists()


# --------------------------------------------------------------------------- #
# F18 -- suite runs; exit 0 all-pass; and it is ADVISORY (non-blocking).
# --------------------------------------------------------------------------- #
def test_f18_all_pass_exits_zero(validation_split, tmp_path):
    rc, _ = _run(tmp_path, validation_split)
    assert rc == 0


def test_f18_failure_exits_one_as_status_signal(tmp_path):
    # A payer that publishes only SOME of the 7 FHIR types -> the coverage test
    # fails, so the run exits 1 (status signal), with a per-test FAIL line.
    partial_bundle = json.dumps({
        "resourceType": "Bundle", "type": "collection",
        "entry": [{"resource": {"resourceType": "Organization", "id": "o1",
                                "name": "Solo"}}],
    }).encode("utf-8")
    split = build_split_tree(tmp_path, bundle=partial_bundle)
    rc, _ = _run(tmp_path, split)
    assert rc == 1


def test_f18_is_advisory_not_a_gate():
    """The advisory stance must be explicit in code: go.py never chains Step 40
    after 20/30, and no step consumes Step 40's exit code."""
    import go
    # go.py runs exactly ONE step per invocation (no step triggers another).
    src = open("step_20_classify.py").read() + open("step_30_split.py").read()
    assert "step_40" not in src  # Steps 20/30 never invoke Step 40
    # Step 40 documents itself as report-only.
    s40_src = open("step_40_validate.py").read()
    assert "ADVISORY" in s40_src and "not a gate" in s40_src.lower()


# --------------------------------------------------------------------------- #
# F19 -- malformed NPI "12ab" is CAUGHT by the ^\d{10}$ expectation.
# --------------------------------------------------------------------------- #
def test_f19_malformed_npi_is_caught(tmp_path):
    # Spec-shaped entry (valid nested plans/addresses) with ONLY a bad npi, so the
    # npi expectation is what trips the advisory exit.
    bad_mrjson = json.dumps([_spec_entry(npi="12ab")]).encode("utf-8")
    split = build_split_tree(tmp_path, mrjson=bad_mrjson)
    rc, _ = _run(tmp_path, split)
    # The MRJSON npi test fails -> advisory exit 1.
    assert rc == 1


def test_f19_valid_npi_passes_the_same_check(validation_split, tmp_path):
    # Control: the identical pipeline with a VALID npi passes.
    rc, _ = _run(tmp_path, validation_split)
    assert rc == 0


# --------------------------------------------------------------------------- #
# F19 (regression) -- nested plan/address checks CATCH bad values that live at
# the REAL spec level (entry.plans[].maPlanId, entry.plans[].addresses[].state/
# zip). These use SPEC-SHAPED fixtures: the only defect is the target value, so a
# green result would mean the check is reading the wrong level (the old bug).
# --------------------------------------------------------------------------- #
def test_bad_maplanid_on_spec_shaped_data_is_caught(tmp_path):
    split = build_split_tree(tmp_path, mrjson=spec_mrjson_bad_maplanid_bytes())
    rc, _ = _run(tmp_path, split)
    assert rc == 1, "malformed plans[].maPlanId must trip the advisory exit"


def test_bad_state_on_spec_shaped_data_is_caught(tmp_path):
    split = build_split_tree(tmp_path, mrjson=spec_mrjson_bad_state_bytes())
    rc, _ = _run(tmp_path, split)
    assert rc == 1, "non-2-letter plans[].addresses[].state must be caught"


def test_bad_zip_on_spec_shaped_data_is_caught(tmp_path):
    split = build_split_tree(tmp_path, mrjson=spec_mrjson_bad_zip_bytes())
    rc, _ = _run(tmp_path, split)
    assert rc == 1, "non-5-digit plans[].addresses[].zip must be caught"


def test_spec_shaped_valid_nested_data_passes(tmp_path):
    # Control for the three negatives above: the SAME nested shape, all-valid,
    # passes -- proving the checks are actually reaching the nested level (not
    # vacuously skipping it).
    split = build_split_tree(
        tmp_path, mrjson=json.dumps([_spec_entry()]).encode("utf-8"))
    rc, _ = _run(tmp_path, split)
    assert rc == 0


# --------------------------------------------------------------------------- #
# F20 -- duplicate uuid5 and tampered sha256 are CAUGHT.
# --------------------------------------------------------------------------- #
def test_f20_duplicate_uuid5_is_caught(validation_split, tmp_path):
    # Duplicate a split file under a NEW filename so two rows share one uuid5.
    a_file = next(validation_split.rglob("machine-readable-json/**/*.json"))
    shutil.copyfile(a_file, a_file.with_name("dupe.json"))
    rc, _ = _run(tmp_path, validation_split)
    assert rc == 1


def test_f20_tampered_sha256_is_caught(validation_split, tmp_path):
    # Corrupt the stored sha256 of one split file; t_integrity recomputes the real
    # canonical hash and the mismatch is caught.
    a_file = next(validation_split.rglob("fhir-plannet/**/*.json"))
    obj = json.loads(a_file.read_text())
    obj["provenance"]["sha256"] = "0" * 64
    a_file.write_text(json.dumps(obj, indent=2))
    rc, _ = _run(tmp_path, validation_split)
    assert rc == 1


# --------------------------------------------------------------------------- #
# F22 -- a run produces GX Data Docs HTML and logs its path.
# --------------------------------------------------------------------------- #
def test_f22_data_docs_html_written(validation_split, tmp_path):
    rc, work = _run(tmp_path, validation_split)
    htmls = list((work / "docs").rglob("*.html"))
    assert htmls, "expected GX Data Docs HTML to be generated"
    index = [h for h in htmls if h.name == "index.html"]
    assert index, "expected a Data Docs index.html"


def test_f22_data_docs_path_is_logged(validation_split, tmp_path, caplog):
    import logging
    with caplog.at_level(logging.INFO):
        _run(tmp_path, validation_split)
    assert any("GX Data Docs written" in r.message for r in caplog.records)


# --------------------------------------------------------------------------- #
# A23 -- the version guard still aborts Step 40 cleanly on 3.14.
# --------------------------------------------------------------------------- #
def test_a23_guard_blocks_step40_on_314():
    from pyversion_guard import (
        require_supported_python, UnsupportedPythonError, is_supported_python,
    )
    fake_314 = (3, 14, 0, "final", 0)
    assert is_supported_python(version_info=fake_314) is False
    with pytest.raises(UnsupportedPythonError):
        require_supported_python(version_info=fake_314)


def test_a23_guard_allows_supported():
    from pyversion_guard import is_supported_python
    assert is_supported_python(version_info=(3, 12, 0, "final", 0)) is True


# --------------------------------------------------------------------------- #
# H1 -- a hostile resourceType VALUE cannot inject SQL into build_views.
# --------------------------------------------------------------------------- #
def test_h1_hostile_resourcetype_value_is_not_injected(tmp_path):
    """H1 fail-closed: resource['resourceType'] is an attacker-controlled value.
    A payload like "x' UNION SELECT ... --" must never reach the per-type-view
    SQL text -- it is not one of the 7 Plan-Net types, so the allowlist drops it
    and NO view is created for it (the quote-escape is only a backstop). A legit
    type in the same bundle still gets its view, proving the loop still works."""
    import duckdb
    from storage import LocalDirBackend
    from step_30_split import SplitOrchestrator
    from step_20_classify import PLAN_NET_TYPES

    payload = "x' UNION SELECT 42 AS resourceType --"
    raw = tmp_path / "raw" / "pay.example.org"
    raw.mkdir(parents=True)
    bundle = json.dumps({
        "resourceType": "Bundle", "type": "collection",
        "entry": [
            {"resource": {"resourceType": payload, "id": "e1"}},
            {"resource": {"resourceType": "Organization", "id": "o1",
                          "name": "Acme"}},
        ],
    }).encode("utf-8")
    (raw / "bundle.json").write_bytes(bundle)

    split = tmp_path / "split"
    SplitOrchestrator.run(
        raw_root=str(tmp_path / "raw"),
        split_backend=LocalDirBackend(root=str(split)),
        lineage_rel_path="data_lineage.csv", sample_every_n=500)

    con = duckdb.connect(str(tmp_path / "probe.duckdb"))
    try:
        available = s40.build_views(con=con, split_root=str(split))
        per_type = {v for v in available if v.startswith("v_fhir_")}
        # The legit type produced its view; the payload produced NONE.
        assert "v_fhir_Organization" in per_type
        assert all("UNION" not in v and "42" not in v for v in per_type)
        # Every per-type view is one of the allow-listed 7 -- the payload's value
        # never became a relation, so the injection never reached executed SQL.
        allow_views = {f"v_fhir_{s40._sanitize(t)}" for t in PLAN_NET_TYPES}
        assert per_type <= allow_views
        # The payload is still present as raw DATA in v_fhir (it was split), but
        # only as a value -- it did not create/alter any relation.
        rows = con.execute(
            "SELECT COUNT(*) FROM v_fhir "
            "WHERE resource['resourceType'] = ?", [payload]).fetchone()
        assert rows[0] == 1
    finally:
        con.close()


# --------------------------------------------------------------------------- #
# View construction: absent formats are skipped (empty-tolerant).
# --------------------------------------------------------------------------- #
def test_views_skip_absent_formats(tmp_path):
    import duckdb
    # A split tree with ONLY MRJSON (no fhir-plannet) -> v_fhir absent, v_mrjson
    # present, and the suite still passes (FHIR tests skip).
    mrjson_only = tmp_path / "split"
    src = build_split_tree(tmp_path, host="only-mr.example.org")
    # Remove the fhir-plannet subtree.
    for d in src.rglob("fhir-plannet"):
        shutil.rmtree(d)
    con = duckdb.connect(str(tmp_path / "probe.duckdb"))
    try:
        available = s40.build_views(con=con, split_root=str(src))
    finally:
        con.close()
    assert "v_mrjson" in available
    assert "v_fhir" not in available
    assert "v_provenance" in available
