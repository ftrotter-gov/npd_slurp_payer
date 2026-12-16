"""Step 40 scale controls: VALIDATION_MODE sample|full + parallel re-hash.

At 867 seed URLs the split layer is ~13.5 M objects; a serial hydrate-then-rehash
run cannot finish in the Batch attempt ceiling. These tests prove the two escape
hatches are correct:

  * `sample` (default) selects <= N per (host x format x type) leaf and still runs
    the full advisory suite (write-time hash integrity means the sample is enough);
  * `full` parallelizes the re-hash BYTE-IDENTICALLY to the serial baseline, and
    validates a LOCAL tree in place (no needless copy).
"""

import os
from pathlib import Path

import boto3
import pytest
from moto import mock_aws

import step_40_validate as s40
from storage import S3Backend
from conftest import build_split_tree


# --------------------------------------------------------------------------- #
# _leaf_key / _select_sample: stratification + exclusions.
# --------------------------------------------------------------------------- #
def test_leaf_key_excludes_non_entity_paths():
    assert s40._leaf_key("host/fhir-plannet/Practitioner/u1.json") == (
        "host", "fhir-plannet", "Practitioner")
    assert s40._leaf_key("_validation/payer.duckdb") is None
    assert s40._leaf_key("classification.csv") is None
    assert s40._leaf_key("host/fhir-plannet") is None  # too shallow


def test_select_sample_caps_each_leaf():
    rels = (
        [f"h/fhir-plannet/Practitioner/u{i:03d}.json" for i in range(10)]
        + [f"h/fhir-plannet/Organization/o{i:03d}.json" for i in range(2)]
        + ["h/machine-readable-json/entry/e0.json"]
        + ["_validation/skip.duckdb", "classification.csv"]  # excluded
    )
    picked = s40._select_sample(rels, per_leaf=3)
    # 3 Practitioner (capped) + 2 Organization (all) + 1 entry (all) = 6.
    assert len(picked) == 6
    assert sum(1 for r in picked if "/Practitioner/" in r) == 3
    assert sum(1 for r in picked if "/Organization/" in r) == 2
    assert not any(r.startswith("_validation") or r == "classification.csv"
                   for r in picked)
    # Head-sample is deterministic (sorted) -> reproducible run-to-run.
    assert picked == s40._select_sample(rels, per_leaf=3)


# --------------------------------------------------------------------------- #
# Sample mode over a LOCAL split tree: copies <=N/leaf into scratch, writes a
# manifest, and the advisory suite still passes on the sample.
# --------------------------------------------------------------------------- #
def test_sample_mode_local_selects_and_validates(tmp_path, monkeypatch):
    split = build_split_tree(tmp_path)
    scratch = tmp_path / "scratch"
    monkeypatch.setenv("VALIDATION_MODE", "sample")
    monkeypatch.setenv("VALIDATION_SAMPLE_PER_LEAF", "1")
    monkeypatch.setenv("SPLIT_BACKEND", "local")
    monkeypatch.setenv("SPLIT_LOCAL_SCRATCH", str(scratch))

    out_root = s40.prepare_split_root(split_root=str(split), mode="sample")
    assert Path(out_root) == scratch

    # <=1 file per (host x format x type) leaf.
    picked = s40._local_split_rels(str(scratch))
    by_leaf = {}
    for rel in picked:
        by_leaf.setdefault(s40._leaf_key(rel), 0)
        by_leaf[s40._leaf_key(rel)] += 1
    assert by_leaf and all(v <= 1 for v in by_leaf.values())
    # All 7 FHIR types survive (each type is its own leaf) -> coverage intact.
    assert sum(1 for k in by_leaf if k[1] == "fhir-plannet") == 7

    manifest = scratch / "_validation" / "validation_sample_sample.txt"
    assert manifest.exists()

    # The advisory suite runs on the sample and passes (1/leaf keeps every type).
    rc = s40.run(split_root=str(scratch),
                 db_path=str(tmp_path / "v" / "s.duckdb"),
                 docs_dir=str(tmp_path / "v" / "docs"),
                 inlaw_dir="inlaw_tests")
    assert rc == 0


# --------------------------------------------------------------------------- #
# Full mode over a LOCAL tree validates in place (no copy).
# --------------------------------------------------------------------------- #
def test_full_mode_local_validates_in_place(tmp_path, monkeypatch):
    split = build_split_tree(tmp_path)
    monkeypatch.setenv("VALIDATION_MODE", "full")
    monkeypatch.setenv("SPLIT_BACKEND", "local")
    out_root = s40.prepare_split_root(split_root=str(split), mode="full")
    assert Path(out_root) == split  # in place, not a scratch copy


def test_validation_mode_default_is_sample(monkeypatch):
    monkeypatch.delenv("VALIDATION_MODE", raising=False)
    assert s40._validation_mode() == "sample"
    monkeypatch.setenv("VALIDATION_MODE", "FULL")
    assert s40._validation_mode() == "full"
    monkeypatch.setenv("VALIDATION_MODE", "nonsense")
    assert s40._validation_mode() == "sample"  # unknown -> safe default


# --------------------------------------------------------------------------- #
# Parallel re-hash == serial re-hash, byte-for-byte (order preserved by ex.map).
# --------------------------------------------------------------------------- #
def test_parallel_hash_equals_serial(tmp_path, monkeypatch):
    split = build_split_tree(tmp_path)
    all_files = s40._iter_split_files(split_root=str(split))

    monkeypatch.setenv("VALIDATION_HASH_WORKERS", "1")
    serial = s40._compute_integrity_rows(all_files)
    monkeypatch.setenv("VALIDATION_HASH_WORKERS", "4")
    parallel = s40._compute_integrity_rows(all_files)

    assert serial == parallel
    assert serial  # non-empty
    # Every recomputed hash matches the stored one on a clean tree.
    assert all(row[5] is True for row in serial)


# --------------------------------------------------------------------------- #
# Sample mode over an S3 split backend: hydrate ONLY the stratified sample
# (parallel), skip _validation/, write a manifest. Offline via moto.
# --------------------------------------------------------------------------- #
@mock_aws
def test_sample_mode_s3_hydrates_only_the_sample(tmp_path, monkeypatch):
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="split-test")
    b = S3Backend(bucket="split-test", prefix="split", client=client)
    # Two hosts, a Practitioner leaf with 5 objects each + one entry leaf each,
    # plus a _validation artifact that must never be hydrated.
    for host in ("h1.example.org", "h2.example.org"):
        for i in range(5):
            b.write(rel_path=f"{host}/fhir-plannet/Practitioner/u{i}.json",
                    data=b'{"provenance":{},"resource":{}}')
        b.write(rel_path=f"{host}/machine-readable-json/entry/e0.json",
                data=b'{"provenance":{},"entry":{}}')
    b.write(rel_path="_validation/payer.duckdb", data=b"DUCKDB")

    scratch = tmp_path / "hydrated"
    monkeypatch.setenv("SPLIT_BACKEND", "s3")
    monkeypatch.setenv("SPLIT_S3_BUCKET", "split-test")
    monkeypatch.setenv("SPLIT_S3_PREFIX", "split")
    monkeypatch.setenv("SPLIT_LOCAL_SCRATCH", str(scratch))
    monkeypatch.setenv("VALIDATION_MODE", "sample")
    monkeypatch.setenv("VALIDATION_SAMPLE_PER_LEAF", "2")
    monkeypatch.setenv("VALIDATION_HYDRATE_WORKERS", "4")

    out_root = s40.prepare_split_root(split_root="unused", mode="sample")
    assert Path(out_root) == scratch

    hydrated = s40._local_split_rels(str(scratch))
    # 2 hosts x (2 Practitioner capped + 1 entry) = 6; _validation excluded.
    assert len(hydrated) == 6
    assert not (scratch / "_validation" / "payer.duckdb").exists()
    for host in ("h1.example.org", "h2.example.org"):
        assert sum(1 for r in hydrated
                   if r.startswith(f"{host}/fhir-plannet/Practitioner/")) == 2
    assert (scratch / "_validation" / "validation_sample_sample.txt").exists()


def test_full_mode_parallel_hash_run_passes(tmp_path, monkeypatch):
    """End-to-end: full mode with a ProcessPool re-hash still all-passes."""
    split = build_split_tree(tmp_path)
    monkeypatch.setenv("VALIDATION_HASH_WORKERS", "4")
    rc = s40.run(split_root=str(split),
                 db_path=str(tmp_path / "v" / "f.duckdb"),
                 docs_dir=str(tmp_path / "v" / "docs"),
                 inlaw_dir="inlaw_tests")
    assert rc == 0
