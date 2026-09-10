"""A10-A14: Step 30 split -> inline-wrapper per-entity files + lineage CSV,
raw mirror untouched, idempotent uuid5 paths."""

import csv
import hashlib
import json

from storage import LocalDirBackend
from step_30_split import SplitOrchestrator
from mirror_paths import iter_mirror_files
from conftest import VALID_NPI


def _run_split(raw_root, split_root):
    backend = LocalDirBackend(root=str(split_root))
    return SplitOrchestrator.run(
        raw_root=str(raw_root), split_backend=backend,
        lineage_rel_path="data_lineage.csv", sample_every_n=500)


def _mirror_hashes(root):
    return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in iter_mirror_files(raw_root=str(root))}


def test_split_writes_inline_wrapper_files(raw_mirror, tmp_path):
    split_root = tmp_path / "split"
    stats = _run_split(raw_mirror, split_root)

    # Bundle(2) + single resource(1) = 3 FHIR entities; MRJSON = 2 entries.
    assert stats["entities_written"] == 5
    # bundle + single + mrjson split; index + junk skipped.
    assert stats["files_split"] == 3
    assert stats["skipped_files"] == 2

    # Every split file is an inline wrapper (D3), not a sidecar.
    fhir_files = list(split_root.rglob("fhir-plannet/**/*.json"))
    mr_files = list(split_root.rglob("machine-readable-json/**/*.json"))
    assert len(fhir_files) == 3
    assert len(mr_files) == 2

    for fp in fhir_files:
        obj = json.loads(fp.read_bytes())
        assert set(obj.keys()) == {"provenance", "resource"}
        assert obj["provenance"]["uuid5"] == fp.stem  # filename == uuid5

    for fp in mr_files:
        obj = json.loads(fp.read_bytes())
        assert set(obj.keys()) == {"provenance", "entry"}


def test_split_path_layout(raw_mirror, tmp_path):
    split_root = tmp_path / "split"
    _run_split(raw_mirror, split_root)
    # <host>/<format>/<ResourceType|entry>/<uuid5>.json
    assert (split_root / "example.org" / "fhir-plannet" / "Practitioner").is_dir()
    assert (split_root / "example.org" / "fhir-plannet" / "Organization").is_dir()
    assert (split_root / "example.org" / "fhir-plannet" / "InsurancePlan").is_dir()
    assert (split_root / "example.org" / "machine-readable-json" / "entry").is_dir()


def test_lineage_csv_written(raw_mirror, tmp_path):
    split_root = tmp_path / "split"
    _run_split(raw_mirror, split_root)
    lineage = split_root / "data_lineage.csv"
    assert lineage.exists()
    rows = list(csv.DictReader(lineage.open()))
    assert len(rows) == 5
    # The Practitioner row carries the valid NPI and npi_valid True.
    prac = [r for r in rows if r["resource_type"] == "Practitioner"]
    assert len(prac) == 1
    assert prac[0]["npi"] == VALID_NPI
    assert prac[0]["npi_valid"] == "True"


def test_raw_mirror_untouched(raw_mirror, tmp_path):
    """AC14: Step 30 never modifies the raw mirror (byte-for-byte identical)."""
    before = _mirror_hashes(raw_mirror)
    _run_split(raw_mirror, tmp_path / "split")
    after = _mirror_hashes(raw_mirror)
    assert before == after


def test_a1_lineage_manifest_idempotent(raw_mirror, tmp_path):
    """A1 fail-closed: Step 30 is the SINGLE writer of data_lineage.csv and now
    truncate-and-rewrites it. Running twice must leave the row count STABLE and
    introduce NO duplicate uuid5 (the pre-fix open_append doubled the rows and
    duplicated every uuid5 on a re-run)."""
    split_root = tmp_path / "split"
    _run_split(raw_mirror, split_root)
    rows1 = list(csv.DictReader((split_root / "data_lineage.csv").open()))
    _run_split(raw_mirror, split_root)
    rows2 = list(csv.DictReader((split_root / "data_lineage.csv").open()))

    assert len(rows1) == 5
    assert len(rows2) == 5, "re-run must not append duplicate lineage rows"
    uuids = [r["uuid5"] for r in rows2]
    assert len(uuids) == len(set(uuids)), "re-run must not duplicate any uuid5"
    # A single header line only (no repeated header from a second append pass).
    text = (split_root / "data_lineage.csv").read_text()
    assert text.count("uuid5,source_url,source_host") == 1


def test_split_idempotent_uuid5(raw_mirror, tmp_path):
    """AC12: re-running produces the SAME uuid5 paths (last-writer-wins), so the
    split-file set does not grow on re-run."""
    split_root = tmp_path / "split"
    _run_split(raw_mirror, split_root)
    first = sorted(p.name for p in split_root.rglob("*.json"))
    _run_split(raw_mirror, split_root)
    second = sorted(p.name for p in split_root.rglob("*.json"))
    assert first == second
