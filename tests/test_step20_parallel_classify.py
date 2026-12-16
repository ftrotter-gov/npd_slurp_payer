"""Step 20 parallel read+classify (CLASSIFY_READ_WORKERS) -- equivalence.

The per-file S3 GET is the cost in Step 20, so reads fan across a thread pool;
the single-writer classification.csv, the counts, and the sampler stay on the
main thread. Parallel output must be IDENTICAL to the serial default, compared
row-order-insensitively (thread completion order is nondeterministic).
"""

import csv
import io

from storage import LocalDirBackend
from step_20_classify import ClassifyOrchestrator
from conftest import (
    plannet_bundle_bytes, single_plannet_resource_bytes, mrjson_bytes,
    index_bytes, other_bytes, ndjson_bytes,
)


def _seed_raw(root, *, n_hosts=8):
    """A raw mirror spanning many hosts with one of every class per host, so the
    read pool has real fan-out and every classification branch is exercised."""
    payloads = {
        "data/bundle.json": plannet_bundle_bytes(),
        "single.json": single_plannet_resource_bytes(),
        "mrjson.json": mrjson_bytes(),
        "index.json": index_bytes(),
        "junk.json": other_bytes(),
        "export.ndjson": ndjson_bytes(),
    }
    for i in range(n_hosts):
        host = root / f"pay{i:02d}.example.org"
        for rel, data in payloads.items():
            p = host / rel
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_bytes(data)
    return root


def _classify(tmp_path, *, workers, monkeypatch):
    monkeypatch.setenv("CLASSIFY_READ_WORKERS", str(workers))
    raw = _seed_raw(tmp_path / "raw")
    split = tmp_path / "split"
    backend = LocalDirBackend(root=str(split))
    counts = ClassifyOrchestrator.run(
        raw_root=str(raw), split_backend=backend,
        report_rel_path="classification.csv", sample_every_n=500)
    csv_bytes = (split / "classification.csv").read_bytes()
    rows = list(csv.DictReader(io.StringIO(csv_bytes.decode("utf-8"))))
    return counts, rows


def _row_set(rows):
    return {tuple(sorted(r.items())) for r in rows}


def test_classify_read_workers_equals_serial(tmp_path, monkeypatch):
    serial_counts, serial_rows = _classify(
        tmp_path / "s", workers=1, monkeypatch=monkeypatch)
    par_counts, par_rows = _classify(
        tmp_path / "p", workers=16, monkeypatch=monkeypatch)

    assert serial_counts == par_counts
    # Same rows regardless of completion order, and no rows dropped/duplicated.
    assert _row_set(serial_rows) == _row_set(par_rows)
    assert len(serial_rows) == len(par_rows)


def test_classify_read_workers_counts_are_correct(tmp_path, monkeypatch):
    counts, rows = _classify(tmp_path, workers=8, monkeypatch=monkeypatch)
    # 8 hosts x 6 files = 48 classified rows.
    assert len(rows) == 48
    # Each host contributes: 2 fhir-plannet (bundle+single), 1 mrjson, 1 index,
    # 1 other, 1 ndjson.
    assert counts["fhir-plannet"] == 16
    assert counts["machine-readable-json"] == 8
    assert counts["fhir-ndjson"] == 8
