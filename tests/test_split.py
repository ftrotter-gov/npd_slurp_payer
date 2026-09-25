"""A10-A14: Step 30 split -> inline-wrapper per-entity files + lineage CSV,
raw mirror untouched, idempotent uuid5 paths."""

import csv
import hashlib
import json

import boto3
from moto import mock_aws

from storage import LocalDirBackend, S3Backend
from step_30_split import SplitOrchestrator
from mirror_paths import iter_mirror_files
from conftest import VALID_NPI, ndjson_bytes, ndjson_idless_bytes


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


@mock_aws
def test_split_reads_raw_from_s3(raw_mirror, tmp_path, monkeypatch):
    """With RAW_BACKEND=s3, Step 30 splits the raw mirror read from S3, producing
    the SAME entity/file counts as the local walk (companion-gap fix)."""
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-raw-test")
    raw_s3 = S3Backend(bucket="payer-raw-test", prefix="raw", client=client)
    for path in sorted(raw_mirror.rglob("*")):
        if path.is_file():
            raw_s3.write(rel_path=path.relative_to(raw_mirror).as_posix(),
                         data=path.read_bytes())

    monkeypatch.setenv("RAW_BACKEND", "s3")
    monkeypatch.setenv("RAW_S3_BUCKET", "payer-raw-test")
    monkeypatch.setenv("RAW_S3_PREFIX", "raw")

    split_root = tmp_path / "split"
    stats = SplitOrchestrator.run(
        raw_root="unused-under-s3", split_backend=LocalDirBackend(root=str(split_root)),
        lineage_rel_path="data_lineage.csv", sample_every_n=500)

    assert stats["entities_written"] == 5
    assert stats["files_split"] == 3
    assert stats["skipped_files"] == 2
    # retrieved_at comes from the S3 object's LastModified (tz-aware ISO string).
    rows = list(csv.DictReader((split_root / "data_lineage.csv").open()))
    assert rows and all(r["retrieved_at"].endswith("+00:00") for r in rows)


@mock_aws
def test_split_writes_lineage_to_s3_via_streaming(raw_mirror, tmp_path):
    """Exact production path that OOM'd: an S3 split_backend. Step 30 spills the
    lineage CSV to a temp file and stream-uploads it with S3Backend.write_fileobj
    (managed transfer, bounded RAM) -- the manifest lands intact in the bucket
    and no temp file is left behind."""
    import glob
    import tempfile as _tf
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-split-test")
    split_s3 = S3Backend(bucket="payer-split-test", prefix="split", client=client)

    before = set(glob.glob(_tf.gettempdir() + "/data_lineage.*.csv"))
    stats = SplitOrchestrator.run(
        raw_root=str(raw_mirror), split_backend=split_s3,
        lineage_rel_path="data_lineage.csv", sample_every_n=500)
    after = set(glob.glob(_tf.gettempdir() + "/data_lineage.*.csv"))

    assert stats["entities_written"] == 5
    # Manifest streamed to S3, header + one row per entity, all rows persisted.
    body = client.get_object(
        Bucket="payer-split-test", Key="split/data_lineage.csv")["Body"].read()
    rows = list(csv.DictReader(body.decode("utf-8").splitlines()))
    assert len(rows) == stats["entities_written"]
    # The spill temp file is cleaned up (finally-block os.unlink).
    assert after == before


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


# --- NDJSON ($export) split lane ---------------------------------------------
def _ndjson_raw(tmp_path, payload, *, host="export.example.org", name="Export.ndjson"):
    raw = tmp_path / "raw" / host
    raw.mkdir(parents=True)
    (raw / name).write_bytes(payload)
    return tmp_path / "raw"


def test_split_ndjson_writes_fhir_resources(tmp_path):
    """Each NDJSON line's FHIR resource is split into the fhir-plannet layer, so an
    $export shard and a Bundle contribute to the same per-entity tree."""
    raw = _ndjson_raw(tmp_path, ndjson_bytes())
    split_root = tmp_path / "split"
    stats = _run_split(raw, split_root)

    assert stats["entities_written"] == 3   # 3 resources across 3 lines
    assert stats["files_split"] == 1
    fhir_files = list(split_root.rglob("fhir-plannet/**/*.json"))
    assert len(fhir_files) == 3
    for fp in fhir_files:
        obj = json.loads(fp.read_bytes())
        assert set(obj.keys()) == {"provenance", "resource"}
        assert obj["provenance"]["format"] == "fhir-plannet"
        assert obj["provenance"]["uuid5"] == fp.stem

    # The NPI-bearing Practitioner carried its NPI + Luhn validity through.
    prac = [f for f in fhir_files if json.loads(f.read_bytes())["resource"]
            ["resourceType"] == "Practitioner"]
    assert len(prac) == 1
    prov = json.loads(prac[0].read_bytes())["provenance"]
    assert prov["npi"] == VALID_NPI
    assert prov["npi_valid"] is True


def test_split_ndjson_idless_lines_get_distinct_paths(tmp_path):
    """Three id-less resources on distinct lines must produce three DISTINCT uuid5
    files -- the line-scoped fallback id prevents the collapse a per-line index
    would cause (uuid5 = f(source_url, resource_type, resource_id))."""
    raw = _ndjson_raw(tmp_path, ndjson_idless_bytes())
    split_root = tmp_path / "split"
    stats = _run_split(raw, split_root)

    assert stats["entities_written"] == 3
    loc_files = list(split_root.rglob("fhir-plannet/Location/*.json"))
    assert len(loc_files) == 3
    uuids = {p.stem for p in loc_files}
    assert len(uuids) == 3, "id-less NDJSON lines must not collide on one uuid5"


def test_split_ndjson_idempotent(tmp_path):
    """Re-running the NDJSON split reproduces the SAME uuid5 file set (the fallback
    id is derived from a deterministic line number)."""
    raw = _ndjson_raw(tmp_path, ndjson_idless_bytes())
    split_root = tmp_path / "split"
    _run_split(raw, split_root)
    first = sorted(p.name for p in split_root.rglob("*.json"))
    _run_split(raw, split_root)
    second = sorted(p.name for p in split_root.rglob("*.json"))
    assert first == second


def test_split_ndjson_lineage_rows(tmp_path):
    raw = _ndjson_raw(tmp_path, ndjson_bytes())
    split_root = tmp_path / "split"
    _run_split(raw, split_root)
    rows = list(csv.DictReader((split_root / "data_lineage.csv").open()))
    assert len(rows) == 3
    assert {r["format"] for r in rows} == {"fhir-plannet"}
    assert {r["resource_type"] for r in rows} == {
        "Practitioner", "Organization", "Location"}


# --- Parallel entity writes (SPLIT_WRITE_WORKERS) --------------------------------

def test_parallel_writer_matches_synchronous(raw_mirror, tmp_path, monkeypatch):
    """SPLIT_WRITE_WORKERS>1 fans out the per-entity PUTs but must produce the
    IDENTICAL split tree, counts, and lineage manifest as the synchronous path."""
    sync_root = tmp_path / "sync"
    stats_sync = _run_split(raw_mirror, sync_root)

    monkeypatch.setenv("SPLIT_WRITE_WORKERS", "8")
    par_root = tmp_path / "par"
    stats_par = _run_split(raw_mirror, par_root)

    assert stats_par == stats_sync
    sync_files = sorted(p.relative_to(sync_root).as_posix()
                        for p in sync_root.rglob("*.json"))
    par_files = sorted(p.relative_to(par_root).as_posix()
                       for p in par_root.rglob("*.json"))
    assert par_files == sync_files
    # Identical entity SET and lineage manifest (order-insensitive). Bodies carry a
    # per-run split_at timestamp, so compare the stable uuid5 keys, not raw bytes.
    sync_rows = sorted(r["uuid5"] for r in
                       csv.DictReader((sync_root / "data_lineage.csv").open()))
    par_rows = sorted(r["uuid5"] for r in
                      csv.DictReader((par_root / "data_lineage.csv").open()))
    assert par_rows == sync_rows


def test_parallel_writer_propagates_write_error(tmp_path):
    """A failing backend PUT must surface (not be swallowed): _ParallelWriter
    re-raises the future's exception at drain/close time."""
    import pytest
    from step_30_split import _ParallelWriter

    class _BoomBackend:
        def write(self, *, rel_path, data):
            raise RuntimeError("put failed")

    pw = _ParallelWriter(backend=_BoomBackend(), max_workers=4)
    with pytest.raises(RuntimeError, match="put failed"):
        for i in range(100):
            pw.submit(rel_path=f"x/{i}.json", data=b"{}")
        pw.close()
    pw.shutdown()  # idempotent teardown


# --- multi-PROCESS file parallelism (SPLIT_FILE_WORKERS>1) --------------------
def test_split_file_workers_env(monkeypatch):
    """SPLIT_FILE_WORKERS parses like SPLIT_WRITE_WORKERS: default/garbage -> 1,
    sub-1 clamps to 1, a real count passes through."""
    from step_30_split import _split_file_workers
    monkeypatch.delenv("SPLIT_FILE_WORKERS", raising=False)
    assert _split_file_workers() == 1
    monkeypatch.setenv("SPLIT_FILE_WORKERS", "nope")
    assert _split_file_workers() == 1
    monkeypatch.setenv("SPLIT_FILE_WORKERS", "0")
    assert _split_file_workers() == 1
    monkeypatch.setenv("SPLIT_FILE_WORKERS", "4")
    assert _split_file_workers() == 4


def _stable_rows(root):
    """Lineage rows minus the per-run split_at timestamp, sorted by uuid5 -- the
    deterministic content a re-run (parallel or sequential) must reproduce."""
    rows = []
    for r in csv.DictReader((root / "data_lineage.csv").open()):
        r.pop("split_at", None)
        rows.append(r)
    return sorted(rows, key=lambda r: r["uuid5"])


def test_split_parallel_processes_match_sequential(raw_mirror, tmp_path, monkeypatch):
    """SPLIT_FILE_WORKERS>1 fans whole files across real worker PROCESSES. The
    result must be byte-for-byte the sequential output: same split-object path set,
    same per-object content (modulo the accepted per-run split_at), same lineage
    rows, same stats. Uses the LOCAL backend so the equivalence holds across a true
    process boundary (moto's S3 patch would not cross it)."""
    # Sequential baseline.
    monkeypatch.delenv("SPLIT_FILE_WORKERS", raising=False)
    seq = tmp_path / "seq"
    stats_seq = _run_split(raw_mirror, seq)

    # Parallel: 2 worker processes, each with its own PUT thread-pool.
    monkeypatch.setenv("SPLIT_FILE_WORKERS", "2")
    monkeypatch.setenv("SPLIT_WRITE_WORKERS", "4")
    par = tmp_path / "par"
    stats_par = SplitOrchestrator.run(
        raw_root=str(raw_mirror),
        split_backend=LocalDirBackend(root=str(par)),
        lineage_rel_path="data_lineage.csv", sample_every_n=500,
        split_backend_config={"kind": "local", "root": str(par)})

    assert stats_par == stats_seq
    # Same set of split object paths (deterministic uuid5 keys).
    seq_paths = sorted(p.relative_to(seq).as_posix()
                       for p in seq.rglob("*.json") if p.name != "data_lineage.csv")
    par_paths = sorted(p.relative_to(par).as_posix()
                       for p in par.rglob("*.json") if p.name != "data_lineage.csv")
    assert par_paths == seq_paths
    # Same per-object CONTENT, dropping only provenance.split_at (regenerated each
    # run) -- proves parallel entity output is otherwise identical.
    def _content(root, rel):
        obj = json.loads((root / rel).read_text())
        obj.get("provenance", {}).pop("split_at", None)
        return obj
    for rel in seq_paths:
        assert _content(par, rel) == _content(seq, rel)
    # Same lineage manifest (order-insensitive, split_at excluded).
    assert _stable_rows(par) == _stable_rows(seq)


@mock_aws
def test_split_file_group_worker_writes_s3(raw_mirror, tmp_path):
    """The process-pool task itself: called in-process (so moto intercepts its
    own boto3 client), it builds an S3 split backend from split_config, writes one
    object per entity, and spills a HEADERLESS lineage shard whose row count equals
    entities_written -- the shape the parent later merges under one header."""
    import os
    from mirror_paths import iter_mirror_rel_paths
    from storage import make_raw_backend
    from step_30_split import _split_file_group_worker, SplitOrchestrator

    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-split-test")

    raw_backend = make_raw_backend(root=str(raw_mirror))
    rels = list(iter_mirror_rel_paths(backend=raw_backend, shard_count=None,
                                      shard_index=None, only_hosts=None))
    payload = {
        "rels": rels,
        "raw_root": str(raw_mirror),
        "split_config": {"kind": "s3", "root": None,
                         "bucket": "payer-split-test", "prefix": "split"},
        "sample_every_n": 500,
        "put_workers": 1,
    }
    result = _split_file_group_worker(payload)
    try:
        assert result["stats"]["entities_written"] == 5
        # One S3 object per entity (the worker writes NO manifest -- that's the
        # parent's job after merging shards).
        objs = client.list_objects_v2(Bucket="payer-split-test", Prefix="split/")
        keys = [o["Key"] for o in objs.get("Contents", [])]
        assert len(keys) == 5
        assert all(k.endswith(".json") for k in keys)
        # The shard is HEADERLESS: its row count == entities_written (no +1 header).
        with open(result["tmp_path"], newline="") as fh:
            shard = list(csv.reader(fh))
        assert len(shard) == 5
        assert shard[0][0] != SplitOrchestrator.CSV_COLUMNS[0]  # first row is data
    finally:
        try:
            os.unlink(result["tmp_path"])
        except OSError:
            pass


# --- Resume / checkpoint (SPLIT_RESUME) --------------------------------------
# The split writes durable per-entity objects but only wrote data_lineage.csv at
# the very end, so a ceiling-kill lost the manifest AND made a resubmit re-scan
# every raw file. Resume (opt-in, default OFF) persists (lineage part, done-marker)
# pairs at RAW-FILE granularity so completed work survives a kill and a resubmit
# skips it. These tests pin: (1) resume output == non-resume output; (2) a second
# resume run is a no-op that keeps the manifest intact (no dup/lost rows); (3) a
# partial run then a resume completes the rest WITHOUT reprocessing done files;
# (4) the worker resume path persists parts + a done-marker and writes no manifest.


def _content_hosts_raw(tmp_path, hosts):
    """A raw mirror with the 3 splittable content files (bundle+single+mrjson =>
    5 entities, 0 skipped) under EACH host, for cross-host resume tests."""
    from conftest import (plannet_bundle_bytes, single_plannet_resource_bytes,
                          mrjson_bytes)
    root = tmp_path / "raw"
    for host in hosts:
        (root / host / "data").mkdir(parents=True)
        (root / host / "data" / "bundle.json").write_bytes(plannet_bundle_bytes())
        (root / host / "single.json").write_bytes(single_plannet_resource_bytes())
        (root / host / "mrjson.json").write_bytes(mrjson_bytes())
    return root


def test_resume_output_matches_nonresume(raw_mirror, tmp_path, monkeypatch):
    """SPLIT_RESUME=1 must produce the IDENTICAL split tree, stats, and lineage
    manifest as the default (non-resume) run -- resume changes HOW the manifest is
    assembled (from persisted parts), never WHAT it contains."""
    monkeypatch.delenv("SPLIT_RESUME", raising=False)
    plain = tmp_path / "plain"
    stats_plain = _run_split(raw_mirror, plain)

    monkeypatch.setenv("SPLIT_RESUME", "1")
    res = tmp_path / "res"
    stats_res = _run_split(raw_mirror, res)

    assert stats_res == stats_plain
    # Same entity object set (data_lineage.csv + _resume/ excluded).
    def _entities(root):
        return sorted(p.relative_to(root).as_posix() for p in root.rglob("*.json"))
    assert _entities(res) == _entities(plain)
    # Same lineage rows (order-insensitive, split_at excluded).
    assert _stable_rows(res) == _stable_rows(plain)


def test_resume_second_run_is_noop_manifest_stable(raw_mirror, tmp_path, monkeypatch):
    """A resubmit of an already-complete resume run must do NO work (every raw file
    already marked done) yet leave a correct manifest -- rebuilt from the persisted
    lineage parts -- with no duplicate/lost rows. This is the core 'resume without
    losing data' guarantee for the resubmit of a killed job that had finished."""
    monkeypatch.setenv("SPLIT_RESUME", "1")
    monkeypatch.setenv("SPLIT_CHECKPOINT_EVERY", "1")
    split_root = tmp_path / "split"

    stats1 = _run_split(raw_mirror, split_root)
    rows1 = list(csv.DictReader((split_root / "data_lineage.csv").open()))
    assert stats1["entities_written"] == 5 and len(rows1) == 5

    # Second run: a DIFFERENT run_id, but the done-set unions the prior run's
    # markers, so nothing is reprocessed.
    stats2 = _run_split(raw_mirror, split_root)
    rows2 = list(csv.DictReader((split_root / "data_lineage.csv").open()))

    assert stats2["files_split"] == 0, "already-done raw files must be skipped"
    assert stats2["entities_written"] == 0
    assert len(rows2) == 5, "manifest rebuilt from parts must keep every row"
    uuids = [r["uuid5"] for r in rows2]
    assert len(uuids) == len(set(uuids)), "no duplicate uuid5 across the resubmit"
    text = (split_root / "data_lineage.csv").read_text()
    assert text.count("uuid5,source_url,source_host") == 1  # single header


def test_resume_partial_then_completes_without_reprocessing(tmp_path, monkeypatch):
    """Simulate a kill mid-run: a first pass covers only host A (ONLY_HOSTS), then
    a full resume pass completes host B. The done host must NOT be reprocessed, and
    the final manifest must list BOTH hosts' entities (cross-run part union)."""
    raw = _content_hosts_raw(tmp_path, ["a.example.org", "b.example.org"])
    split_root = tmp_path / "split"
    monkeypatch.setenv("SPLIT_RESUME", "1")
    monkeypatch.setenv("SPLIT_CHECKPOINT_EVERY", "1")

    # Pass 1: only host A (as if the job was killed before reaching host B).
    monkeypatch.setenv("ONLY_HOSTS", "a.example.org")
    stats_a = _run_split(raw, split_root)
    assert stats_a["files_split"] == 3 and stats_a["entities_written"] == 5

    # Pass 2: full resume. Host A is already done -> skipped; only host B runs.
    monkeypatch.delenv("ONLY_HOSTS", raising=False)
    stats_b = _run_split(raw, split_root)
    assert stats_b["files_split"] == 3, "host A must not be reprocessed"
    assert stats_b["entities_written"] == 5

    # Final manifest: every entity from BOTH hosts, no duplicates.
    rows = list(csv.DictReader((split_root / "data_lineage.csv").open()))
    assert len(rows) == 10
    assert len({r["uuid5"] for r in rows}) == 10
    assert {r["source_host"] for r in rows} == {"a.example.org", "b.example.org"}


@mock_aws
def test_resume_worker_persists_parts_and_no_manifest(raw_mirror, tmp_path):
    """The process-pool task in RESUME mode: it persists (lineage part, done-marker)
    pairs to the split backend and returns tmp_path=None (no returned shard), and
    writes NO manifest -- the parent merges the parts."""
    from mirror_paths import iter_mirror_rel_paths
    from storage import make_raw_backend, S3Backend
    from step_30_split import (_split_file_group_worker, RESUME_DONE_DIR,
                               RESUME_LINEAGE_DIR)

    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-split-test")

    raw_backend = make_raw_backend(root=str(raw_mirror))
    rels = list(iter_mirror_rel_paths(backend=raw_backend, shard_count=None,
                                      shard_index=None, only_hosts=None))
    payload = {
        "rels": rels,
        "raw_root": str(raw_mirror),
        "split_config": {"kind": "s3", "root": None,
                         "bucket": "payer-split-test", "prefix": "split"},
        "sample_every_n": 500,
        "put_workers": 1,
        "resume": {"run_id": "job-xyz", "tag": "w0", "every": 1},
    }
    result = _split_file_group_worker(payload)

    assert result["tmp_path"] is None
    assert result["stats"]["entities_written"] == 5
    split_s3 = S3Backend(bucket="payer-split-test", prefix="split", client=client)
    done = [r for r in split_s3.iter_files(prefix=RESUME_DONE_DIR) if r.endswith(".txt")]
    parts = [r for r in split_s3.iter_files(prefix=RESUME_LINEAGE_DIR) if r.endswith(".csv")]
    assert done, "resume worker must persist done-markers"
    assert parts, "resume worker must persist lineage parts"
    # No manifest written by the worker.
    assert split_s3.read(rel_path="data_lineage.csv") is None
    # Every splittable raw file (3 of the 5) is recorded across the done-markers.
    recorded = set()
    for r in done:
        recorded.update(split_s3.read(rel_path=r).decode("utf-8").split())
    assert len([x for x in recorded if x]) == 5  # all 5 rels marked done (2 skip too)
