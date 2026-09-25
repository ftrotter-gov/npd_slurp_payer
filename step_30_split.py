#!/usr/bin/env python3
"""
FHIR Payer Slurp - Step 30: split bundles into provenance-stamped per-entity files.

Reads the Step-10 raw mirror (READ-ONLY -- the raw mirror stays byte-for-byte
unchanged, AC14) and, for each FHIR Plan-Net or machine-readable-JSON file, writes
one file per entity as an INLINE-WRAPPER object (PO decision D3):

  FHIR : {"provenance": {...}, "resource": {...}}   -- one per Bundle entry[].resource
  MRJSON: {"provenance": {...}, "entry": {...}}      -- one per array entry

at   <split_root>/<source_host>/<format>/<ResourceType|entry>/<uuid5>.json

and appends one row per split entity to the single-writer `data_lineage.csv`. The
uuid5 name makes re-runs idempotent (same entity -> same path, last-writer-wins).
"""

import argparse
import csv
import io
import json
import logging
import os
import shutil
import sys
import tempfile
from collections import deque
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from datetime import datetime, timezone

from dotenv import load_dotenv

from mirror_paths import (
    reconstruct_url_from_rel, iter_mirror_rel_paths,
    shard_config_from_env, sharded_report_rel_path, only_hosts_from_env,
)
from storage import make_backend, make_raw_backend, safe_path_segment
from sampler import ValidationSampler
from provenance import build_provenance, extract_npi_from_fhir
from step_20_classify import _analyze, PLAN_NET_TYPES, _mrjson_entry

FHIR_FORMAT = "fhir-plannet"
MRJSON_FORMAT = "machine-readable-json"
# Newline-delimited JSON ($export output). Its per-line FHIR resources are split
# into the SAME layer as fhir-plannet (fmt=FHIR_FORMAT), so a resource harvested
# as NDJSON and one harvested in a Bundle land side-by-side under <host>/fhir-plannet/.
NDJSON_FORMAT = "fhir-ndjson"


def _extract_fhir_resources(obj) -> list:
    """Return the list of FHIR resources to split: every Bundle entry[].resource,
    or the single resource itself if the file is a bare Plan-Net resource."""
    rt = obj.get("resourceType") if isinstance(obj, dict) else None
    if rt == "Bundle":
        return [e.get("resource") for e in (obj.get("entry") or [])
                if isinstance(e, dict) and e.get("resource")]
    if rt in PLAN_NET_TYPES:
        return [obj]
    return []


def _extract_mrjson_entries(obj) -> list:
    """Return the list of MRJSON entries to split."""
    if isinstance(obj, list):
        return list(obj)
    if isinstance(obj, dict):
        if _mrjson_entry(obj):
            return [obj]
        for v in obj.values():
            if isinstance(v, list) and any(_mrjson_entry(e) for e in v):
                return list(v)
    return []


def _iso_mtime(*, backend, rel_path: str) -> str:
    """The raw object's last-modified time as an ISO-8601 UTC timestamp
    (retrieved_at), sourced through the backend so it works for a local file or
    an S3 object alike. Falls back to 'now' if the backend cannot report one."""
    mt = backend.mtime(rel_path=rel_path)
    return (mt or datetime.now(timezone.utc)).isoformat()


class _ParallelWriter:
    """Bounded-parallel fan-out for the per-entity backend.write (one S3 PUT per
    entity -- the I/O bottleneck that made mega-hosts exceed the 12h job timeout).

    Only the PUT is dispatched to a thread pool; json.dumps, writer.writerow and
    sampler.observe stay on the caller's thread, so the lineage CSV and sampler
    remain single-writer and need no locks. Backpressure caps outstanding PUTs at
    `max_inflight` (bounded memory -- pending bodies stay referenced by futures)
    and surfaces any write error promptly via .result() instead of swallowing it.
    boto3 S3 clients are thread-safe for concurrent calls, and split entities use
    distinct uuid5 keys, so concurrent PUTs never contend on the same object."""

    def __init__(self, *, backend, max_workers: int, max_inflight: int = None):
        self._backend = backend
        self._pool = ThreadPoolExecutor(max_workers=max_workers)
        self._inflight = deque()
        self._max_inflight = max_inflight or max_workers * 8
        self._closed = False

    def submit(self, *, rel_path: str, data: bytes) -> None:
        self._drain_to(self._max_inflight - 1)
        self._inflight.append(
            self._pool.submit(self._backend.write, rel_path=rel_path, data=data))

    def _drain_to(self, n: int) -> None:
        while len(self._inflight) > n:
            self._inflight.popleft().result()  # re-raises a failed PUT here

    def drain(self) -> None:
        """Block until every CURRENTLY-outstanding PUT is durable, WITHOUT shutting
        the pool down (unlike close()). Used to establish a durability barrier
        before a resume checkpoint is recorded, so a checkpointed raw file always
        names objects that are already persisted -- then more PUTs can be submitted.
        Re-raises the first failed PUT."""
        self._drain_to(0)

    def close(self) -> None:
        """Block until every outstanding PUT is durable (raises on any failure).
        Call BEFORE writing the lineage manifest so the manifest only lists
        entities whose objects are actually persisted."""
        if self._closed:
            return
        try:
            self._drain_to(0)
        finally:
            self._closed = True
            self._pool.shutdown(wait=True)

    def shutdown(self) -> None:
        """Idempotent teardown for the error path: stop the pool without waiting
        on (or re-raising from) remaining futures. Safe after close()."""
        if self._closed:
            return
        self._closed = True
        for fut in self._inflight:
            fut.cancel()
        self._pool.shutdown(wait=False)


def _split_write_workers() -> int:
    """Thread count for parallel entity PUTs, from SPLIT_WRITE_WORKERS (default 1
    = synchronous, preserving prior single-threaded behaviour and the tests)."""
    try:
        n = int(os.getenv("SPLIT_WRITE_WORKERS", "1"))
    except ValueError:
        return 1
    return n if n >= 1 else 1


def _split_file_workers() -> int:
    """Number of WORKER PROCESSES that split raw files concurrently, from
    SPLIT_FILE_WORKERS (default 1 = the single-process sequential loop, unchanged).

    The per-entity work (json.loads of a multi-MB bundle, build_provenance's
    sha256+uuid5, json.dumps of each wrapper) is CPU-bound and GIL-held, so a
    thread pool cannot parallelize it -- one mega-host saturates a single core
    while the other vCPUs idle. Fanning whole files across PROCESSES gives each a
    private GIL, so a 4-vCPU container actually uses all four cores. Each process
    is fully self-contained (own S3 clients, own PUT thread-pool, own headerless
    lineage-CSV shard), so the CSV writer / sampler never cross a thread boundary
    and need no locks; the parent merges the shards into the single manifest."""
    try:
        n = int(os.getenv("SPLIT_FILE_WORKERS", "1"))
    except ValueError:
        return 1
    return n if n >= 1 else 1


# --- Resume / checkpoint (SPLIT_RESUME) --------------------------------------
# Split entity output is already durable (each entity is an idempotent uuid5 PUT)
# and safe on a kill; what a mid-run kill lost was (a) all progress -- a resubmit
# re-scanned every raw file -- and (b) data_lineage.csv, written only at the end.
# Resume closes both gaps at RAW-FILE granularity: after every SPLIT_CHECKPOINT_EVERY
# files a worker drains its PUTs (durability barrier) then persists a headerless
# lineage part FIRST and a done-marker SECOND. On startup the union of all
# done-markers is skipped; on completion the lineage parts WITH a matching
# done-marker are merged into the canonical data_lineage.csv (an orphan lineage
# part from a between-uploads kill is ignored, so a redone file never double-counts).
RESUME_DONE_DIR = "_resume/done"
RESUME_LINEAGE_DIR = "_resume/lineage"


def _split_resume_enabled() -> bool:
    """Resume is opt-in (SPLIT_RESUME truthy). Default OFF preserves the exact
    single-manifest behaviour and every existing test."""
    return os.getenv("SPLIT_RESUME", "").strip().lower() in ("1", "true", "yes", "on")


def _checkpoint_every() -> int:
    """Raw files processed between checkpoint flushes (SPLIT_CHECKPOINT_EVERY,
    default 200). Smaller = less redo on a kill but more small S3 objects."""
    try:
        n = int(os.getenv("SPLIT_CHECKPOINT_EVERY", "200"))
    except ValueError:
        return 200
    return n if n >= 1 else 1


def _resume_run_id() -> str:
    """A per-invocation token that namespaces this run's checkpoint parts so a
    resubmit never collides with the prior (killed) run's parts, while the
    done-set still UNIONS across every run's parts (so it resumes). Batch injects
    AWS_BATCH_JOB_ID, but that is the SAME across a job's retry ATTEMPTS -- two
    attempts of one job would reuse identical part base names (w0.000000, ...) and
    the later attempt would overwrite the earlier's done-marker/lineage pair. So we
    always append a short random token: uniqueness across attempts AND runs. The
    done-set unioning is unaffected (it reads every marker regardless of run_id),
    so more-unique names only ever help. Fall back to a pure uuid for local runs."""
    import uuid
    salt = uuid.uuid4().hex[:8]
    job = os.getenv("AWS_BATCH_JOB_ID")
    return f"{job}.{salt}" if job else f"local-{salt}"


def _part_base(rel_path: str) -> str:
    """'_resume/done/<base>.txt' or '_resume/lineage/<base>.csv' -> '<base>'."""
    from pathlib import PurePosixPath
    name = PurePosixPath(rel_path).name
    for suf in (".txt", ".csv"):
        if name.endswith(suf):
            return name[: -len(suf)]
    return name


def _load_done_rels(*, split_backend) -> set:
    """Union of raw-file keys recorded across ALL runs' done-markers under
    _resume/done/. Compact text (one rel per line), so reading every marker at
    startup is cheap even at 55k files."""
    done = set()
    for rel in split_backend.iter_files(prefix=RESUME_DONE_DIR):
        if not rel.endswith(".txt"):
            continue
        data = split_backend.read(rel_path=rel)
        if not data:
            continue
        for line in data.decode("utf-8").splitlines():
            line = line.strip()
            if line:
                done.add(line)
    return done


def _merge_lineage_parts(*, split_backend, lineage_rel_path: str) -> int:
    """Merge every lineage part that HAS a matching done-marker into the canonical
    single-writer data_lineage.csv (header once, then each part's headerless rows).
    Streams through temp files at bounded RAM (a part can be large), mirroring
    merge_shards. Orphan lineage parts (no done-marker) are skipped. Returns the
    number of data rows written."""
    bases = {_part_base(rel) for rel in split_backend.iter_files(prefix=RESUME_DONE_DIR)
             if rel.endswith(".txt")}
    merged = tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", newline="",
        prefix="data_lineage.resume.", suffix=".csv", delete=False)
    data_rows = 0
    shard_tmp = None
    try:
        csv.DictWriter(merged, fieldnames=SplitOrchestrator.CSV_COLUMNS).writeheader()
        merged.flush()
        merged.close()
        with open(merged.name, "ab") as dst:
            for base in sorted(bases):
                part_rel = f"{RESUME_LINEAGE_DIR}/{base}.csv"
                st = tempfile.NamedTemporaryFile(
                    mode="wb", prefix="lineage.part.", suffix=".csv", delete=False)
                shard_tmp = st.name
                st.close()
                with open(shard_tmp, "wb") as sf:
                    found = split_backend.read_fileobj(rel_path=part_rel, fileobj=sf)
                if not found:
                    # A done-marker with no lineage part cannot occur (lineage is
                    # uploaded first); be defensive and skip rather than fail.
                    logging.warning(f"resume: lineage part missing for {base}; skipping")
                    os.unlink(shard_tmp)
                    shard_tmp = None
                    continue
                with open(shard_tmp, "rb") as sf:
                    for line in sf:
                        if not line.strip():
                            continue
                        dst.write(line if line.endswith(b"\n") else line + b"\n")
                        data_rows += 1
                os.unlink(shard_tmp)
                shard_tmp = None
        with open(merged.name, "rb") as fh:
            split_backend.write_fileobj(rel_path=lineage_rel_path, fileobj=fh)
    finally:
        try:
            merged.close()
        except Exception:
            pass
        try:
            os.unlink(merged.name)
        except OSError:
            pass
        if shard_tmp:
            try:
                os.unlink(shard_tmp)
            except OSError:
                pass
    return data_rows


class _ResumeCheckpoint:
    """Owns the current batch's headerless lineage temp + its writer, and flushes
    a (lineage part, done-marker) pair to the split backend every `every` files
    after draining the PUT pool. One instance per worker (sequential run or child
    process); `tag` disambiguates concurrent workers, `run_id` disambiguates runs."""

    def __init__(self, *, split_backend, run_id: str, tag: str, every: int):
        self._backend = split_backend
        self._run_id = run_id
        self._tag = tag
        self._every = max(1, every)
        self._seq = 0
        self._pending = []
        self._tmp = None
        self._writer = None
        self._open_part()

    def _open_part(self):
        self._tmp = tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", newline="",
            prefix="data_lineage.ckpt.", suffix=".csv", delete=False)
        # Headerless: _merge_lineage_parts writes the single header on merge.
        self._writer = csv.DictWriter(self._tmp, fieldnames=SplitOrchestrator.CSV_COLUMNS)

    @property
    def writer(self):
        return self._writer

    def mark_done(self, rel: str):
        self._pending.append(rel)

    def batch_full(self) -> bool:
        return len(self._pending) >= self._every

    def flush(self, *, pool, final: bool = False):
        """Durability barrier + persist this batch. Order is load-bearing: drain
        PUTs, upload the lineage part, THEN the done-marker (so a kill between the
        two leaves an ignored orphan part, never a done-marker without its rows)."""
        if not self._pending:
            if final:
                self._discard_tmp()
            return
        if pool is not None:
            pool.drain()
        self._tmp.flush()
        self._tmp.close()
        base = f"{self._run_id}.{self._tag}.{self._seq:06d}"
        with open(self._tmp.name, "rb") as fh:
            self._backend.write_fileobj(
                rel_path=f"{RESUME_LINEAGE_DIR}/{base}.csv", fileobj=fh)
        self._backend.write(
            rel_path=f"{RESUME_DONE_DIR}/{base}.txt",
            data=("\n".join(self._pending) + "\n").encode("utf-8"))
        self._unlink_tmp()
        self._pending = []
        self._seq += 1
        if final:
            self._tmp = None
            self._writer = None
        else:
            self._open_part()

    def _unlink_tmp(self):
        try:
            os.unlink(self._tmp.name)
        except OSError:
            pass

    def _discard_tmp(self):
        if self._tmp is not None:
            try:
                self._tmp.close()
            except Exception:
                pass
            self._unlink_tmp()
            self._tmp = None
            self._writer = None

    def abort(self):
        """Error-path teardown: drop the un-uploaded current temp (its files will
        be reprocessed on resume -- they were never marked done)."""
        self._discard_tmp()


def _split_file_group_worker(payload: dict) -> dict:
    """ProcessPoolExecutor task: split one disjoint group of raw files end-to-end
    in a child process. Must be a module-level function with a picklable dict
    payload so it can be dispatched.

    Two modes, chosen by whether `payload["resume"]` is present:
      * NO resume (default): lineage rows are spilled HEADERLESS to a single temp
        CSV whose path is returned; the parent merges the returned shards.
      * resume: a `_ResumeCheckpoint` persists (lineage part, done-marker) pairs to
        the split backend every `every` files (draining PUTs first), so a kill
        loses at most one un-flushed batch; the parent merges the persisted parts.
        No tmp_path is returned (tmp_path=None).

    Each child builds its OWN backends (fresh boto3 S3 clients -- never share a
    client across a fork) and its own PUT thread-pool + sampler, matching the
    sequential path's semantics exactly via the shared `_split_one_file` unit."""
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    cfg = payload["split_config"]
    raw_backend = make_raw_backend(root=payload["raw_root"])
    split_backend = make_backend(
        kind=cfg["kind"], root=cfg.get("root"),
        bucket=cfg.get("bucket"), prefix=cfg.get("prefix", ""))
    put_workers = payload["put_workers"]
    pool = (_ParallelWriter(backend=split_backend, max_workers=put_workers)
            if put_workers > 1 else None)
    sampler = ValidationSampler(sample_every_n=payload["sample_every_n"], step="step_30")
    resume_cfg = payload.get("resume")
    stats = {"files_split": 0, "entities_written": 0, "skipped_files": 0}

    if resume_cfg is not None:
        ckpt = _ResumeCheckpoint(
            split_backend=split_backend, run_id=resume_cfg["run_id"],
            tag=resume_cfg["tag"], every=resume_cfg["every"])
        try:
            for rel in payload["rels"]:
                n = SplitOrchestrator._split_one_file(
                    rel=rel, raw_backend=raw_backend, split_backend=split_backend,
                    writer=ckpt.writer, sampler=sampler, pool=pool)
                if n > 0:
                    stats["files_split"] += 1
                    stats["entities_written"] += n
                else:
                    stats["skipped_files"] += 1
                ckpt.mark_done(rel)
                if ckpt.batch_full():
                    ckpt.flush(pool=pool)
            ckpt.flush(pool=pool, final=True)
            if pool is not None:
                pool.close()
        except BaseException:
            if pool is not None:
                pool.shutdown()
            ckpt.abort()
            raise
        sampler.flush()
        return {"tmp_path": None, "stats": stats}

    tmp = tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", newline="",
        prefix="data_lineage.part.", suffix=".csv", delete=False)
    writer = csv.DictWriter(tmp, fieldnames=SplitOrchestrator.CSV_COLUMNS)
    try:
        for rel in payload["rels"]:
            n = SplitOrchestrator._split_one_file(
                rel=rel, raw_backend=raw_backend, split_backend=split_backend,
                writer=writer, sampler=sampler, pool=pool)
            if n > 0:
                stats["files_split"] += 1
                stats["entities_written"] += n
            else:
                stats["skipped_files"] += 1
        # Drain this process's PUTs BEFORE returning, so every row in the shard
        # names an object that is already durable (mirrors the sequential ordering).
        if pool is not None:
            pool.close()
        tmp.flush()
        tmp.close()
    except BaseException:
        if pool is not None:
            pool.shutdown()
        try:
            tmp.close()
        except Exception:
            pass
        try:
            os.unlink(tmp.name)
        except OSError:
            pass
        raise
    sampler.flush()
    return {"tmp_path": tmp.name, "stats": stats}


class SplitOrchestrator:
    """Splits the raw mirror and writes the single-writer data_lineage.csv."""

    CSV_COLUMNS = ["uuid5", "source_url", "source_host", "bundle_source_file",
                   "format", "resource_type", "resource_id", "npi", "npi_valid",
                   "retrieved_at", "split_at", "sha256", "split_path"]

    @staticmethod
    def _split_one_file(*, rel: str, raw_backend, split_backend, writer, sampler,
                        pool=None) -> int:
        """Read one raw file, classify it, and split it into per-entity objects +
        lineage rows. Returns the number of entities written; 0 means the file was
        skipped for ANY reason (unreadable/raced-deletion, unclassified, whole-file
        JSON undecodable, or classified-but-empty). The single unit of work shared
        by the sequential loop and every parallel worker process, so both paths
        produce byte-identical output. The caller owns the stats tally:
        `n > 0 -> files_split++ & entities_written += n; else skipped_files++`."""
        data = raw_backend.read(rel_path=rel)
        if data is None:
            return 0  # raced deletion; nothing to split
        classification = _analyze(data=data)["classification"]
        if classification not in (FHIR_FORMAT, MRJSON_FORMAT, NDJSON_FORMAT):
            return 0

        source_url = reconstruct_url_from_rel(rel_path=rel)
        bundle_source_file = rel
        retrieved_at = _iso_mtime(backend=raw_backend, rel_path=rel)

        if classification == NDJSON_FORMAT:
            # NDJSON holds >1 document, so a whole-file json.loads would fail;
            # split it line-by-line instead of materializing one big object.
            return SplitOrchestrator._split_ndjson(
                data=data, source_url=source_url,
                bundle_source_file=bundle_source_file, retrieved_at=retrieved_at,
                split_backend=split_backend, writer=writer, sampler=sampler,
                pool=pool)

        try:
            obj = json.loads(data)
        except (json.JSONDecodeError, ValueError):
            return 0

        if classification == FHIR_FORMAT:
            return SplitOrchestrator._split_fhir(
                obj=obj, source_url=source_url,
                bundle_source_file=bundle_source_file, retrieved_at=retrieved_at,
                split_backend=split_backend, writer=writer, sampler=sampler,
                pool=pool)
        return SplitOrchestrator._split_mrjson(
            obj=obj, source_url=source_url,
            bundle_source_file=bundle_source_file, retrieved_at=retrieved_at,
            split_backend=split_backend, writer=writer, sampler=sampler, pool=pool)

    @staticmethod
    def run(*, raw_root: str, split_backend, lineage_rel_path: str,
            sample_every_n: int, split_backend_config: dict = None) -> dict:
        logging.info("=" * 70)
        logging.info("FHIR Payer Slurp - Step 30: split into provenance-stamped files")
        logging.info(f"Raw mirror (read-only): {raw_root}")
        logging.info(f"Lineage report: {lineage_rel_path}")
        logging.info("=" * 70)

        stats = {"files_split": 0, "entities_written": 0, "skipped_files": 0}

        # A1: idempotent lineage manifest. Step 30 is the single writer of
        # data_lineage.csv and writes it ONCE (truncate-and-rewrite via last-write-
        # wins). Split file bytes are already stable (path/uuid5/sha256
        # deterministic), so a re-run reproduces the SAME manifest instead of
        # appending duplicate rows / duplicate uuid5s.
        # Read the raw mirror through a backend (RAW_BACKEND=s3 -> S3, else local
        # rooted at raw_root); Step 30 never branches on backend kind.
        raw_backend = make_raw_backend(root=raw_root)

        # Optional host-sharding for a parallel array job: disjoint hosts per shard
        # => disjoint <host>/... split entities (no write collisions), and a
        # per-shard lineage report under _shards/ (merged later into the canonical
        # data_lineage.csv).
        shard_count, shard_index = shard_config_from_env()
        if shard_count is not None:
            lineage_rel_path = sharded_report_rel_path(
                report_rel_path=lineage_rel_path, shard_index=shard_index)
            logging.info(f"Shard {shard_index}/{shard_count} -> lineage {lineage_rel_path}")

        # Optional explicit host restriction for a targeted re-run (mega-hosts that
        # timed out): touches only those hosts' <host>/... entities, idempotently.
        only_hosts = only_hosts_from_env()
        if only_hosts is not None:
            logging.info(f"ONLY_HOSTS -> {sorted(only_hosts)}")

        # Optional RESUME (SPLIT_RESUME): skip raw files already recorded done by a
        # prior (e.g. ceiling-killed) run, and persist lineage/done parts as we go
        # so a kill loses at most one un-flushed batch. done_rels unions every
        # prior run's markers; the run_id namespaces THIS run's new parts.
        resume = _split_resume_enabled()
        run_id = _resume_run_id() if resume else None
        every = _checkpoint_every()
        done_rels = _load_done_rels(split_backend=split_backend) if resume else set()
        if resume:
            logging.info(
                f"SPLIT_RESUME on (run_id={run_id}, checkpoint every {every} files):"
                f" {len(done_rels)} raw files already done -> will be skipped")

        # Parallel entity PUTs (SPLIT_WRITE_WORKERS>1): the per-object write is one
        # bottleneck, so fan it out while keeping the CSV/sampler single-threaded.
        workers = _split_write_workers()

        # Multi-PROCESS file parallelism (SPLIT_FILE_WORKERS>1): the CPU-bound
        # per-entity work (parse + provenance + dumps) is GIL-serialized, so on a
        # mega-host one core saturates while the rest idle. Fan whole files across
        # processes so a multi-vCPU container uses every core; each process is
        # self-contained and the parent merges the per-process lineage shards.
        file_workers = _split_file_workers()
        if file_workers > 1:
            logging.info(
                f"Parallel file processing: {file_workers} worker processes"
                f" x {workers} PUT threads each")
            return SplitOrchestrator._run_parallel(
                raw_root=raw_root, raw_backend=raw_backend,
                split_backend=split_backend,
                split_backend_config=split_backend_config,
                lineage_rel_path=lineage_rel_path, sample_every_n=sample_every_n,
                shard_count=shard_count, shard_index=shard_index,
                only_hosts=only_hosts, file_workers=file_workers,
                put_workers=workers, stats=stats,
                resume=resume, run_id=run_id, every=every, done_rels=done_rels)

        # --- sequential single-process path (default, SPLIT_FILE_WORKERS<=1) -----
        sampler = ValidationSampler(sample_every_n=sample_every_n, step="step_30")
        pool = _ParallelWriter(backend=split_backend, max_workers=workers) if workers > 1 else None
        if pool is not None:
            logging.info(f"Parallel entity writes: {workers} workers")

        if resume:
            # Resume path: skip already-done files and persist (lineage part,
            # done-marker) pairs every `every` files (draining PUTs first), so a
            # kill loses at most one un-flushed batch. The manifest is rebuilt at
            # the end from every done-marked part (this run's + prior runs').
            ckpt = _ResumeCheckpoint(
                split_backend=split_backend, run_id=run_id, tag="seq", every=every)
            try:
                for rel in iter_mirror_rel_paths(backend=raw_backend,
                                                 shard_count=shard_count,
                                                 shard_index=shard_index,
                                                 only_hosts=only_hosts):
                    if rel in done_rels:
                        continue
                    n = SplitOrchestrator._split_one_file(
                        rel=rel, raw_backend=raw_backend, split_backend=split_backend,
                        writer=ckpt.writer, sampler=sampler, pool=pool)
                    if n > 0:
                        stats["files_split"] += 1
                        stats["entities_written"] += n
                    else:
                        stats["skipped_files"] += 1
                    ckpt.mark_done(rel)
                    if ckpt.batch_full():
                        ckpt.flush(pool=pool)
                ckpt.flush(pool=pool, final=True)
                if pool is not None:
                    pool.close()
            except BaseException:
                if pool is not None:
                    pool.shutdown()
                ckpt.abort()
                raise
            # Rebuild the manifest from every done-marked lineage part so it lists
            # ALL durable entities, not just the ones this run (re)processed.
            _merge_lineage_parts(
                split_backend=split_backend, lineage_rel_path=lineage_rel_path)
            sampler.flush()
            logging.info(f"\nStep 30 complete (resume): {dict(stats)}")
            return stats

        # Spill lineage rows to a temp file on local/ephemeral disk instead of an
        # in-memory buffer: a mega-host expands to millions of rows, and a multi-GB
        # in-RAM StringIO (tripled at getvalue()+encode()) OOM-killed the container.
        # The finished file is stream-uploaded ONCE at the end (bounded RAM,
        # last-write-wins), preserving the A1 single-writer manifest semantics.
        lineage_tmp = tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", newline="",
            prefix="data_lineage.", suffix=".csv", delete=False)
        writer = csv.DictWriter(lineage_tmp, fieldnames=SplitOrchestrator.CSV_COLUMNS)
        writer.writeheader()

        try:
            for rel in iter_mirror_rel_paths(backend=raw_backend,
                                             shard_count=shard_count,
                                             shard_index=shard_index,
                                             only_hosts=only_hosts):
                n = SplitOrchestrator._split_one_file(
                    rel=rel, raw_backend=raw_backend, split_backend=split_backend,
                    writer=writer, sampler=sampler, pool=pool)
                if n > 0:
                    stats["files_split"] += 1
                    stats["entities_written"] += n
                else:
                    stats["skipped_files"] += 1

            # Drain all outstanding PUTs BEFORE writing the manifest, so the lineage
            # report only lists entities whose objects are durably persisted.
            if pool is not None:
                pool.close()
            # Flush the spilled CSV to disk and stream it up in one bounded-RAM
            # transfer (upload_fileobj / chunked copy) -- no full-payload copy in
            # memory, so entity count no longer sets an OOM ceiling.
            lineage_tmp.flush()
            lineage_tmp.close()
            with open(lineage_tmp.name, "rb") as fh:
                split_backend.write_fileobj(rel_path=lineage_rel_path, fileobj=fh)
        finally:
            if pool is not None:
                pool.shutdown()
            try:
                lineage_tmp.close()
            except Exception:
                pass
            try:
                os.unlink(lineage_tmp.name)
            except OSError:
                pass

        sampler.flush()
        logging.info(f"\nStep 30 complete: {dict(stats)}")
        return stats

    @staticmethod
    def _run_parallel(*, raw_root, raw_backend, split_backend,
                      split_backend_config, lineage_rel_path, sample_every_n,
                      shard_count, shard_index, only_hosts, file_workers,
                      put_workers, stats, resume=False, run_id=None, every=200,
                      done_rels=None) -> dict:
        """Split the (sharded/host-filtered) raw files across `file_workers` child
        processes, then merge their headerless lineage shards into the single
        manifest and stream it up. Preserves every invariant of the sequential
        path: disjoint uuid5 keys, PUTs drained before a row is emitted, the
        stream-uploaded single-writer manifest, and identical stats.

        With resume on: files already recorded done by a prior run are skipped,
        each worker persists (lineage part, done-marker) pairs as it goes (so a
        kill loses at most one un-flushed batch per worker), and the manifest is
        rebuilt from every done-marked lineage part at the end -- including parts
        left by earlier runs -- instead of from the returned tmp shards."""
        if split_backend_config is None:
            raise ValueError(
                "parallel split (SPLIT_FILE_WORKERS>1) requires split_backend_config")

        rels = list(iter_mirror_rel_paths(
            backend=raw_backend, shard_count=shard_count, shard_index=shard_index,
            only_hosts=only_hosts))
        if resume and done_rels:
            before = len(rels)
            rels = [r for r in rels if r not in done_rels]
            logging.info(
                f"Parallel file split: {before} raw files"
                f" ({before - len(rels)} already done -> skipped, {len(rels)} to do)")
        else:
            logging.info(f"Parallel file split: {len(rels)} raw files")

        # Round-robin into disjoint groups: mega-host files are similar-sized, so
        # this balances CPU across processes better than contiguous slicing.
        groups = [[] for _ in range(file_workers)]
        for i, rel in enumerate(rels):
            groups[i % file_workers].append(rel)
        payloads = []
        for i, g in enumerate(groups):
            if not g:
                continue
            p = {
                "rels": g,
                "raw_root": raw_root,
                "split_config": split_backend_config,
                "sample_every_n": sample_every_n,
                "put_workers": put_workers,
            }
            if resume:
                # tag namespaces THIS run's per-worker parts; run_id namespaces
                # the run, so concurrent workers never collide on a part name.
                p["resume"] = {"run_id": run_id, "tag": f"w{i}", "every": every}
            payloads.append(p)

        worker_tmps = []
        try:
            with ProcessPoolExecutor(max_workers=file_workers) as ex:
                for result in ex.map(_split_file_group_worker, payloads):
                    if result["tmp_path"] is not None:
                        worker_tmps.append(result["tmp_path"])
                    stats["files_split"] += result["stats"]["files_split"]
                    stats["entities_written"] += result["stats"]["entities_written"]
                    stats["skipped_files"] += result["stats"]["skipped_files"]

            if resume:
                # Rebuild the manifest from every done-marked lineage part (this
                # run's + prior runs'), so it lists ALL durable entities, not just
                # the ones this run happened to (re)process.
                _merge_lineage_parts(
                    split_backend=split_backend, lineage_rel_path=lineage_rel_path)
                logging.info(f"\nStep 30 complete (parallel, resume): {dict(stats)}")
                return stats

            # Merge the per-worker shards into one manifest: header once, then each
            # worker's headerless rows appended (chunked copy, worker file unlinked
            # right after) so peak disk stays ~= final size + one worker shard.
            merged = tempfile.NamedTemporaryFile(
                mode="w", encoding="utf-8", newline="",
                prefix="data_lineage.merged.", suffix=".csv", delete=False)
            try:
                csv.DictWriter(
                    merged, fieldnames=SplitOrchestrator.CSV_COLUMNS).writeheader()
                merged.flush()
                merged.close()
                with open(merged.name, "ab") as dst:
                    while worker_tmps:
                        tp = worker_tmps.pop(0)
                        with open(tp, "rb") as src:
                            shutil.copyfileobj(src, dst, length=1024 * 1024)
                        try:
                            os.unlink(tp)
                        except OSError:
                            pass
                with open(merged.name, "rb") as fh:
                    split_backend.write_fileobj(rel_path=lineage_rel_path, fileobj=fh)
            finally:
                try:
                    merged.close()
                except Exception:
                    pass
                try:
                    os.unlink(merged.name)
                except OSError:
                    pass
        finally:
            for tp in worker_tmps:
                try:
                    os.unlink(tp)
                except OSError:
                    pass

        logging.info(f"\nStep 30 complete (parallel): {dict(stats)}")
        return stats

    @staticmethod
    def _write_entity(*, prov: dict, wrapper: dict, source_host: str, fmt: str,
                      type_component: str, split_backend, writer, sampler,
                      classification: str, pool=None) -> None:
        # C2: source_host and type_component (resourceType) are derived from a
        # possibly-hostile bundle; sanitize each to a single safe segment so a
        # value like resourceType="../../../tmp/evil" cannot escape the split root.
        # (fmt is a constant; uuid5 is a generated UUID -- both already safe.)
        rel_path = (f"{safe_path_segment(source_host)}/{fmt}/"
                    f"{safe_path_segment(type_component)}/{prov['uuid5']}.json")
        # Stable, human-diffable output; this is the DERIVED layer, not the raw
        # mirror, so pretty-printing here does not violate raw byte-preservation.
        body = json.dumps(wrapper, indent=2, ensure_ascii=False).encode("utf-8")
        # The PUT is the bottleneck: hand it to the pool when parallel, else write
        # synchronously. The manifest row + sampler stay on the caller's thread.
        if pool is not None:
            pool.submit(rel_path=rel_path, data=body)
        else:
            split_backend.write(rel_path=rel_path, data=body)
        row = dict(prov)
        row["split_path"] = rel_path
        writer.writerow(row)
        sampler.observe(data=body, classification=classification, source=rel_path)

    @staticmethod
    def _split_fhir(*, obj, source_url, bundle_source_file, retrieved_at,
                    split_backend, writer, sampler, pool=None) -> int:
        resources = _extract_fhir_resources(obj)
        written = 0
        for index, resource in enumerate(resources):
            if not isinstance(resource, dict):
                continue
            resource_type = resource.get("resourceType") or "Unknown"
            resource_id = resource.get("id") or str(index)
            npi = extract_npi_from_fhir(resource=resource)
            prov = build_provenance(
                source_url=source_url, bundle_source_file=bundle_source_file,
                fmt=FHIR_FORMAT, resource=resource, resource_type=resource_type,
                resource_id=resource_id, npi=npi, retrieved_at=retrieved_at)
            SplitOrchestrator._write_entity(
                prov=prov, wrapper={"provenance": prov, "resource": resource},
                source_host=prov["source_host"], fmt=FHIR_FORMAT,
                type_component=resource_type, split_backend=split_backend,
                writer=writer, sampler=sampler, classification=FHIR_FORMAT,
                pool=pool)
            written += 1
        return written

    @staticmethod
    def _split_mrjson(*, obj, source_url, bundle_source_file, retrieved_at,
                      split_backend, writer, sampler, pool=None) -> int:
        entries = _extract_mrjson_entries(obj)
        written = 0
        for index, entry in enumerate(entries):
            if not isinstance(entry, dict):
                continue
            resource_id = str(index)
            npi = entry.get("npi")
            prov = build_provenance(
                source_url=source_url, bundle_source_file=bundle_source_file,
                fmt=MRJSON_FORMAT, resource=entry, resource_type="entry",
                resource_id=resource_id, npi=npi, retrieved_at=retrieved_at)
            SplitOrchestrator._write_entity(
                prov=prov, wrapper={"provenance": prov, "entry": entry},
                source_host=prov["source_host"], fmt=MRJSON_FORMAT,
                type_component="entry", split_backend=split_backend,
                writer=writer, sampler=sampler, classification=MRJSON_FORMAT,
                pool=pool)
            written += 1
        return written

    @staticmethod
    def _split_ndjson(*, data, source_url, bundle_source_file, retrieved_at,
                      split_backend, writer, sampler, pool=None) -> int:
        """Split newline-delimited JSON: one JSON value per line. Each line may be
        a bare FHIR Plan-Net resource, a FHIR Bundle (expanded to its entries), or
        an MRJSON entry. Lines are iterated lazily off the in-memory bytes so a
        large $export shard is never re-materialized as one parsed object.

        Id-less FHIR resources get a LINE-SCOPED fallback id (`L{lineno}.{ridx}`)
        instead of a per-call index: uuid5 is keyed on
        source_url + resource_type + resource_id, so a plain per-line index would
        collapse every id-less resource across lines onto one uuid5. The lineno
        keeps them distinct while staying deterministic across re-runs (the raw
        bytes -- hence the line numbering -- never change)."""
        written = 0
        for lineno, raw_line in enumerate(io.BytesIO(data)):
            line = raw_line.strip()
            if not line:
                continue
            try:
                doc = json.loads(line)
            except (json.JSONDecodeError, ValueError):
                continue  # a stray non-JSON line: skip the line, not the file

            # An MRJSON entry line -> the machine-readable-json layer.
            if _mrjson_entry(doc):
                npi = doc.get("npi")
                prov = build_provenance(
                    source_url=source_url, bundle_source_file=bundle_source_file,
                    fmt=MRJSON_FORMAT, resource=doc, resource_type="entry",
                    resource_id=f"L{lineno}", npi=npi, retrieved_at=retrieved_at)
                SplitOrchestrator._write_entity(
                    prov=prov, wrapper={"provenance": prov, "entry": doc},
                    source_host=prov["source_host"], fmt=MRJSON_FORMAT,
                    type_component="entry", split_backend=split_backend,
                    writer=writer, sampler=sampler, classification=MRJSON_FORMAT,
                    pool=pool)
                written += 1
                continue

            # Otherwise a FHIR resource or Bundle line -> the fhir-plannet layer.
            for ridx, resource in enumerate(_extract_fhir_resources(doc)):
                if not isinstance(resource, dict):
                    continue
                resource_type = resource.get("resourceType") or "Unknown"
                resource_id = resource.get("id") or f"L{lineno}.{ridx}"
                npi = extract_npi_from_fhir(resource=resource)
                prov = build_provenance(
                    source_url=source_url, bundle_source_file=bundle_source_file,
                    fmt=FHIR_FORMAT, resource=resource, resource_type=resource_type,
                    resource_id=resource_id, npi=npi, retrieved_at=retrieved_at)
                SplitOrchestrator._write_entity(
                    prov=prov, wrapper={"provenance": prov, "resource": resource},
                    source_host=prov["source_host"], fmt=FHIR_FORMAT,
                    type_component=resource_type, split_backend=split_backend,
                    writer=writer, sampler=sampler, classification=FHIR_FORMAT,
                    pool=pool)
                written += 1
        return written


def main():
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(description="Split the raw payer mirror into per-entity files")
    parser.add_argument("raw_root", help="Root of the Step-10 raw mirror (read-only)")
    parser.add_argument("split_root",
                        help="Root/prefix for the split layer (local dir or S3 prefix)")
    args = parser.parse_args()

    load_dotenv()
    # A single config dict builds the parent's backend AND is handed to each child
    # process (which cannot inherit the parent's boto3 client) so the parallel path
    # reconstructs an identical split backend per worker.
    split_backend_config = {
        "kind": os.getenv("SPLIT_BACKEND", "local"),
        "root": args.split_root,
        "bucket": os.getenv("SPLIT_S3_BUCKET"),
        "prefix": os.getenv("SPLIT_S3_PREFIX", ""),
    }
    split_backend = make_backend(**split_backend_config)
    lineage_rel_path = os.getenv("DATA_LINEAGE_CSV", "data_lineage.csv")
    try:
        sample_every_n = int(os.getenv("VALIDATION_SAMPLE_EVERY_N", "500"))
    except ValueError:
        sample_every_n = 500

    try:
        SplitOrchestrator.run(
            raw_root=args.raw_root,
            split_backend=split_backend,
            lineage_rel_path=lineage_rel_path,
            sample_every_n=sample_every_n,
            split_backend_config=split_backend_config,
        )
    except Exception as e:
        logging.error(f"step_30_split.py Error: Fatal error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
