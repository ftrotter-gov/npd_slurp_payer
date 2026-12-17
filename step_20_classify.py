#!/usr/bin/env python3
"""
FHIR Payer Slurp - Step 20: classify every file in the raw mirror.

Reads the Step-10 raw mirror (read-only; the mirror is never modified) and labels
each file as one of five classes, emitting a single-writer `classification.csv`:

  fhir-plannet          a FHIR Plan-Net resource, or a Bundle of them
  fhir-ndjson           newline-delimited JSON carrying FHIR Plan-Net content
                        (the shape a FHIR Bulk Data `$export` produces)
  machine-readable-json the CY2027 machine-readable directory format
                        (entries shaped {npi, type in {Individual,Facility}, plans[]})
  index                 a document that is primarily a list of URLs
  other                 anything else (incl. non-JSON referenced files)

The pure `classify()` function is isolated so Step 30 can reuse it to route
FHIR-vs-MRJSON splitting without re-implementing the rules.
"""

import argparse
import csv
import io
import json
import logging
import os
import sys
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from dotenv import load_dotenv

from mirror_paths import (
    reconstruct_url_from_rel, iter_mirror_rel_paths,
    shard_config_from_env, sharded_report_rel_path,
)
from storage import make_backend, make_raw_backend
from sampler import ValidationSampler

# The 7 Da Vinci PDex Plan-Net resource types. A file whose resourceType is one of
# these -- or a Bundle whose entries include one -- is a FHIR Plan-Net document.
PLAN_NET_TYPES = frozenset({
    "InsurancePlan",
    "Location",
    "Organization",
    "OrganizationAffiliation",
    "Practitioner",
    "PractitionerRole",
    "HealthcareService",
})

# A file that is newline-delimited JSON (one JSON value per line) carrying FHIR
# Plan-Net content -- the shape FHIR Bulk Data `$export` produces. A whole-file
# json.loads() cannot parse it (it holds >1 document), so it is detected in
# _analyze's decode-failure branch rather than the structured path.
NDJSON_FORMAT = "fhir-ndjson"


def _is_url_like(s: str) -> bool:
    """Permissive URL test matching Step 10's extractor: absolute http(s), a
    `/rooted` path, or a bare `a/b` relative path."""
    if not isinstance(s, str):
        return False
    s = s.strip()
    if s.startswith(("http://", "https://")):
        return True
    if s.startswith("/"):
        return True
    return "/" in s and "://" not in s


def _mrjson_entry(e) -> bool:
    """An MRJSON provider/facility entry: has npi, a type of Individual/Facility,
    and a plans array (per the CY2027 machine-readable spec)."""
    return (isinstance(e, dict)
            and "npi" in e
            and e.get("type") in ("Individual", "Facility")
            and "plans" in e)


# N3: a stored page can now be attacker-influenced FHIR content on the live path.
# Bound the walk depth so a deeply-nested document cannot exhaust the native
# recursion stack while collecting string leaves.
_MAX_JSON_DEPTH = 200


def _collect_strings(obj, out: list, _depth: int = 0) -> None:
    """Collect every string leaf value in a JSON structure, up to a bounded depth
    (deeper branches are ignored rather than risking a RecursionError)."""
    if _depth > _MAX_JSON_DEPTH:
        return
    if isinstance(obj, dict):
        for v in obj.values():
            _collect_strings(v, out, _depth + 1)
    elif isinstance(obj, list):
        for v in obj:
            _collect_strings(v, out, _depth + 1)
    elif isinstance(obj, str):
        out.append(obj)


def _looks_like_mrjson(obj) -> bool:
    if isinstance(obj, list):
        return any(_mrjson_entry(e) for e in obj)
    if isinstance(obj, dict):
        if _mrjson_entry(obj):
            return True
        for v in obj.values():
            if isinstance(v, list) and any(_mrjson_entry(e) for e in v):
                return True
    return False


def _looks_like_index(obj) -> bool:
    """Primarily a URL list: at least two URL-like leaves, and URLs are at least
    half of all string leaves."""
    strings = []
    _collect_strings(obj, strings)
    if not strings:
        return False
    url_like = sum(1 for s in strings if _is_url_like(s))
    return url_like >= 2 and url_like >= 0.5 * len(strings)


# NDJSON detection bound: only the head of a file is inspected to decide the
# class, so a multi-GB $export shard is classified without materializing every
# line. A genuine NDJSON stream shows its shape in the first few records.
_NDJSON_SNIFF_BYTES = 1 << 20  # 1 MiB
# A single JSON document (compact OR pretty-printed across many lines) is NOT
# NDJSON -- it already parsed via json.loads() and never reaches the sniffer.
# Require >=2 line-delimited records so we only ever fire on true multi-doc input.
_NDJSON_MIN_LINES = 2


def _ndjson_line_is_fhir(obj) -> bool:
    """True if one parsed NDJSON line is a Plan-Net resource or a FHIR Bundle."""
    if not isinstance(obj, dict):
        return False
    return obj.get("resourceType") in PLAN_NET_TYPES or obj.get("resourceType") == "Bundle"


def _analyze_ndjson(*, data: bytes):
    """Detect newline-delimited JSON carrying FHIR Plan-Net content (the shape a
    FHIR Bulk Data `$export` produces). Only the head of the file is inspected.
    Returns an _analyze()-shaped dict when the input is FHIR NDJSON, else None
    (so the caller falls through to 'other').

    Conservative by design: every non-blank line in the sniffed head must be a
    standalone JSON value (a single non-JSON line means this is not clean NDJSON),
    and at least one must be a Plan-Net resource or Bundle."""
    head = data[:_NDJSON_SNIFF_BYTES]
    text = head.decode("utf-8", errors="ignore")
    lines = text.split("\n")
    # If the head was truncated at the sniff boundary, the final line may be a
    # partial record; drop it so a cut-off JSON value is never mis-parsed.
    if len(head) == _NDJSON_SNIFF_BYTES and len(lines) > 1:
        lines = lines[:-1]

    parsed = 0
    fhir_hits = 0
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except (json.JSONDecodeError, ValueError):
            return None  # a non-JSON line -> not clean NDJSON
        parsed += 1
        if _ndjson_line_is_fhir(obj):
            fhir_hits += 1

    if parsed < _NDJSON_MIN_LINES or fhir_hits < 1:
        return None
    # num_entries: approximate record count over the whole file (cheap newline
    # count; the head-only sniff cannot see records past the 1 MiB boundary).
    num_entries = data.count(b"\n") + (0 if data.endswith(b"\n") else 1)
    return {"classification": NDJSON_FORMAT, "resource_type": "",
            "num_entries": num_entries}


def _analyze(*, data: bytes) -> dict:
    """Return {classification, resource_type, num_entries} for the given bytes."""
    try:
        obj = json.loads(data)
    except (json.JSONDecodeError, ValueError, RecursionError, MemoryError):
        # N3: a hostile/oversize-nested stored page can raise more than a decode
        # error; classify it as "other" rather than letting it crash Step 20.
        # A whole-file json.loads ALSO fails on legitimate newline-delimited JSON
        # ($export output holds >1 document), so sniff for that shape first.
        ndjson = _analyze_ndjson(data=data)
        if ndjson is not None:
            return ndjson
        return {"classification": "other", "resource_type": "", "num_entries": 0}

    resource_type = ""
    num_entries = 0

    if isinstance(obj, dict):
        resource_type = obj.get("resourceType", "") or ""
        # A single Plan-Net resource.
        if resource_type in PLAN_NET_TYPES:
            return {"classification": "fhir-plannet",
                    "resource_type": resource_type, "num_entries": 1}
        # A Bundle -- FHIR Plan-Net iff any entry is a Plan-Net resource.
        if resource_type == "Bundle":
            entries = obj.get("entry", []) or []
            num_entries = len(entries)
            entry_types = {
                (e.get("resource") or {}).get("resourceType")
                for e in entries if isinstance(e, dict)
            }
            if entry_types & PLAN_NET_TYPES:
                return {"classification": "fhir-plannet",
                        "resource_type": "Bundle", "num_entries": num_entries}

    if _looks_like_mrjson(obj):
        if isinstance(obj, list):
            num_entries = sum(1 for e in obj if _mrjson_entry(e))
        elif isinstance(obj, dict):
            if _mrjson_entry(obj):
                num_entries = 1
            else:
                for v in obj.values():
                    if isinstance(v, list):
                        num_entries += sum(1 for e in v if _mrjson_entry(e))
        return {"classification": "machine-readable-json",
                "resource_type": resource_type, "num_entries": num_entries}

    if _looks_like_index(obj):
        return {"classification": "index",
                "resource_type": resource_type, "num_entries": num_entries}

    return {"classification": "other",
            "resource_type": resource_type, "num_entries": num_entries}


def classify(*, data: bytes = None, path=None) -> str:
    """
    Classify a single file's contents. Provide either `data` (bytes) or `path`.
    Returns one of: 'fhir-plannet', 'fhir-ndjson', 'machine-readable-json',
    'index', 'other'.
    """
    if data is None:
        if path is None:
            raise ValueError("classify() requires either data or path")
        data = Path(path).read_bytes()
    return _analyze(data=data)["classification"]


class ClassifyOrchestrator:
    """Scans the raw mirror and writes the single-writer classification.csv."""

    CSV_COLUMNS = ["raw_path", "source_url", "classification",
                   "resource_type", "num_entries", "num_bytes"]

    @staticmethod
    def _read_workers() -> int:
        """Thread count for parallel raw-file read+classify, from
        CLASSIFY_READ_WORKERS (default 1 = the serial loop, unchanged)."""
        try:
            n = int(os.getenv("CLASSIFY_READ_WORKERS", "1"))
        except ValueError:
            return 1
        return n if n >= 1 else 1

    @staticmethod
    def run(*, raw_root: str, split_backend, report_rel_path: str,
            sample_every_n: int) -> dict:
        logging.info("=" * 70)
        logging.info("FHIR Payer Slurp - Step 20: classify raw mirror")
        logging.info(f"Raw mirror: {raw_root}")
        logging.info(f"Report: {report_rel_path}")
        logging.info("=" * 70)

        # A1: the manifest is idempotent. This step is the single writer of
        # classification.csv, so we BUFFER all rows and write() ONCE via the
        # backend's last-write-wins put (truncate-and-rewrite). A re-run over the
        # same raw mirror therefore REPLACES the CSV rather than appending
        # duplicate rows -- matching the README "resumable, idempotent" claim.
        counts = {"fhir-plannet": 0, "fhir-ndjson": 0,
                  "machine-readable-json": 0, "index": 0, "other": 0}
        sampler = ValidationSampler(sample_every_n=sample_every_n, step="step_20")

        # Read the raw mirror through a backend so an S3 raw layer (RAW_BACKEND=s3)
        # is consumed exactly like a local one; raw_root is the local root / no-op
        # under s3. Steps never branch on backend kind (config alone).
        raw_backend = make_raw_backend(root=raw_root)

        # Optional host-sharding for a parallel array job: each shard classifies a
        # disjoint set of hosts and writes a per-shard report under _shards/ (a
        # later merge concatenates them into the canonical classification.csv).
        shard_count, shard_index = shard_config_from_env()
        if shard_count is not None:
            report_rel_path = sharded_report_rel_path(
                report_rel_path=report_rel_path, shard_index=shard_index)
            logging.info(f"Shard {shard_index}/{shard_count} -> report {report_rel_path}")

        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=ClassifyOrchestrator.CSV_COLUMNS)
        writer.writeheader()

        # The per-file S3 GET is the cost here (classify() itself is cheap), so the
        # read+_analyze is I/O-bound -> a thread pool overlaps GETs. The CSV writer,
        # counts and sampler stay on THIS thread (single-writer manifest, no locks);
        # workers only produce (rel, data, info). CLASSIFY_READ_WORKERS default 1 =
        # the original serial loop (byte-identical output, unchanged sampler cadence).
        def _emit(rel: str, data, info: dict) -> None:
            classification = info["classification"]
            counts[classification] = counts.get(classification, 0) + 1
            source_url = reconstruct_url_from_rel(rel_path=rel)
            writer.writerow({
                "raw_path": rel,
                "source_url": source_url,
                "classification": classification,
                "resource_type": info["resource_type"],
                "num_entries": info["num_entries"],
                "num_bytes": len(data),
            })
            sampler.observe(data=data, classification=classification, source=rel)

        def _read_and_analyze(rel: str):
            data = raw_backend.read(rel_path=rel)
            if data is None:
                return rel, None, None  # raced deletion; nothing to classify
            return rel, data, _analyze(data=data)

        rels = iter_mirror_rel_paths(backend=raw_backend,
                                     shard_count=shard_count,
                                     shard_index=shard_index)
        read_workers = ClassifyOrchestrator._read_workers()
        if read_workers <= 1:
            for rel in rels:
                _rel, data, info = _read_and_analyze(rel)
                if data is None:
                    continue
                _emit(_rel, data, info)
        else:
            # Bounded in-flight window: overlap up to `read_workers*8` GETs while
            # emitting results in submission order, so peak memory stays O(window)
            # instead of materializing every file body at once.
            max_inflight = read_workers * 8
            with ThreadPoolExecutor(max_workers=read_workers) as ex:
                inflight = deque()

                def _drain_one() -> None:
                    _rel, data, info = inflight.popleft().result()
                    if data is not None:
                        _emit(_rel, data, info)

                for rel in rels:
                    if len(inflight) >= max_inflight:
                        _drain_one()
                    inflight.append(ex.submit(_read_and_analyze, rel))
                while inflight:
                    _drain_one()

        split_backend.write(rel_path=report_rel_path,
                            data=buf.getvalue().encode("utf-8"))
        sampler.flush()
        logging.info(f"\nStep 20 complete: {dict(counts)}")
        return counts


def main():
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(description="Classify the raw payer mirror")
    parser.add_argument("raw_root", help="Root of the Step-10 raw mirror")
    parser.add_argument("split_root",
                        help="Root/prefix for the split+report layer (local dir or S3 prefix)")
    args = parser.parse_args()

    load_dotenv()
    split_backend = make_backend(
        kind=os.getenv("SPLIT_BACKEND", "local"),
        root=args.split_root,
        bucket=os.getenv("SPLIT_S3_BUCKET"),
        prefix=os.getenv("SPLIT_S3_PREFIX", ""),
    )
    report_rel_path = os.getenv("CLASSIFICATION_CSV", "classification.csv")
    try:
        sample_every_n = int(os.getenv("VALIDATION_SAMPLE_EVERY_N", "500"))
    except ValueError:
        sample_every_n = 500

    try:
        ClassifyOrchestrator.run(
            raw_root=args.raw_root,
            split_backend=split_backend,
            report_rel_path=report_rel_path,
            sample_every_n=sample_every_n,
        )
    except Exception as e:
        logging.error(f"step_20_classify.py Error: Fatal error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
