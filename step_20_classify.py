#!/usr/bin/env python3
"""
FHIR Payer Slurp - Step 20: classify every file in the raw mirror.

Reads the Step-10 raw mirror (read-only; the mirror is never modified) and labels
each file as one of four classes, emitting a single-writer `classification.csv`:

  fhir-plannet          a FHIR Plan-Net resource, or a Bundle of them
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
from pathlib import Path

from dotenv import load_dotenv

from mirror_paths import reconstruct_url_from_path, iter_mirror_files
from storage import make_backend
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


def _analyze(*, data: bytes) -> dict:
    """Return {classification, resource_type, num_entries} for the given bytes."""
    try:
        obj = json.loads(data)
    except (json.JSONDecodeError, ValueError, RecursionError, MemoryError):
        # N3: a hostile/oversize-nested stored page can raise more than a decode
        # error; classify it as "other" rather than letting it crash Step 20.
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
    Returns one of: 'fhir-plannet', 'machine-readable-json', 'index', 'other'.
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
        counts = {"fhir-plannet": 0, "machine-readable-json": 0,
                  "index": 0, "other": 0}
        sampler = ValidationSampler(sample_every_n=sample_every_n, step="step_20")

        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=ClassifyOrchestrator.CSV_COLUMNS)
        writer.writeheader()

        for filepath in iter_mirror_files(raw_root=raw_root):
            data = filepath.read_bytes()
            info = _analyze(data=data)
            classification = info["classification"]
            counts[classification] = counts.get(classification, 0) + 1
            rel = str(Path(filepath).relative_to(raw_root))
            source_url = reconstruct_url_from_path(filepath=filepath, raw_root=raw_root)
            writer.writerow({
                "raw_path": rel,
                "source_url": source_url,
                "classification": classification,
                "resource_type": info["resource_type"],
                "num_entries": info["num_entries"],
                "num_bytes": len(data),
            })
            sampler.observe(data=data, classification=classification,
                            source=rel)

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
