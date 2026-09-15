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
import sys
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv

from mirror_paths import reconstruct_url_from_path, iter_mirror_files
from storage import make_backend, safe_path_segment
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


def _iso_mtime(*, filepath: Path) -> str:
    """The raw file's mtime as an ISO-8601 UTC timestamp (retrieved_at)."""
    ts = Path(filepath).stat().st_mtime
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()


class SplitOrchestrator:
    """Splits the raw mirror and writes the single-writer data_lineage.csv."""

    CSV_COLUMNS = ["uuid5", "source_url", "source_host", "bundle_source_file",
                   "format", "resource_type", "resource_id", "npi", "npi_valid",
                   "retrieved_at", "split_at", "sha256", "split_path"]

    @staticmethod
    def run(*, raw_root: str, split_backend, lineage_rel_path: str,
            sample_every_n: int) -> dict:
        logging.info("=" * 70)
        logging.info("FHIR Payer Slurp - Step 30: split into provenance-stamped files")
        logging.info(f"Raw mirror (read-only): {raw_root}")
        logging.info(f"Lineage report: {lineage_rel_path}")
        logging.info("=" * 70)

        stats = {"files_split": 0, "entities_written": 0, "skipped_files": 0}
        sampler = ValidationSampler(sample_every_n=sample_every_n, step="step_30")

        # A1: idempotent lineage manifest. Step 30 is the single writer of
        # data_lineage.csv, so BUFFER every row and write() ONCE (truncate-and-
        # rewrite via last-write-wins). Split file bytes are already stable
        # (path/uuid5/sha256 deterministic), so a re-run reproduces the SAME
        # manifest instead of appending duplicate rows / duplicate uuid5s.
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=SplitOrchestrator.CSV_COLUMNS)
        writer.writeheader()

        for filepath in iter_mirror_files(raw_root=raw_root):
            data = filepath.read_bytes()
            info = _analyze(data=data)
            classification = info["classification"]
            if classification not in (FHIR_FORMAT, MRJSON_FORMAT, NDJSON_FORMAT):
                stats["skipped_files"] += 1
                continue

            source_url = reconstruct_url_from_path(filepath=filepath, raw_root=raw_root)
            bundle_source_file = str(Path(filepath).relative_to(raw_root))
            retrieved_at = _iso_mtime(filepath=filepath)

            if classification == NDJSON_FORMAT:
                # NDJSON holds >1 document, so a whole-file json.loads would fail;
                # split it line-by-line instead of materializing one big object.
                n = SplitOrchestrator._split_ndjson(
                    data=data, source_url=source_url,
                    bundle_source_file=bundle_source_file,
                    retrieved_at=retrieved_at, split_backend=split_backend,
                    writer=writer, sampler=sampler)
            else:
                try:
                    obj = json.loads(data)
                except (json.JSONDecodeError, ValueError):
                    stats["skipped_files"] += 1
                    continue

                if classification == FHIR_FORMAT:
                    n = SplitOrchestrator._split_fhir(
                        obj=obj, source_url=source_url,
                        bundle_source_file=bundle_source_file,
                        retrieved_at=retrieved_at, split_backend=split_backend,
                        writer=writer, sampler=sampler)
                else:
                    n = SplitOrchestrator._split_mrjson(
                        obj=obj, source_url=source_url,
                        bundle_source_file=bundle_source_file,
                        retrieved_at=retrieved_at, split_backend=split_backend,
                        writer=writer, sampler=sampler)

            if n > 0:
                stats["files_split"] += 1
                stats["entities_written"] += n
            else:
                stats["skipped_files"] += 1

        split_backend.write(rel_path=lineage_rel_path,
                            data=buf.getvalue().encode("utf-8"))
        sampler.flush()
        logging.info(f"\nStep 30 complete: {dict(stats)}")
        return stats

    @staticmethod
    def _write_entity(*, prov: dict, wrapper: dict, source_host: str, fmt: str,
                      type_component: str, split_backend, writer, sampler,
                      classification: str) -> None:
        # C2: source_host and type_component (resourceType) are derived from a
        # possibly-hostile bundle; sanitize each to a single safe segment so a
        # value like resourceType="../../../tmp/evil" cannot escape the split root.
        # (fmt is a constant; uuid5 is a generated UUID -- both already safe.)
        rel_path = (f"{safe_path_segment(source_host)}/{fmt}/"
                    f"{safe_path_segment(type_component)}/{prov['uuid5']}.json")
        # Stable, human-diffable output; this is the DERIVED layer, not the raw
        # mirror, so pretty-printing here does not violate raw byte-preservation.
        body = json.dumps(wrapper, indent=2, ensure_ascii=False).encode("utf-8")
        split_backend.write(rel_path=rel_path, data=body)
        row = dict(prov)
        row["split_path"] = rel_path
        writer.writerow(row)
        sampler.observe(data=body, classification=classification, source=rel_path)

    @staticmethod
    def _split_fhir(*, obj, source_url, bundle_source_file, retrieved_at,
                    split_backend, writer, sampler) -> int:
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
                writer=writer, sampler=sampler, classification=FHIR_FORMAT)
            written += 1
        return written

    @staticmethod
    def _split_mrjson(*, obj, source_url, bundle_source_file, retrieved_at,
                      split_backend, writer, sampler) -> int:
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
                writer=writer, sampler=sampler, classification=MRJSON_FORMAT)
            written += 1
        return written

    @staticmethod
    def _split_ndjson(*, data, source_url, bundle_source_file, retrieved_at,
                      split_backend, writer, sampler) -> int:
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
                    writer=writer, sampler=sampler, classification=MRJSON_FORMAT)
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
                    writer=writer, sampler=sampler, classification=FHIR_FORMAT)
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
    split_backend = make_backend(
        kind=os.getenv("SPLIT_BACKEND", "local"),
        root=args.split_root,
        bucket=os.getenv("SPLIT_S3_BUCKET"),
        prefix=os.getenv("SPLIT_S3_PREFIX", ""),
    )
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
        )
    except Exception as e:
        logging.error(f"step_30_split.py Error: Fatal error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
