#!/usr/bin/env python3
"""Rebuild the comprehensive Step-10 seed (`payer_url_list.csv`) from upstream.

The seed that drives Step 10 is a UNION of three sources, all keyed by Contract
ID and all published by the Federated Payer Identifier project (ftrotter-gov):

  1. tools/seed_medicare_advantage/source_data/payer_url_list.csv
        the CMS MPF "Provider Directory URL" per MA contract (FHIR *or*
        machine-readable), as submitted.
  2. tools/seed_medicare_advantage/source_data/payer_fhir_api_url.csv
        a SEPARATE dedicated "FHIR Provider Directory API URL" per contract —
        frequently populated even when (1) is only a machine-readable index, so
        it adds real FHIR endpoints the MPF column doesn't carry.
  3. curated_overrides.csv (in this repo)
        hand-corrected, verified-working endpoints: broken/index-only upstream
        URLs replaced with the resolvable FHIR base/metadata endpoint, and
        multi-endpoint payers (e.g. Aetna) expanded to their explicit
        resource-type endpoints in a single space-separated cell.

MERGE SEMANTICS (curations win, upstream fills the gaps, nothing is lost):
  * Every curated row with a non-empty URL is emitted VERBATIM. A multi-URL cell
    is preserved as ONE row on purpose: Step 10 routes a FHIR row with several
    space-separated URLs as that source's explicit resource endpoints (never
    exploded into separate "sources"), so splitting it would break harvesting.
  * Every individual upstream URL (from (1) and (2)) that is not already present
    inside a curated row is added as its own row.
  * De-duplicated at the URL level; blank-URL contract rows are dropped (there is
    nothing to harvest). `payer_by_ma_contract.csv` (roster metadata, no URLs) is
    intentionally not a URL source.

Output columns match what Step 10 requires exactly:
  Contract Year, Contract ID, URL, Response Format
plus a sidecar `payer_url_list.provenance.csv` recording, per URL, which
source(s) contributed it — so the lineage of the comprehensive list is auditable.

Upstream is fetched from GitHub raw by default; pass --source-dir <dir> to merge
from an already-synced local copy of source_data (e.g. the safe-github-data-copier
landing) for an offline/air-gapped rebuild. Public payer data only; no PII/PHI.
"""
import argparse
import csv
import os
import re
import sys
import urllib.request
from collections import OrderedDict
from urllib.parse import urlsplit

HERE = os.path.dirname(os.path.abspath(__file__))
RAW_BASE = ("https://raw.githubusercontent.com/ftrotter-gov/"
            "FederatedPayerIdentifier/main/tools/seed_medicare_advantage/source_data")
UPSTREAM_FILES = {
    "mpf": "payer_url_list.csv",           # col: MPF Provider Directory URL (+ Response Format)
    "fhir_api": "payer_fhir_api_url.csv",  # col: FHIR Provider Directory API URL
}
DEFAULT_YEAR = "2027"


def _read_csv_text(text):
    return list(csv.DictReader(text.splitlines()))


def _load_upstream(source_dir):
    """Return {kind: [rows]} for the two upstream URL files."""
    out = {}
    for kind, fname in UPSTREAM_FILES.items():
        if source_dir:
            with open(os.path.join(source_dir, fname), encoding="utf-8") as f:
                out[kind] = list(csv.DictReader(f))
        else:
            url = f"{RAW_BASE}/{fname}"
            req = urllib.request.Request(url, headers={"User-Agent": "CMS-NPD-seed-refresh"})
            with urllib.request.urlopen(req, timeout=30) as r:  # noqa: S310 (https, pinned host)
                out[kind] = _read_csv_text(r.read().decode("utf-8"))
    return out


def _urls_in_cell(cell):
    """Individual http(s) URLs packed in one cell (space/whitespace separated)."""
    return [u for u in re.split(r"\s+", (cell or "").strip()) if u.lower().startswith("http")]


def build(curated_path, source_dir):
    # 1) curated rows first — verbatim, multi-URL cells preserved.
    with open(curated_path, encoding="utf-8") as f:
        curated = list(csv.DictReader(f))
    url_col = "URL" if (curated and "URL" in curated[0]) else "URL"

    out_rows = []            # final seed rows (dicts)
    prov = OrderedDict()     # url -> set(sources)
    covered = set()          # every individual URL already represented

    for r in curated:
        cell = (r.get(url_col) or "").strip()
        urls = _urls_in_cell(cell)
        if not urls:
            continue          # drop blank-URL contract rows (nothing to harvest)
        out_rows.append({
            "Contract Year": (r.get("Contract Year") or DEFAULT_YEAR).strip(),
            "Contract ID": (r.get("Contract ID") or "").strip(),
            "URL": cell,
            "Response Format": (r.get("Response Format") or "").strip(),
        })
        for u in urls:
            covered.add(u)
            prov.setdefault(u, set()).add("curated")

    # 2) upstream URLs not already covered by a curated row.
    up = _load_upstream(source_dir)
    for r in up.get("mpf", []):
        cid = (r.get("Contract ID") or "").strip()
        yr = (r.get("Contract Year") or DEFAULT_YEAR).strip()
        fmt = (r.get("Response Format") or "").strip()
        for u in _urls_in_cell(r.get("MPF Provider Directory URL")):
            prov.setdefault(u, set()).add("mpf")
            if u in covered:
                continue
            covered.add(u)
            out_rows.append({"Contract Year": yr, "Contract ID": cid,
                             "URL": u, "Response Format": fmt})
    for r in up.get("fhir_api", []):
        cid = (r.get("Contract ID") or "").strip()
        yr = (r.get("Contract Year") or DEFAULT_YEAR).strip()
        for u in _urls_in_cell(r.get("FHIR Provider Directory API URL")):
            prov.setdefault(u, set()).add("fhir_api")
            if u in covered:
                continue
            covered.add(u)
            # a dedicated FHIR API base always routes through the Plan-Net harvester
            out_rows.append({"Contract Year": yr, "Contract ID": cid,
                             "URL": u, "Response Format": "FHIR JSON"})

    return out_rows, prov


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--curated", default=os.path.join(HERE, "curated_overrides.csv"),
                    help="curated overrides CSV (default: curated_overrides.csv)")
    ap.add_argument("--source-dir", default=None,
                    help="merge from a local synced copy of source_data instead of GitHub")
    ap.add_argument("--out", default=os.path.join(HERE, "payer_url_list.csv"),
                    help="output seed path (default: payer_url_list.csv)")
    args = ap.parse_args()

    rows, prov = build(args.curated, args.source_dir)

    with open(args.out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["Contract Year", "Contract ID", "URL", "Response Format"])
        w.writeheader()
        w.writerows(rows)

    prov_path = os.path.splitext(args.out)[0] + ".provenance.csv"
    with open(prov_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["URL", "host", "sources"])
        for u, srcs in prov.items():
            w.writerow([u, urlsplit(u).netloc, "+".join(sorted(srcs))])

    hosts = {urlsplit(r["URL"].split()[0]).netloc for r in rows}
    total_urls = len(prov)
    curated_only = sum(1 for s in prov.values() if s == {"curated"})
    print(f"seed rows written : {len(rows)}  -> {args.out}", file=sys.stderr)
    print(f"distinct URLs      : {total_urls}  ({curated_only} curated-only)", file=sys.stderr)
    print(f"distinct hosts     : {len(hosts)}", file=sys.stderr)
    print(f"provenance sidecar : {prov_path}", file=sys.stderr)


if __name__ == "__main__":
    main()
