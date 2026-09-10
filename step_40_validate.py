#!/usr/bin/env python3
"""
FHIR Payer Slurp - Step 40: ADVISORY validation of the split layer (GX / inlaw).

  ┌─ Step-30 split tree ─┐   read_json_auto    ┌─ DuckDB views ─┐   inlaw suite
  │ <host>/<fmt>/<type>/ │ ─────────────────▶  │ v_mrjson       │ ─────────────▶
  │        <uuid5>.json  │                     │ v_fhir[_<T>]   │  per-test PASS
  └──────────────────────┘   + Python hash     │ v_provenance   │  /FAIL lines +
                             (t_integrity)      │ t_integrity    │  GX Data Docs
                                                └────────────────┘

ADVISORY / REPORT-ONLY (PO decision D2)
---------------------------------------
This step is NOT a blocking gate. It exits 1 when >=1 inlaw test fails, but that is
purely a STATUS SIGNAL for a human / CI dashboard -- NO downstream step and NO push
consumes this exit code, and Steps 10/20/30 neither call Step 40 nor depend on it.
Its job is to SURFACE data-quality issues (and render the expectations as GX Data
Docs the PO can read), not to halt the pipeline.

Python-version guard (AC23): Great Expectations + inlaw support Python 3.10-3.13
only; this step refuses to run on 3.14+ with a clear message BEFORE importing any
GX code, rather than crashing inside a third-party import.
"""

import argparse
import glob as _glob
import json
import logging
import os
import re
import sys
from pathlib import Path

# --- AC23: version guard FIRST, before any GX/inlaw import can blow up. --------
from pyversion_guard import require_supported_python, UnsupportedPythonError

FHIR_FORMAT = "fhir-plannet"
MRJSON_FORMAT = "machine-readable-json"


def _iter_split_files(*, split_root: str, fmt: str = None):
    """Absolute paths of split entity JSON files (optionally one format only).
    Split tree is <root>/<host>/<format>/<type>/<uuid5>.json; report CSVs at the
    root and the _validation/ working dir are naturally excluded."""
    root = Path(split_root).resolve()
    fmt_glob = fmt if fmt else "*"
    return [Path(p) for p in _glob.glob(str(root / "*" / fmt_glob / "**" / "*.json"),
                                        recursive=True)]


def _sanitize(name: str) -> str:
    """A DuckDB-identifier-safe suffix for per-type view names."""
    return re.sub(r"\W+", "_", name)


def build_views(*, con, split_root: str) -> set:
    """Create the DuckDB views + the t_integrity table from the split tree.
    Returns the set of relation names that actually exist (so absent formats are
    simply skipped, and inlaw tests for them SKIP rather than error)."""
    from provenance import sha256_of  # local import: keeps guard the first thing

    abs_root = Path(split_root).resolve()
    available = set()

    fhir_files = _iter_split_files(split_root=split_root, fmt=FHIR_FORMAT)
    mrjson_files = _iter_split_files(split_root=split_root, fmt=MRJSON_FORMAT)
    all_files = _iter_split_files(split_root=split_root)

    if fhir_files:
        fhir_glob = str(abs_root / "*" / FHIR_FORMAT / "**" / "*.json")
        con.execute(
            f"CREATE VIEW v_fhir AS SELECT * FROM "
            f"read_json_auto('{fhir_glob}', union_by_name=true, filename=true)")
        available.add("v_fhir")
        # One view per KNOWN FHIR resource type present (v_fhir_<ResourceType>).
        # H1: resource['resourceType'] is an attacker-controlled VALUE from a
        # hostile bundle. Restrict it to the Plan-Net allowlist so a payload like
        # "x' UNION SELECT read_text('go.py') --" can never reach the SQL text
        # (it simply isn't one of the 7 types -> no view). The quote-escape is a
        # belt-and-suspenders backstop on the allow-listed value.
        from step_20_classify import PLAN_NET_TYPES  # lazy: after the version guard
        allow = set(PLAN_NET_TYPES)
        types = con.execute(
            "SELECT DISTINCT resource['resourceType'] AS rt FROM v_fhir "
            "WHERE resource['resourceType'] IS NOT NULL").fetchall()
        for (rtype,) in types:
            if rtype not in allow:
                continue
            vname = f"v_fhir_{_sanitize(rtype)}"
            safe_rtype = str(rtype).replace("'", "''")
            con.execute(
                f"CREATE VIEW {vname} AS SELECT * FROM v_fhir "
                f"WHERE resource['resourceType'] = '{safe_rtype}'")
            available.add(vname)

    if mrjson_files:
        mrjson_glob = str(abs_root / "*" / MRJSON_FORMAT / "**" / "*.json")
        con.execute(
            f"CREATE VIEW v_mrjson AS SELECT * FROM "
            f"read_json_auto('{mrjson_glob}', union_by_name=true, filename=true)")
        available.add("v_mrjson")

    if all_files:
        all_glob = str(abs_root / "*" / "*" / "**" / "*.json")
        con.execute(
            f"CREATE VIEW v_provenance AS SELECT provenance.* FROM "
            f"read_json_auto('{all_glob}', union_by_name=true)")
        available.add("v_provenance")

        # t_integrity: recompute the canonical-JSON sha256 in Python (the SAME
        # code path that produced provenance.sha256) so a tampered stored hash is
        # provably caught. DuckDB cannot reproduce Python's canonical JSON.
        con.execute(
            "CREATE TABLE t_integrity ("
            "uuid5 VARCHAR, source_url VARCHAR, resource_type VARCHAR, "
            "sha256_stored VARCHAR, sha256_recomputed VARCHAR, sha256_match BOOLEAN)")
        rows = []
        for f in all_files:
            try:
                obj = json.loads(f.read_text(encoding="utf-8"))
            except (json.JSONDecodeError, ValueError):
                continue
            prov = obj.get("provenance") or {}
            payload = obj.get("resource")
            if payload is None:
                payload = obj.get("entry")
            if payload is None:
                continue
            recomputed = sha256_of(obj=payload)
            stored = prov.get("sha256")
            rows.append((prov.get("uuid5"), prov.get("source_url"),
                         prov.get("resource_type"), stored, recomputed,
                         stored == recomputed))
        if rows:
            con.executemany("INSERT INTO t_integrity VALUES (?,?,?,?,?,?)", rows)
        available.add("t_integrity")

    return available


def run_inlaw_suite(*, engine, inlaw_dir: str, config: dict):
    """Discover inlaw_tests/*.py and run them. Returns (ok: bool, summary: dict).

    We pass an EXPLICIT inlaw_files list (glob of the directory) rather than
    inlaw_dir=, because inlaw 0.1.0's directory-discovery searches its OWN module
    namespace after importing and finds nothing -- the file-list path uses
    get_classes_from_file and works reliably.
    """
    from inlaw_compat import InLaw, InlawError

    files = sorted(
        p for p in _glob.glob(str(Path(inlaw_dir) / "*.py"))
        if not os.path.basename(p).startswith("_"))
    if not files:
        logging.warning("step_40: no inlaw test files found in %s", inlaw_dir)
        return True, {"passed": 0, "failed": 0, "errors": 0, "total": 0}

    try:
        summary = InLaw.run_all(engine=engine, inlaw_files=files, config=config,
                                ignore_skip_test=True)
        return True, summary
    except InlawError as exc:
        # A FAIL raises InlawError; run_all already printed per-test FAIL lines.
        logging.info("step_40: inlaw reported failures (advisory): %s",
                     str(exc).splitlines()[0])
        return False, {"failed": ">=1", "error": str(exc)}


def build_data_docs(*, engine, docs_dir: str, available: set):
    """Render GX Data Docs HTML for this run so the expectations are viewable.
    Returns the index.html path, or None if data docs could not be built."""
    try:
        import great_expectations as gx
        import pandas as pd
        from sqlalchemy import text

        Path(docs_dir).mkdir(parents=True, exist_ok=True)
        ctx = gx.get_context(project_root_dir=docs_dir)

        # Provenance is present whenever any split entity exists -- use it as the
        # Data-Docs batch (uniform 12-field schema across both formats).
        if "v_provenance" not in available:
            logging.info("step_40: no v_provenance -> skipping Data Docs")
            return None
        with engine.connect() as conn:
            df = pd.read_sql_query(text("SELECT * FROM v_provenance"), conn)

        ds = ctx.sources.add_or_update_pandas("payer_slurp")
        asset = ds.add_dataframe_asset("provenance")
        batch_request = asset.build_batch_request(dataframe=df)
        ctx.add_or_update_expectation_suite("payer_provenance_suite")
        validator = ctx.get_validator(
            batch_request=batch_request,
            expectation_suite_name="payer_provenance_suite")

        validator.expect_column_values_to_not_be_null("source_url")
        validator.expect_column_values_to_not_be_null("retrieved_at")
        validator.expect_column_values_to_not_be_null("sha256")
        validator.expect_column_values_to_not_be_null("uuid5")
        validator.expect_column_values_to_be_unique("uuid5")
        validator.expect_column_values_to_be_in_set(
            "format", [FHIR_FORMAT, MRJSON_FORMAT])
        validator.save_expectation_suite(discard_failed_expectations=False)

        checkpoint = ctx.add_or_update_checkpoint(
            name="payer_provenance_checkpoint", validator=validator)
        checkpoint.run()
        ctx.build_data_docs()

        urls = ctx.get_docs_sites_urls()
        if urls:
            site_url = urls[0].get("site_url", "")
            return site_url.replace("file://", "")
        return None
    except Exception as exc:  # data docs are a nice-to-have; never fail the step
        logging.warning("step_40: could not build GX Data Docs: %s", exc)
        return None


def run(*, split_root: str, db_path: str, docs_dir: str, inlaw_dir: str) -> int:
    """Build views, run the advisory suite, render Data Docs. Returns an ADVISORY
    exit code (0 all-pass, 1 status-signal on failure) -- never a blocking gate."""
    import duckdb
    from sqlalchemy import create_engine

    # Quiet GX's info-level chatter (datasource loading, ephemeral-context notes);
    # inlaw's own PASS/FAIL summary still prints to stdout.
    logging.getLogger("great_expectations").setLevel(logging.WARNING)

    logging.info("=" * 70)
    logging.info("FHIR Payer Slurp - Step 40: ADVISORY validation (GX / inlaw)")
    logging.info(f"Split layer (read-only): {split_root}")
    logging.info(f"DuckDB: {db_path}")
    logging.info("NOTE: report-only -- exit 1 is a STATUS SIGNAL, not a gate.")
    logging.info("=" * 70)

    # Fresh database each run (views/tables are derived + cheap to rebuild).
    db = Path(db_path)
    db.parent.mkdir(parents=True, exist_ok=True)
    if db.exists():
        db.unlink()

    con = duckdb.connect(str(db))
    try:
        available = build_views(con=con, split_root=split_root)
        logging.info(f"step_40: views available: {sorted(available)}")
    finally:
        con.close()  # release the file before the SQLAlchemy engine opens it

    if not available:
        logging.warning("step_40: split layer is empty -- nothing to validate.")
        return 0

    engine = create_engine(f"duckdb:///{db}")
    config = {"available_views": available}
    ok, summary = run_inlaw_suite(engine=engine, inlaw_dir=inlaw_dir, config=config)

    docs_path = build_data_docs(engine=engine, docs_dir=docs_dir, available=available)
    if docs_path:
        logging.info(f"step_40: GX Data Docs written -> {docs_path}")
    engine.dispose()

    if ok:
        logging.info("step_40: all advisory checks PASSED (exit 0).")
        return 0
    logging.info("step_40: advisory checks reported FAILURES (exit 1, status only "
                 "-- nothing downstream is gated on this).")
    return 1


def main():
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(
        description="Advisory GX/inlaw validation of the split layer (report-only)")
    parser.add_argument("split_root", help="Root of the Step-30 split layer (read-only)")
    args = parser.parse_args()

    # AC23: refuse cleanly on an unsupported interpreter before importing GX.
    try:
        require_supported_python()
    except UnsupportedPythonError as exc:
        logging.error(f"step_40_validate.py Error: {exc}")
        sys.exit(1)

    from dotenv import load_dotenv
    load_dotenv()

    default_work = str(Path(args.split_root) / "_validation")
    db_path = os.getenv("VALIDATION_DUCKDB",
                        str(Path(default_work) / "payer_slurp.duckdb"))
    docs_dir = os.getenv("GX_DATA_DOCS_DIR", str(Path(default_work) / "gx_data_docs"))
    inlaw_dir = os.getenv("INLAW_TESTS_DIR", "inlaw_tests")

    try:
        exit_code = run(split_root=args.split_root, db_path=db_path,
                        docs_dir=docs_dir, inlaw_dir=inlaw_dir)
    except Exception as exc:
        # Advisory step: an infrastructure error is logged but must not masquerade
        # as a data-quality gate; surface it as exit 1 (status) with context.
        logging.error(f"step_40_validate.py Error: {exc}")
        sys.exit(1)
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
