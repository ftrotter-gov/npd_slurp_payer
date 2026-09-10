# NPD Payer Slurp

Second generation project for the National Provider/Payer Directory to download and process public payer data.

## Overview

This project harvests public payer directory data (FHIR Plan-Net and the CY2027 machine-readable JSON format), mirrors it locally, and splits it into provenance-stamped per-entity files. It runs as a numbered pipeline driven by `go.py`:

- **Step 10 — download**: mirror index files + referenced resources from a CSV of starting URLs into a raw filesystem mirror.
- **Step 20 — classify**: label every mirrored file (`fhir-plannet`, `machine-readable-json`, `index`, `other`) into a single-writer `classification.csv`.
- **Step 30 — split**: split each FHIR Bundle / MRJSON file into one provenance-stamped file per entity, and write a single-writer `data_lineage.csv`.
- **Step 40 — validate**: **advisory** Great Expectations / inlaw validation over the split layer — loads it into a local DuckDB, runs the `inlaw_tests/` suite, and renders GX Data Docs. Report-only: it exits `1` on a failed check as a *status signal*, but nothing downstream is gated on it (see **Validation** below).

The pipeline is resumable, idempotent, and preserves the raw mirror byte-for-byte (the split layer is the only derived output).

## Setup

### Prerequisites

- **Python 3.10–3.13.** The core steps (10/20/30) run on any modern Python, but the validation datapath (Step 40 and the Step 20/30 sampler's GX calls) requires **3.10–3.13**: Great Expectations and inlaw do not support 3.14+. `go.py 40` refuses to run on an unsupported interpreter with a clear message.

### Installation

```bash
# Create a supported venv (3.14 is NOT supported for validation):
python3.12 -m venv .venv
. .venv/bin/activate

# Install dependencies
pip install -r requirements.txt

# Configure environment
cp example.env .env
# Edit .env to customize settings if needed
```

## Usage

Run any step through the pipeline runner (arguments are sourced from `.env`):

```bash
python go.py 10   # download raw mirror
python go.py 20   # classify -> classification.csv
python go.py 30   # split    -> per-entity files + data_lineage.csv
python go.py 40   # validate (advisory GX/inlaw; exit 1 = status signal only)
```

Each step can also be run directly:

```bash
python step_10_download.py <csv_file> <raw_output_dir>
python step_20_classify.py <raw_output_dir> <split_output_dir>
python step_30_split.py    <raw_output_dir> <split_output_dir>
python step_40_validate.py <split_output_dir>
```

## Configuration

Configuration is managed through `.env` (see `example.env` for the fully documented list). Key variables:

- **STARTING_URLS_CSV** — CSV of starting URLs (default `payer_url_list.csv`).
- **OUTPUT_DIRECTORY** — raw mirror root (default `payer_raw_data_cache`; gitignored).
- **SPLIT_OUTPUT_DIRECTORY** — split-layer root (default `payer_split_data`; belongs in the separate cache repo, not this one).
- **DOWNLOAD_FRESHNESS_DAYS** — skip files younger than this (default `1`).
- **Hardened-transport knobs** — `MAX_DOWNLOAD_BYTES`, `MAX_REDIRECTS`, `PER_HOST_DELAY_SECONDS`, `FETCH_TOTAL_DEADLINE_SECONDS`, `FETCH_CONNECT_TIMEOUT_SECONDS`, `FETCH_READ_TIMEOUT_SECONDS`, `FETCH_MAX_RETRIES`.
- **Storage backends** — `RAW_BACKEND` / `SPLIT_BACKEND` = `local` | `s3` (see below).
- **VALIDATION_SAMPLE_EVERY_N** — sampler cadence (default `500`).
- **Step 40 (advisory validation)** — `VALIDATION_DUCKDB` (DuckDB file, default `<split>/_validation/payer_slurp.duckdb`), `GX_DATA_DOCS_DIR` (Data Docs output, default `<split>/_validation/gx_data_docs`), `INLAW_TESTS_DIR` (default `inlaw_tests`).

## Hardened transport (Step 10)

Downloads go through `hardened_fetch_payer.py`, a self-contained SSRF-safe HTTPS fetcher (not `requests`). Per fetch it:

- is **https + :443 only** and resolves-then-pins the target IP, refusing any host that resolves to a loopback / private / link-local / CGNAT / mapped-v6 / NAT64 / 6to4 address (anti-SSRF, anti-DNS-rebinding);
- **follows redirects** as a bounded chain, re-validating scheme + resolved IP on **every hop** (a 302 cannot smuggle the crawler onto an internal host);
- **streams to a `.part` tempfile** under a mid-stream byte ceiling (`MAX_DOWNLOAD_BYTES`), then atomically `os.replace`s into the mirror (no partial-as-complete, no OOM);
- uses the default verifying TLS context (never `verify=False`), separate connect/read timeouts plus an absolute wall-clock deadline (slowloris defense), an identifying `CMS-NPD` User-Agent, and retry-with-backoff on transient failures only.

`http://` URLs are upgraded to `https://`; any other scheme is refused (logged, run continues). A per-host politeness gate spaces requests to the same origin.

## Storage backends

The raw and split layers are configured independently and can each be a local directory or a versioned S3 bucket (`RAW_BACKEND` / `SPLIT_BACKEND`), with no code change (`storage.py`). The same `rel_path` + bytes are written whichever backend is selected. **S3 wiring is deferred**: the S3 backend is exercised only against `moto` in the tests — do not point it at a real bucket until a live run is authorized.

## Split layer & provenance

Each split file is an **inline-wrapper** object (not a sidecar):

- FHIR: `{"provenance": {...}, "resource": {...}}` — one per Bundle `entry[].resource`
- MRJSON: `{"provenance": {...}, "entry": {...}}` — one per array entry

written to `<split_root>/<source_host>/<format>/<ResourceType|entry>/<uuid5>.json`. The `uuid5` (fixed namespace over `source_url#resource_type/resource_id`) makes re-runs idempotent — the same entity always lands at the same path. Provenance carries `sha256` of the canonical resource JSON and an offline-validated `npi_valid` (Luhn check-digit, `npi_check.py`; no NPPES lookup).

## Validation

Validation is **advisory** everywhere — report-only, and nothing in the pipeline (no step, no push) is ever gated on it. It has two layers:

**In-flight sampler (Steps 20/30).** `sampler.py` runs a small FIXED Great Expectations subset — `npi` is 10 digits, `type` ∈ {Individual, Facility}, `maPlanId` matches `^[A-Z]\d{4}-\d{3}-\d{3}$` — over the current batch every `VALIDATION_SAMPLE_EVERY_N` observed items, emitting one line per trigger:

```
[GX sample] step=step_30 host=pay.example.org n=500 npi_10digit=498/500 type_valid=500/500 maPlanId=500/500
```

`<pass>/<applicable>` counts only records where the field is present. The sampler never raises and never halts the crawl.

**Step 40 (full suite).** `step_40_validate.py` loads the Step-30 split layer into a local DuckDB (`read_json_auto` views: `v_mrjson`, `v_fhir` + `v_fhir_<ResourceType>`, `v_provenance`, plus a Python-computed `t_integrity` for canonical-hash checks), then runs the `inlaw_tests/` suite (MRJSON shape, FHIR Plan-Net shape + per-payer 7-type coverage, and cross-cutting provenance integrity — non-null core fields, `uuid5` uniqueness, `sha256` matches the recomputed canonical hash). It renders **GX Data Docs** HTML and logs the path. It exits `1` when a check fails, but that is a **status signal only** — no downstream step consumes it.

**Tooling pin (inlaw + legacy GX 0.18).** Step 40 uses the [`inlaw`](https://pypi.org/project/inlaw/) wrapper (`InLaw` subclasses: a `title` + a static `run(engine, config)` returning `True` or an error string). inlaw `0.1.0` calls the Great Expectations **0.18** fluent API (`context.sources.pandas_default`), which GX 1.x renamed — so `great_expectations` is **pinned to `0.18.22`** (and `numpy<2`) and must not be bumped to 1.x without replacing inlaw. inlaw `0.1.0` also has a packaging wart (its modules import as `src.inlaw` / `src.dbtable`, not `inlaw`) and a buggy directory-discovery path; both are isolated — imports go through `inlaw_compat.py`, and Step 40 discovers tests via an explicit file glob rather than inlaw's directory scan.

## Testing

```bash
.venv/bin/python -m pytest tests/ -q
```

The suite covers the SSRF guard, the redirect/streaming/byte-cap/retry transport paths (via an injected fake transport — no live egress), classification, provenance/NPI, the split layer (including raw-mirror immutability and uuid5 idempotency), both storage backends (S3 via `moto`), the Step-10 transport-swap seams, `go.py` dispatch, and the Python-version guard. Phase-2 validation is covered too: the Step-40 advisory suite end-to-end (all-pass → exit 0; a malformed NPI, a duplicate `uuid5`, a tampered `sha256`, and incomplete FHIR-type coverage each → exit 1), the in-flight sampler (summary line on cadence, counts catching bad values, firing during real Steps 20/30), the `inlaw_compat` shim, and the version guard aborting Step 40 on 3.14.

## Output structure

```
payer_raw_data_cache/          # raw mirror (gitignored)
    example.org/
        data/bundle.json
        index.json

payer_split_data/              # split layer (separate cache repo)
    classification.csv
    data_lineage.csv
    example.org/
        fhir-plannet/
            Practitioner/<uuid5>.json
            Organization/<uuid5>.json
        machine-readable-json/
            entry/<uuid5>.json
```

Domain names become top-level directories; raw URL paths are preserved exactly; URLs ending in `/` are saved as `index.json`.

## Architecture

- **go.py** — pipeline runner; maps a step number to its script + `.env`-sourced args.
- **step_10_download.py** — two-phase crawler (index files, then referenced resources) over the hardened transport.
- **hardened_fetch_payer.py** — the SSRF-safe streaming HTTPS fetcher.
- **step_20_classify.py** — classifier + isolated `classify()` reused by Step 30.
- **step_30_split.py** — Bundle/MRJSON splitter into provenance-stamped files.
- **provenance.py / npi_check.py** — provenance block + offline NPI validation.
- **storage.py** — local/S3 storage backends.
- **sampler.py** — intermittent advisory validation (in-flight GX subset, Steps 20/30).
- **step_40_validate.py** — advisory GX/inlaw validation of the split layer (DuckDB views + inlaw suite + GX Data Docs).
- **inlaw_tests/** — the InLaw suite (MRJSON, FHIR Plan-Net, cross-cutting provenance integrity).
- **inlaw_compat.py** — single import shim isolating inlaw's `src.*` packaging wart + the GX-0.18 pin rationale.
- **mirror_paths.py** — raw-mirror path ↔ URL helpers shared by Steps 20/30.
- **pyversion_guard.py** — Python-version guard for the validation datapath.
