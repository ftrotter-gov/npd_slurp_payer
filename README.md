# NPD Payer Slurp

Second generation project for the National Provider/Payer Directory to download and process public payer data.

## Overview

This project harvests public payer directory data (FHIR Plan-Net and the CY2027 machine-readable JSON format), mirrors it locally, and splits it into provenance-stamped per-entity files. It runs as a numbered pipeline driven by `go.py`:

- **Step 10 — download**: route each CSV row by its `Response Format` column, then either mirror index files + referenced resources (doc-crawl) or run the FHIR Plan-Net harvester, into a raw filesystem mirror (see **Step 10 routing** below).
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

## Seed list (`payer_url_list.csv`) — provenance & refresh

The Step-10 seed is a **comprehensive union**, rebuilt by `refresh_seed.py`, of three
upstream files published by the Federated Payer Identifier project
([`ftrotter-gov/FederatedPayerIdentifier`](https://github.com/ftrotter-gov/FederatedPayerIdentifier),
`tools/seed_medicare_advantage/source_data/`) plus this repo's curated overrides:

| Source | Contributes |
|---|---|
| `payer_url_list.csv` (upstream) | CMS MPF "Provider Directory URL" per MA contract (FHIR or machine-readable) |
| `payer_fhir_api_url.csv` (upstream) | a **separate** dedicated FHIR API base per contract — often present even when the MPF URL is only a machine-readable index |
| `curated_overrides.csv` (this repo) | hand-verified working endpoints: broken/index-only upstream URLs replaced with resolvable FHIR base/`metadata` endpoints; multi-endpoint payers expanded to explicit resource endpoints in one space-separated cell |

**Merge semantics:** curated rows are emitted verbatim (a multi-URL FHIR cell is kept
as one row — Step 10 routes it as that source's explicit resource endpoints, never
exploded); every upstream URL not already covered by a curated row is then added;
de-duplicated at the URL level; blank-URL contract rows are dropped. Per-URL lineage
is written to `payer_url_list.provenance.csv`.

```bash
python refresh_seed.py                     # rebuild from upstream (GitHub) + curated_overrides.csv
python refresh_seed.py --source-dir <dir>  # merge from an already-synced copy of source_data (offline)
```

The same upstream `source_data/` files are mirrored to Palantir/Foundry out-of-band by
the `safe-github-data-copier` (source id `fpi-ma-seed-source-data`), so the raw upstream
and this derived seed stay in lockstep. Public payer directory data only — no PII/PHI.

## Configuration

Configuration is managed through `.env` (see `example.env` for the fully documented list). Key variables:

- **STARTING_URLS_CSV** — CSV of starting URLs (default `payer_url_list.csv`). An optional `Response Format` column routes each row (see **Step 10 routing**); absent, every row takes the doc-crawl path.
- **OUTPUT_DIRECTORY** — raw mirror root (default `payer_raw_data_cache`; gitignored).
- **SPLIT_OUTPUT_DIRECTORY** — split-layer root (default `payer_split_data`; belongs in the separate cache repo, not this one).
- **DOWNLOAD_FRESHNESS_DAYS** — skip files younger than this (default `1`).
- **Hardened-transport knobs** — `MAX_DOWNLOAD_BYTES`, `MAX_REDIRECTS`, `PER_HOST_DELAY_SECONDS`, `FETCH_TOTAL_DEADLINE_SECONDS`, `FETCH_CONNECT_TIMEOUT_SECONDS`, `FETCH_READ_TIMEOUT_SECONDS`, `FETCH_MAX_RETRIES`.
- **FHIR harvest knobs** — `MAX_FHIR_PAGES_PER_RESOURCE` (per-endpoint pagination cap, default `200`), `FHIR_SAME_HOST_PAGINATION` (restrict `next`-links + the resolved-final-URL host-pin to the endpoint's host, default `true`), `FHIR_METADATA_SUFFIX` (segment appended to a bare base for the probe URL, default `metadata`), `MAX_FHIR_PAGE_BYTES` (per-body ceiling for the harvester's own smaller-capped fetcher, default 64 MiB), `MAX_FHIR_SOURCE_BYTES` (per-source cumulative byte budget, default 2 GiB).
- **FHIR scalability knobs** — `FHIR_PAGE_COUNT` (`_count` page-size hint seeded into each endpoint's INITIAL query only — a server-provided `next` cursor is followed unchanged and an operator's own `_count` is never overridden; `<=0` disables seeding, default `1000`), `FHIR_RESUME` (resume an interrupted harvest from the per-source checkpoint sidecar instead of restarting page 1, default `true`), `FHIR_CHECKPOINT_EVERY_PAGES` (how often, in stored pages, the checkpoint is flushed; `<=0` = flush only when each resource finishes, default `25`).
- **Storage backends** — `RAW_BACKEND` / `SPLIT_BACKEND` = `local` | `s3` (see below).
- **VALIDATION_SAMPLE_EVERY_N** — sampler cadence (default `500`).
- **Step 40 (advisory validation)** — `VALIDATION_DUCKDB` (DuckDB file, default `<split>/_validation/payer_slurp.duckdb`), `GX_DATA_DOCS_DIR` (Data Docs output, default `<split>/_validation/gx_data_docs`), `INLAW_TESTS_DIR` (default `inlaw_tests`).
- **Parallelism (all default `1` = the original serial paths; opt-in so tests + the canary stay byte-identical)** — each step scales inside a **single** Batch job (no array job needed), picking the right pool for its bottleneck (**CPU-bound → processes, I/O-bound → threads**):
  - `HARVEST_HOST_WORKERS` (Step 10) — distinct hosts harvested concurrently (threads; network-I/O-bound). Per-host politeness is preserved: one host → one worker, `PER_HOST_DELAY_SECONDS` still spaces same-origin requests. `8`–`16` for the 867-URL / 286-host seed.
  - `CLASSIFY_READ_WORKERS` (Step 20) — parallel raw-file read+classify (threads; per-file GET is the cost). The single-writer `classification.csv` stays on the main thread.
  - `SPLIT_FILE_WORKERS` / `SPLIT_WRITE_WORKERS` (Step 30) — per-entity parse+hash (processes; CPU-bound) and the bounded per-entity PUT pool (threads; also sizes the S3 client pool).
  - `VALIDATION_MODE` = `sample` (default) | `full`, `VALIDATION_SAMPLE_PER_LEAF` (default `600`), `VALIDATION_HYDRATE_WORKERS` (threads), `VALIDATION_HASH_WORKERS` (processes) — Step 40 scale controls (see **Validation**).

## Hardened transport (Step 10)

Downloads go through `hardened_fetch_payer.py`, a self-contained SSRF-safe HTTPS fetcher (not `requests`). Per fetch it:

- is **https + :443 only** and resolves-then-pins the target IP, refusing any host that resolves to a loopback / private / link-local / CGNAT / mapped-v6 / NAT64 / 6to4 address (anti-SSRF, anti-DNS-rebinding);
- **follows redirects** as a bounded chain, re-validating scheme + resolved IP on **every hop** (a 302 cannot smuggle the crawler onto an internal host);
- **streams to a `.part` tempfile** under a mid-stream byte ceiling (`MAX_DOWNLOAD_BYTES`), then atomically `os.replace`s into the mirror (no partial-as-complete, no OOM);
- uses the default verifying TLS context (never `verify=False`), separate connect/read timeouts plus an absolute wall-clock deadline (slowloris defense), an identifying `CMS-NPD` User-Agent, and retry-with-backoff on transient failures only.

`http://` URLs are upgraded to `https://`; any other scheme is refused (logged, run continues). A per-host politeness gate spaces requests to the same origin.

## Step 10 routing (doc-crawl vs. FHIR harvest)

Step 10 reads an optional **`Response Format`** column and routes each row (PHASE 0) before any fetch:

- **`Machine-readable JSON`, blank, or any value naming an *index*** → the **doc-crawl** path: the original two-phase crawler (index files, then referenced URLs), **byte-for-byte unchanged**. It never appends `/metadata` and never queries FHIR endpoints.
- **`FHIR JSON`** → the **FHIR Plan-Net harvester**. Every fetch still goes through the same hardened transport.

**The FHIR harvester** (`FhirHarvester`):

1. **Derive the base + probe URL.** A bare base `…/api` probes `…/api/metadata`; a URL already ending in `/metadata` is probed as-is; a trailing Plan-Net **type** segment (`…/R4/Practitioner`) is stripped to the base and `/metadata` re-appended; a row that enumerates several endpoint URLs treats them as **explicit, authoritative** endpoints; a concrete document URL (`…/index.json`) is probed as-is. A **non-`:443`** base is flagged and skipped (the `:443`-only guard is never relaxed).
2. **Probe `{base}/metadata`** and content-sniff the result. A `CapabilityStatement` → step 3. A `searchset`/`collection` `Bundle` → stored and paginated as a `Bundle` page set. A concrete document that is neither → **handed back to the doc-crawl**. A non-JSON / non-CapabilityStatement / 4xx / 401·403 probe → flagged, skipped, **zero resource GETs**.
3. **Discriminate (STRICT).** The row proceeds **only** if the CapabilityStatement cites the Da Vinci PDex Plan-Net IG **or** advertises the full Plan-Net search set (`InsurancePlan, Practitioner, PractitionerRole, Location, Organization`). Any patient-access **clinical** type (`Patient, Observation, ExplanationOfBenefit, Coverage, Condition, MedicationRequest`) **or** an auth-mandating (`OAuth`/`SMART`) security stanza is a **negative override that wins** — the server is flagged as *not a public Plan-Net directory* and skipped with zero resource GETs. (The real Humana canary metadata is correctly rejected on this rule.)
4. **Enumerate** the endpoints to query: the row's explicit endpoints when given, else advertised(`search`) ∩ Plan-Net types — never a GET for an unadvertised type.
5. **Paginate safely.** Each endpoint's INITIAL query is seeded with a `_count` page-size hint (`FHIR_PAGE_COUNT`, default 1000) so a server returns large pages instead of its tiny default — cutting round-trips over a full directory. The seed is applied **only** to that first query at the single pagination chokepoint (the Bundle-probe path included); a server-provided `Bundle.link[relation=next]` is followed **byte-for-byte** (never re-seeded), and an operator's own `_count` is never overridden. If a server rejects the seeded initial query with a permanent 4xx (some hosts 400 on `?_count=`), that first query is retried **once, un-seeded**, then continues on the server's own `next` cursors — automatic, no knob. Following goes through the hardened fetcher (re-validated per hop), is **same-host** by default (an off-host or private-IP `next` is refused), and is bounded by a per-resource page cap and a seen-URL cycle guard. Each page is written at `<host>/<base-path>/<ResourceType>/<nnnn>.json`, which Step 20/30 then classify + split unchanged.
6. **Manifest + idempotency + resume.** A per-source manifest under the reserved `_harvest/<host>__<base>.json` records each page (request URL, resource type, page index, `sha256`, byte count, whether its `next` was followed) with **no wall-clock** — re-runs are byte-stable. During pagination a per-source **checkpoint sidecar** (`_harvest/_checkpoint/<host>__<base>.json`, flushed every `FHIR_CHECKPOINT_EVERY_PAGES` pages, atomic write) records how far each resource got, so an OS-killed harvest **resumes** at the next page instead of restarting (`FHIR_RESUME`, default on) — honored only while the sidecar is fresh (`DOWNLOAD_FRESHNESS_DAYS`) and its fingerprint (endpoint set + `FHIR_PAGE_COUNT`) still matches, else a clean fresh restart. The sidecar carries no PII (URLs + page indices + hashes only), lives under the excluded `_harvest/` tree, and is deleted on clean completion. A non-fresh fresh-restart re-harvest **replaces** the source's page set via a scoped delete confined to that source's subtree (never another source, never the doc-crawl mirror).

**Data-quality report (errored-URL log).** Every "labeled `FHIR JSON` but not harvestable as a public Plan-Net directory" row — and every URL that returned an error or no data — is recorded in `<raw root>/_harvest/data_quality_report.csv` (single writer, idempotent, **URLs + reason codes + provenance metadata only, no PII**). This is the log to browse when going back to a payer about a broken feed. Columns:

| column | meaning |
|---|---|
| `url` | the exact URL that errored / was flagged |
| `probe_url` | the endpoint/metadata URL probed (context for `url`) |
| `reason_code` | why it was flagged (see below) |
| `detail` | short human context (e.g. `HTTP 400`, the fell-back type) — no PII |
| `source_host` | auto-derived host, for grouping a payer's failures |
| `timestamp` | UTC ISO-8601 when the row was flagged (real clock in prod; replay carries the original stamp, so a resumed run stays byte-identical) |
| `http_status` | structured HTTP status when the failure was HTTP-borne (4xx/5xx), else blank |
| `contract_id` | the seed CSV's `Contract ID` for that source, so a specific payer/contract can be chased (blank for doc-crawl / phase-1/2 rows with no seed) |

**Persistence:** the report **and** the per-host manifests are mirrored to the raw backend (`raw_backend.write(...)`), so on a cloud (Fargate) run — where the container's local disk is ephemeral and vanishes on exit — the report survives in S3 (`s3://<raw bucket>/<prefix>/_harvest/data_quality_report.csv`). A clean re-run (zero flagged rows) deletes any stale report from both disk and the backend (idempotent delete) so a reader never sees a now-false file.

**Reason codes.** *Terminal / actionable* (the URL yielded no usable directory data — chase the payer): `non-443-port`, `metadata-4xx`, `metadata-non-json`, `metadata-not-capabilitystatement`, `auth-gated`, `clinical`, `not-plannet`, `no-plannet-endpoints`, the `pagination-*` guards (`pagination-error`, `pagination-off-host`, `pagination-cap`), `source-byte-budget`, and `harvest-error`. *Informational* (the harvest recovered, kept for visibility): `count-unsupported-fell-back` (the seeded `?_count=` initial query was rejected but the harvest retried un-seeded and succeeded).

The reserved `_harvest/` directory (manifests + this report) is **excluded** from the raw mirror walk, so Steps 20/30 never treat it as payer content.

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

**Step 40 scale modes (`VALIDATION_MODE`).** At the comprehensive 867-URL seed the split layer is ~13.5 M objects; a serial "hydrate every object, then re-hash every file" run cannot finish inside the Batch attempt ceiling (the last full run had to be abandoned). Step 40 therefore runs in one of two modes:

- **`sample` (default)** — validate a **stratified head-sample** of ≤`VALIDATION_SAMPLE_PER_LEAF` (default `600`) objects per `(host × format × resourceType)` leaf. `uuid5` filenames are hash-uniform, so a per-leaf head is an effectively random, **reproducible** sample; because every FHIR type is its own leaf, per-payer 7-type coverage still holds. The sampled paths are written to `<scratch>/_validation/validation_sample_sample.txt`. This is safe as the default because canonical-hash integrity is already enforced **at write time** (Step 30) and Step 40 is advisory — nothing is gated on it. `go.py 40` is then fast and timeout-free.
- **`full`** — validate **every** object, parallelizing both serial killers: hydration across `VALIDATION_HYDRATE_WORKERS` threads (I/O-bound S3 GETs; also sizes the S3 client connection pool) and the canonical-hash recompute across `VALIDATION_HASH_WORKERS` processes (CPU-bound). A **local** split tree is validated in place (no copy); an S3 split layer is hydrated into `SPLIT_LOCAL_SCRATCH`.

Both modes run the identical inlaw suite; only the object set and the hydrate/hash concurrency differ.

**Tooling pin (inlaw + legacy GX 0.18).** Step 40 uses the [`inlaw`](https://pypi.org/project/inlaw/) wrapper (`InLaw` subclasses: a `title` + a static `run(engine, config)` returning `True` or an error string). inlaw `0.1.0` calls the Great Expectations **0.18** fluent API (`context.sources.pandas_default`), which GX 1.x renamed — so `great_expectations` is **pinned to `0.18.22`** (and `numpy<2`) and must not be bumped to 1.x without replacing inlaw. inlaw `0.1.0` also has a packaging wart (its modules import as `src.inlaw` / `src.dbtable`, not `inlaw`) and a buggy directory-discovery path; both are isolated — imports go through `inlaw_compat.py`, and Step 40 discovers tests via an explicit file glob rather than inlaw's directory scan.

## Dashboard (browse raw ↔ split + errored URLs)

The `dashboard/` package lets you browse each payer's raw objects and the split entities they produced, and search the errored-URL log to chase payers about broken feeds. It reads the pipeline's own CSVs through **DuckDB** (streaming — the multi-GB `data_lineage.csv` is never loaded into RAM), joining `data_lineage.bundle_source_file == classification.raw_path`. Two entry points share one data layer (`dashboard/data.py`):

**Live interactive app** — live queries over the full corpus (stdlib `http.server`, loopback-only, read-only):

```bash
# local corpus (default): reads SPLIT_OUTPUT_DIRECTORY + the raw OUTPUT_DIRECTORY
.venv/bin/python -m dashboard.app            # -> http://127.0.0.1:8765
DASHBOARD_PORT=9000 .venv/bin/python -m dashboard.app

# live over the S3 corpus (uses the ambient AWS credential chain via DuckDB httpfs)
SPLIT_BACKEND=s3 SPLIT_S3_BUCKET=npd-payer-slurp-split-dev SPLIT_S3_PREFIX=split \
RAW_BACKEND=s3   RAW_S3_BUCKET=npd-payer-slurp-raw-dev     RAW_S3_PREFIX=raw \
  .venv/bin/python -m dashboard.app
```

Pick a host → its raw objects → drill to the split entities each produced; a separate **Errored URLs** panel filters by `reason_code`, `http_status`, `source_host`, and `contract_id`.

**Static snapshot** — a self-contained HTML report + a headless-Chrome PDF, for sharing / the record (summary stats, the **full** errored-URL table, and a bounded raw→split evidence sample):

```bash
.venv/bin/python -m dashboard.snapshot                    # -> dashboard_snapshot.html (+ .pdf)
.venv/bin/python -m dashboard.snapshot --out report --no-pdf
.venv/bin/python -m dashboard.snapshot --split-root ./payer_split_data --raw-root ./payer_raw_data_cache
```

The HTML inlines all CSS (no external fetches) so it renders offline; the PDF is produced by whatever headless Chrome/Chromium is on `PATH` (skipped with a note if none is found — the HTML is always complete).

## Testing

```bash
.venv/bin/python -m pytest tests/ -q
```

The suite covers the SSRF guard, the redirect/streaming/byte-cap/retry transport paths (via an injected fake transport — no live egress), classification, provenance/NPI, the split layer (including raw-mirror immutability and uuid5 idempotency), both storage backends (S3 via `moto`), the Step-10 transport-swap seams, `go.py` dispatch, and the Python-version guard. The **FHIR Plan-Net harvest** mode (`tests/test_step10_fhir_harvest.py`) is covered end-to-end through the same injected transport — routing, base derivation, the STRICT discriminator (including the **real Humana canary metadata** asserted *not* Plan-Net and a clinical CapabilityStatement proven to **block** with zero resource GETs), enumeration, safe pagination (both pages stored + split; off-host and private-IP `next` refused; cycle and cap terminated), the deterministic layout + byte-stable manifest, idempotent scoped re-harvest with no collateral deletion, and the data-quality report — all with **zero live egress**. Phase-2 validation is covered too: the Step-40 advisory suite end-to-end (all-pass → exit 0; a malformed NPI, a duplicate `uuid5`, a tampered `sha256`, and incomplete FHIR-type coverage each → exit 1), the in-flight sampler (summary line on cadence, counts catching bad values, firing during real Steps 20/30), the `inlaw_compat` shim, and the version guard aborting Step 40 on 3.14.

## Output structure

```
payer_raw_data_cache/          # raw mirror (gitignored)
    example.org/
        data/bundle.json
        index.json
    fhir.example.org/          # FHIR harvest: deterministic page layout
        api/
            Practitioner/0001.json
            Organization/0001.json
    _harvest/                  # reserved: NOT payer content (excluded from the mirror walk)
        fhir.example.org__api.json     # per-source manifest (byte-stable)
        data_quality_report.csv        # URLs + reason codes only, no PII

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
- **step_10_download.py** — Step-10 router: two-phase doc-crawler (index files, then referenced resources) **and** the FHIR Plan-Net harvester (`FhirTarget` base derivation, `PlanNetDiscriminator`, safe Bundle pagination, per-source manifests + the data-quality report), both over the hardened transport.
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
