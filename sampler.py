#!/usr/bin/env python3
"""
Intermittent validation sampler for Steps 20/30.

Every VALIDATION_SAMPLE_EVERY_N observed items (default 500, from .env), the
sampler runs a small FIXED Great Expectations subset over the batch it has
accumulated and emits ONE summary line. This keeps a light, continuous quality
signal on a long crawl without validating every record (Step 40 is the full,
per-entity advisory suite).

  ┌── Step 20/30 loop ──┐   every Nth item     ┌── fixed GX subset (pandas) ──┐
  │ observe(record) ... │ ──────────────────▶  │  run over the batch, emit    │
  └─────────────────────┘                      │  one [GX sample] line        │
                                               └──────────────────────────────┘

ADVISORY (PO decision D2): the sampler NEVER raises and NEVER halts the crawl. Any
error (including an unsupported Python for GX, or a GX import problem) degrades to a
graceful summary line -- the pipeline runs unblocked either way.

The FIXED subset is intentionally cheap: a single ephemeral GX validator over a
small in-memory pandas DataFrame, three expectations (npi 10-digit, type in the
allowed set, maPlanId format). No DuckDB round-trip in the hot path.
"""

import json
import logging
import os

# Disable Great Expectations' anonymous usage-statistics reporter BEFORE gx is
# ever imported. In GX 0.18 each get_context() spins up a usage-stats handler
# (background thread); the advisory sampler creates a fresh ephemeral context on
# a cadence over a multi-million-record crawl, so those threads accumulate until
# the process hits the OS thread ceiling and raises "can't start new thread" --
# which then also kills the split's real S3-PUT threads (fatal exit 1, observed
# 2026-09-24/25 on a full-cache split, ~4578 leaked before the crash). Turning
# usage stats off removes that per-context thread. Must be set pre-import.
os.environ.setdefault("GE_USAGE_STATS", "FALSE")

# GX 0.18 supports Python 3.10-3.13 only; on 3.14+ the sampler skips GX cleanly.
from pyversion_guard import is_supported_python

_MAPLANID_RE = r"^[A-Z]\d{4}-\d{3}-\d{3}$"
_NPI_RE = r"^\d{10}$"


class ValidationSampler:
    """Collects sampled records and runs the fixed expectation set on a cadence."""

    def __init__(self, *, sample_every_n: int = 500, step: str = ""):
        self._n = sample_every_n
        self._step = step
        self._count = 0            # total observed
        self._batch = []           # records accumulated toward the next sample point
        self._batches_run = 0

    def observe(self, *, data: bytes, classification: str, source: str) -> None:
        """Record item(s); every Nth item triggers a validation batch. A raw MRJSON
        list yields one record PER entry (see _extract_records), so bad values in
        later entries also reach the signal. Only the few fields the fixed subset
        checks are kept (never the full payload), so the batch stays lightweight.

        A non-positive sample_every_n DISABLES the sampler entirely: no records are
        accumulated and no GX runs. This is a true no-op (crucial -- accumulating
        without ever draining would grow _batch unbounded over a long crawl), used
        to switch the advisory in-line signal off on the very large split where
        per-batch GX context creation is too costly (Step 40 remains the full
        validation suite)."""
        if self._n <= 0:
            return
        for rec in self._extract_records(data=data, source=source):
            self._count += 1
            self._batch.append(rec)
            if self._count % self._n == 0:
                self._run_batch()

    def _extract_records(self, *, data: bytes, source: str) -> list:
        """Pull host + the MRJSON fields the fixed subset checks, as a LIST of
        records. Handles the Step-30 inline wrapper ({provenance, entry|resource})
        and a bare MRJSON entry (one record each), and a raw MRJSON list/file --
        one record PER entry, so bad values in entries 2..N still reach the Step-20
        signal (not just the first). A raw list is bounded to the sampler's batch
        size (`_n`) so a huge file stays cheap. Absent fields are None (counted as
        not-applicable, never as failures)."""
        host = source.split("/")[0] if source else ""
        try:
            obj = json.loads(data)
        except (json.JSONDecodeError, ValueError, TypeError):
            return [self._record(host, None)]

        if isinstance(obj, dict):
            if isinstance(obj.get("provenance"), dict):
                # Step-30 inline wrapper -- prefer its recorded host.
                h = obj["provenance"].get("source_host") or host
                payload = obj.get("entry") if obj.get("entry") is not None \
                    else obj.get("resource")
                return [self._record(h, payload)]
            if "npi" in obj and "type" in obj:
                return [self._record(host, obj)]    # a bare MRJSON entry
            return [self._record(host, None)]

        if isinstance(obj, list):
            entries = [e for e in obj if isinstance(e, dict) and "npi" in e]
            if not entries:
                return [self._record(host, None)]
            cap = self._n if self._n > 0 else len(entries)
            return [self._record(host, e) for e in entries[:cap]]

        return [self._record(host, None)]

    @classmethod
    def _record(cls, host: str, payload) -> dict:
        rec = {"host": host, "npi": None, "type": None, "maPlanId": None}
        if isinstance(payload, dict):
            rec["npi"] = payload.get("npi")
            rec["type"] = payload.get("type")
            rec["maPlanId"] = cls._payload_maplanid(payload)
        return rec

    @staticmethod
    def _payload_maplanid(payload: dict):
        """maPlanId lives under plans[].maPlanId per spec; return the first plan's
        value. Fall back to a top-level maPlanId for flat/legacy payloads so the
        signal survives either shape."""
        plans = payload.get("plans")
        if isinstance(plans, list):
            for pl in plans:
                if isinstance(pl, dict) and pl.get("maPlanId") is not None:
                    return pl.get("maPlanId")
        return payload.get("maPlanId")

    def _run_batch(self) -> None:
        batch = self._batch
        self._batch = []
        summary = self._run_expectations(samples=batch)
        self._batches_run += 1
        logging.info(summary)

    def _run_expectations(self, *, samples: list) -> str:
        """Run the FIXED GX subset over the batch and return the summary line.

        Format:
          [GX sample] step=.. host=.. n=<batch> npi_10digit=<pass>/<applicable>
                      type_valid=<pass>/<applicable> maPlanId=<pass>/<applicable>

        <applicable> counts only records where that field is present (non-null);
        <pass> is how many of those met the expectation. ADVISORY: on any failure
        to run GX, returns a graceful line instead of raising.
        """
        n = len(samples)
        host = self._host_label(samples)
        prefix = f"[GX sample] step={self._step} host={host} n={n}"

        if not is_supported_python():
            return f"{prefix} SKIPPED (Python unsupported for GX 0.18)"

        try:
            import contextlib
            import io
            import logging as _logging
            import warnings
            import pandas as pd
            import great_expectations as gx

            # Quiet GX's info chatter + its stdout ephemeral-docs print (this runs
            # on a cadence during a long crawl; the noise would swamp the log).
            _logging.getLogger("great_expectations").setLevel(_logging.WARNING)

            df = pd.DataFrame(samples, columns=["host", "npi", "type", "maPlanId"])
            # Normalise: stringify npi/maPlanId so regex expectations bind; keep
            # missing values as NA so GX treats them as not-applicable (ignored).
            for col in ("npi", "maPlanId", "type"):
                df[col] = df[col].where(df[col].notna(), other=pd.NA).astype("string")

            with warnings.catch_warnings(), contextlib.redirect_stdout(io.StringIO()):
                warnings.simplefilter("ignore")
                context = gx.get_context()
                self._quiet_progress_bars(context)
                v = context.sources.pandas_default.read_dataframe(df)
                npi_p, npi_a = self._counts(
                    v.expect_column_values_to_match_regex("npi", _NPI_RE))
                type_p, type_a = self._counts(
                    v.expect_column_values_to_be_in_set(
                        "type", ["Individual", "Facility"]))
                ma_p, ma_a = self._counts(
                    v.expect_column_values_to_match_regex("maPlanId", _MAPLANID_RE))

            return (f"{prefix} npi_10digit={npi_p}/{npi_a} "
                    f"type_valid={type_p}/{type_a} maPlanId={ma_p}/{ma_a}")
        except Exception as exc:  # advisory: never break the crawl
            return f"{prefix} SKIPPED (GX error: {exc})"

    @staticmethod
    def _quiet_progress_bars(context) -> None:
        """Silence GX's tqdm 'Calculating Metrics' bars (advisory sampler runs on a
        cadence; the bars are noise). Best-effort -- never let this break the run."""
        try:
            from great_expectations.data_context.types.base import ProgressBarsConfig
            context.variables.progress_bars = ProgressBarsConfig(
                globally=False, metric_calculations=False)
        except Exception:
            pass

    @staticmethod
    def _counts(result) -> tuple:
        """(passed, applicable) from a GX ExpectationValidationResult. `applicable`
        is the NON-NULL count GX considered (element_count minus missing_count);
        `passed` excludes the unexpected ones (GX already ignores nulls there)."""
        res = getattr(result, "result", {}) or {}
        element_count = res.get("element_count", 0) or 0
        missing = res.get("missing_count", 0) or 0
        unexpected = res.get("unexpected_count", 0) or 0
        applicable = element_count - missing
        return applicable - unexpected, applicable

    @staticmethod
    def _host_label(samples: list) -> str:
        hosts = {s.get("host") for s in samples if s.get("host")}
        if len(hosts) == 1:
            return next(iter(hosts))
        if not hosts:
            return "?"
        return f"{len(hosts)}hosts"

    def flush(self) -> None:
        """Run a final partial batch (if any) and emit a run summary."""
        if self._batch:
            self._run_batch()
        logging.info(
            f"[sampler:{self._step}] done: observed {self._count} item(s), "
            f"ran {self._batches_run} validation batch(es)"
        )
