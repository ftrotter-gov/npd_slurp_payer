"""DuckDB data-access layer for the payer-slurp dashboard.

Registers three CSVs as DuckDB views and exposes parameterized query helpers.
DuckDB reads the CSVs LAZILY (streaming) -- the 6.7 GB data_lineage.csv is never
loaded into RAM -- so the same helpers back both the live app and the static
snapshot over the full corpus.

Location resolution mirrors the pipeline's own config knobs:

  local (default):  files under SPLIT_OUTPUT_DIRECTORY / raw OUTPUT_DIRECTORY, or
                    the roots passed to DashboardData(...).
  s3   (opt-in):    SPLIT_BACKEND=s3 / RAW_BACKEND=s3 with the SPLIT_S3_BUCKET /
                    RAW_S3_BUCKET (+ *_S3_PREFIX) env vars; DuckDB httpfs streams
                    them straight from S3 using the ambient AWS credential chain
                    (env / kion-injected), so nothing is downloaded first.

No PII is ever read: the report is URLs + reason codes; lineage carries NPIs
(public NPPES identifiers) but the dashboard never surfaces free-text names.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import List, Dict, Any, Optional

CLASSIFICATION_CSV = "classification.csv"
DATA_LINEAGE_CSV = "data_lineage.csv"
DQ_REPORT_REL = "_harvest/data_quality_report.csv"


@dataclass
class Sources:
    """Resolved DuckDB-readable locations for the three CSVs.

    Each is either a local filesystem path or an ``s3://bucket/prefix/...`` URL.
    ``dq_report`` may be ``None`` when a clean run left no errored-URL file.
    """
    classification: str
    lineage: str
    dq_report: Optional[str]

    @property
    def has_errors(self) -> bool:
        return self.dq_report is not None


def _s3_url(bucket: str, prefix: str, rel: str) -> str:
    prefix = (prefix or "").strip("/")
    parts = [p for p in (prefix, rel) if p]
    return f"s3://{bucket}/" + "/".join(parts)


def resolve_sources(*, split_root: Optional[str] = None,
                    raw_root: Optional[str] = None) -> Sources:
    """Resolve the three CSV locations from explicit roots or the env config.

    Precedence: an explicit ``split_root``/``raw_root`` (local paths) wins; else
    the SPLIT_BACKEND / RAW_BACKEND env selectors choose local-vs-s3 exactly as
    the pipeline does. A missing DQ report (clean run) resolves to ``None`` for
    local; for S3 it is reported present-if-listable by the caller (we optimisti-
    cally point at it and let DuckDB surface an empty/absent read).
    """
    # --- split layer (classification.csv + data_lineage.csv) ---
    split_kind = "local" if split_root else os.getenv("SPLIT_BACKEND", "local").strip().lower()
    if split_kind == "s3" and not split_root:
        bucket = os.environ["SPLIT_S3_BUCKET"]
        prefix = os.getenv("SPLIT_S3_PREFIX", "")
        classification = _s3_url(bucket, prefix, CLASSIFICATION_CSV)
        lineage = _s3_url(bucket, prefix, DATA_LINEAGE_CSV)
    else:
        root = Path(split_root or os.getenv("SPLIT_OUTPUT_DIRECTORY", "payer_split_data"))
        classification = str(root / CLASSIFICATION_CSV)
        lineage = str(root / DATA_LINEAGE_CSV)

    # --- raw layer (data_quality_report.csv) ---
    raw_kind = "local" if raw_root else os.getenv("RAW_BACKEND", "local").strip().lower()
    if raw_kind == "s3" and not raw_root:
        bucket = os.environ["RAW_S3_BUCKET"]
        prefix = os.getenv("RAW_S3_PREFIX", "")
        dq = _s3_url(bucket, prefix, DQ_REPORT_REL)
    else:
        root = Path(raw_root or os.getenv("OUTPUT_DIRECTORY", "payer_raw_data_cache"))
        p = root / DQ_REPORT_REL
        dq = str(p) if p.exists() else None

    return Sources(classification=classification, lineage=lineage, dq_report=dq)


class DashboardData:
    """A thin DuckDB wrapper over the three payer-slurp CSVs.

    Views are created lazily and each read helper returns plain dict rows so the
    app and snapshot layers stay engine-agnostic. Cheap enough to construct per
    request in the local single-user app; the connection is reusable and
    thread-confined (open one per serving thread if you parallelize).
    """

    def __init__(self, sources: Sources):
        import duckdb
        self._sources = sources
        self._con = duckdb.connect(database=":memory:")
        self._setup()

    # -- wiring ------------------------------------------------------------- #
    def _setup(self) -> None:
        s = self._sources
        if s.classification.startswith("s3://") or s.lineage.startswith("s3://") \
                or (s.dq_report or "").startswith("s3://"):
            self._enable_s3()
        # all_varchar keeps type-sniffing off a 6.7 GB file and makes empty cells
        # explicit ''; we cast the few numeric columns at query time. The path is
        # a resolved local path or an s3:// URL (never user free-text), inlined
        # because DuckDB can't bind a parameter inside CREATE VIEW; single quotes
        # are doubled defensively.
        def _lit(p: str) -> str:
            return "'" + p.replace("'", "''") + "'"

        self._con.execute(
            "CREATE VIEW classification AS SELECT * FROM read_csv_auto("
            f"{_lit(s.classification)}, header=true, all_varchar=true)")
        self._con.execute(
            "CREATE VIEW lineage AS SELECT * FROM read_csv_auto("
            f"{_lit(s.lineage)}, header=true, all_varchar=true)")
        if s.dq_report is not None:
            self._con.execute(
                "CREATE VIEW dq AS SELECT * FROM read_csv_auto("
                f"{_lit(s.dq_report)}, header=true, all_varchar=true)")
        else:
            # An empty, correctly-typed view so callers need no None-checks.
            self._con.execute(
                "CREATE VIEW dq AS SELECT * FROM (VALUES "
                "('','','','','','','','')) "
                "t(url,probe_url,reason_code,detail,source_host,timestamp,"
                "http_status,contract_id) WHERE false")

    def _enable_s3(self) -> None:
        self._con.execute("INSTALL httpfs; LOAD httpfs;")
        region = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "us-east-1"
        # Pull from the ambient AWS credential chain (env vars, kion-injected
        # short-term creds); no keys are written to disk or into the query.
        try:
            self._con.execute(
                f"CREATE SECRET slurp_s3 (TYPE s3, PROVIDER credential_chain, "
                f"REGION '{region}')")
        except Exception:
            # Older/newer providers: fall back to explicit env creds if present.
            ak, sk = os.getenv("AWS_ACCESS_KEY_ID"), os.getenv("AWS_SECRET_ACCESS_KEY")
            st = os.getenv("AWS_SESSION_TOKEN")
            if ak and sk:
                self._con.execute(f"SET s3_region='{region}'")
                self._con.execute(f"SET s3_access_key_id='{ak}'")
                self._con.execute(f"SET s3_secret_access_key='{sk}'")
                if st:
                    self._con.execute(f"SET s3_session_token='{st}'")

    def source_status(self) -> Dict[str, Dict[str, Any]]:
        """Readiness of each CSV source, for the UI pills.

        A source is ``live`` when it exists and (if HARVEST_STARTED_AT is set)
        was last modified at/after that instant; ``pending`` when it predates the
        current harvest (i.e. a previous run's file, awaiting the Step-50 merge);
        ``err`` when missing. HARVEST_STARTED_AT is an ISO-8601 UTC instant, e.g.
        ``2026-09-21T13:00:00Z``. Cheap: one HEAD (S3) or stat (local) per file.
        """
        import datetime as _dt
        started = os.getenv("HARVEST_STARTED_AT", "").strip()
        thresh: Optional[_dt.datetime] = None
        if started:
            try:
                thresh = _dt.datetime.fromisoformat(started.replace("Z", "+00:00"))
            except ValueError:
                thresh = None

        def _lm(loc: Optional[str]) -> Optional[_dt.datetime]:
            if not loc:
                return None
            if loc.startswith("s3://"):
                try:
                    import boto3
                    rest = loc[len("s3://"):]
                    bucket, key = rest.split("/", 1)
                    region = (os.getenv("AWS_REGION")
                              or os.getenv("AWS_DEFAULT_REGION") or "us-east-1")
                    head = boto3.client("s3", region_name=region).head_object(
                        Bucket=bucket, Key=key)
                    return head["LastModified"]
                except Exception:
                    return None
            p = Path(loc)
            if p.exists():
                return _dt.datetime.fromtimestamp(p.stat().st_mtime,
                                                  tz=_dt.timezone.utc)
            return None

        def _state(lm: Optional[_dt.datetime]) -> str:
            if lm is None:
                return "err"
            if thresh is not None and lm < thresh:
                return "pending"
            return "live"

        out: Dict[str, Dict[str, Any]] = {}
        for name, loc in (("classification", self._sources.classification),
                          ("lineage", self._sources.lineage),
                          ("dq", self._sources.dq_report)):
            lm = _lm(loc)
            out[name] = {
                "state": _state(lm),
                "last_modified": lm.strftime("%Y-%m-%d %H:%M UTC") if lm else None,
                "location": loc,
            }
        return out

    def _rows(self, sql: str, params: Optional[list] = None) -> List[Dict[str, Any]]:
        cur = self._con.execute(sql, params or [])
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]

    def close(self) -> None:
        self._con.close()

    # -- summary ------------------------------------------------------------ #
    def summary(self) -> Dict[str, Any]:
        raw_objects = self._rows("SELECT count(*) n FROM classification")[0]["n"]
        hosts = self._rows(
            "SELECT count(DISTINCT source_host) n FROM lineage")[0]["n"]
        split_entities = self._rows("SELECT count(*) n FROM lineage")[0]["n"]
        errors = self._rows("SELECT count(*) n FROM dq")[0]["n"]
        by_format = self._rows(
            "SELECT format, count(*) n FROM lineage "
            "GROUP BY format ORDER BY n DESC")
        by_type = self._rows(
            "SELECT resource_type, count(*) n FROM lineage "
            "GROUP BY resource_type ORDER BY n DESC LIMIT 25")
        by_reason = self._rows(
            "SELECT reason_code, count(*) n FROM dq "
            "GROUP BY reason_code ORDER BY n DESC")
        by_status = self._rows(
            "SELECT http_status, count(*) n FROM dq "
            "WHERE http_status <> '' GROUP BY http_status ORDER BY n DESC")
        return {
            "raw_objects": raw_objects, "hosts": hosts,
            "split_entities": split_entities, "errors": errors,
            "by_format": by_format, "by_type": by_type,
            "by_reason": by_reason, "by_status": by_status,
        }

    # -- hosts / payers ----------------------------------------------------- #
    def list_hosts(self, *, search: str = "") -> List[Dict[str, Any]]:
        """One row per source host: raw-object, split-entity, and error counts."""
        like = f"%{search.lower()}%"
        return self._rows(
            """
            WITH raw AS (
              SELECT regexp_extract(source_url, '://([^/]+)', 1) AS host,
                     count(*) AS raw_objects,
                     sum(CAST(NULLIF(num_entries,'') AS BIGINT)) AS entries
              FROM classification GROUP BY 1),
            split AS (
              SELECT source_host AS host, count(*) AS split_entities
              FROM lineage GROUP BY 1),
            err AS (
              SELECT source_host AS host, count(*) AS errors
              FROM dq GROUP BY 1)
            SELECT coalesce(raw.host, split.host, err.host) AS host,
                   coalesce(raw.raw_objects, 0) AS raw_objects,
                   coalesce(raw.entries, 0) AS entries,
                   coalesce(split.split_entities, 0) AS split_entities,
                   coalesce(err.errors, 0) AS errors
            FROM raw
            FULL OUTER JOIN split ON raw.host = split.host
            FULL OUTER JOIN err ON coalesce(raw.host, split.host) = err.host
            WHERE (? = '' OR lower(coalesce(raw.host, split.host, err.host)) LIKE ?)
            ORDER BY split_entities DESC, raw_objects DESC
            """,
            [search, like])

    def raw_objects(self, *, host: str) -> List[Dict[str, Any]]:
        """Raw objects (classification rows) for one host, with split counts."""
        like = f"%://{host}/%"
        like2 = f"%://{host}%"
        return self._rows(
            """
            WITH counts AS (
              SELECT bundle_source_file, count(*) AS split_entities
              FROM lineage GROUP BY 1)
            SELECT c.raw_path, c.source_url, c.classification, c.resource_type,
                   c.num_entries, c.num_bytes,
                   coalesce(counts.split_entities, 0) AS split_entities
            FROM classification c
            LEFT JOIN counts ON counts.bundle_source_file = c.raw_path
            WHERE c.source_url LIKE ? OR c.source_url LIKE ?
            ORDER BY CAST(NULLIF(c.num_bytes,'') AS BIGINT) DESC NULLS LAST
            """,
            [like, like2])

    def split_entities(self, *, raw_path: str, limit: int = 500) -> List[Dict[str, Any]]:
        """Split entities produced from ONE raw object (raw -> split drill-down)."""
        return self._rows(
            """
            SELECT uuid5, format, resource_type, resource_id, npi, npi_valid,
                   split_path
            FROM lineage
            WHERE bundle_source_file = ?
            ORDER BY resource_type, uuid5
            LIMIT ?
            """,
            [raw_path, limit])

    def raw_for_split(self, *, split_path: str) -> List[Dict[str, Any]]:
        """Given a split_path, recover its raw object (split -> raw)."""
        return self._rows(
            """
            SELECT l.bundle_source_file AS raw_path, l.source_url, l.source_host,
                   c.classification, c.resource_type, c.num_entries, c.num_bytes
            FROM lineage l
            LEFT JOIN classification c ON c.raw_path = l.bundle_source_file
            WHERE l.split_path = ?
            LIMIT 1
            """,
            [split_path])

    # -- errored URLs ------------------------------------------------------- #
    def errored_urls(self, *, host: str = "", reason_code: str = "",
                     http_status: str = "", contract_id: str = "",
                     limit: int = 2000) -> List[Dict[str, Any]]:
        """The flagged/errored URLs, filterable by the columns a payer-chase needs."""
        return self._rows(
            """
            SELECT url, probe_url, reason_code, detail, source_host, timestamp,
                   http_status, contract_id
            FROM dq
            WHERE (? = '' OR source_host = ?)
              AND (? = '' OR reason_code = ?)
              AND (? = '' OR http_status = ?)
              AND (? = '' OR contract_id = ?)
            ORDER BY reason_code, source_host, url
            LIMIT ?
            """,
            [host, host, reason_code, reason_code, http_status, http_status,
             contract_id, contract_id, limit])

    def error_facets(self) -> Dict[str, List[str]]:
        """Distinct values for the errored-URL filter dropdowns."""
        def col(name):
            return [r[name] for r in self._rows(
                f"SELECT DISTINCT {name} FROM dq WHERE {name} <> '' "
                f"ORDER BY {name}")]
        return {"reason_code": col("reason_code"),
                "http_status": col("http_status"),
                "source_host": col("source_host"),
                "contract_id": col("contract_id")}
