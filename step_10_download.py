#!/usr/bin/env python3
"""
FHIR Dataset Downloader - Step 10

Downloads and maintains a local mirror of FHIR-related resources from starting URLs.
Operates in two phases:
1. Download index files from CSV
2. Parse index files and download referenced resources

Uses a modular design with static methods for maintainability and testability.
"""

import argparse
import csv
import hashlib
import io
import json
import logging
import re
import shutil
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Set, Tuple, Optional, Any
from urllib.parse import urlparse, urljoin, urlunparse, parse_qsl, urlencode

from dotenv import load_dotenv
import os

# Transport is the hardened, SSRF-safe fetcher (vendored) -- NOT requests. It
# streams to a `.part` tempfile under a byte ceiling and atomically publishes into
# the mirror, follows redirects with per-hop re-validation, and pins the resolved
# public IP. See hardened_fetch_payer.py.
from hardened_fetch_payer import (
    HardenedPayerFetcher, FetchError, UnsafeTargetError, OversizeError,
    UnreachableError, TransientError,
)
from storage import make_backend
# The 7 Da Vinci PDex Plan-Net resource types are the single source of truth in
# Step 20; reuse them here so the FHIR harvester's enumeration/discriminator can
# never drift from what Step 20 will classify as fhir-plannet.
from step_20_classify import PLAN_NET_TYPES

# Lower-cased -> canonical map so an explicit endpoint segment like
# `practitionerrole` or `organizationaffiliation` resolves to its CamelCase type.
_PLAN_NET_BY_LOWER = {t.lower(): t for t in PLAN_NET_TYPES}

# The FHIR resource types whose presence in a CapabilityStatement PROVES the
# server is a patient-access clinical / claims API, never a public Plan-Net
# directory. Any one of these is a hard, negative override in the WI-3
# discriminator (STRICT). N5 widened the list beyond the original 6 to also cover
# claims + encounter/clinical-record types that likewise imply a non-directory API.
CLINICAL_RESOURCE_TYPES = frozenset({
    "Patient", "Observation", "ExplanationOfBenefit", "Coverage",
    "Condition", "MedicationRequest",
    "Claim", "ClaimResponse", "Encounter", "Procedure", "DiagnosticReport",
})

# restful-security-service codes that do NOT imply an auth requirement (a public
# Plan-Net directory may advertise CORS). Any OTHER declared service coding, the
# SMART/OAuth `oauth-uris` security extension, or oauth/smart in the service text
# is treated as auth-required (N5, consistent with the PO's STRICT-skip ruling).
_SECURITY_OPEN_CODES = frozenset({"cors"})

# DQ reason codes that are INFORMATIONAL/recovered -- the harvest hit them but
# continued and SUCCEEDED (not a terminal failure like the pagination-* / byte-
# budget guards). On resume these must be REPLAYED for an IN-PROGRESS resource: a
# SIGKILL bypasses the run's `finally` DQ write and `_paginate` snapshots `dq_start`
# fresh, so a row emitted before the resume cursor (e.g. a page-1
# count-unsupported-fell-back) is otherwise dropped -> the resumed report would
# diverge from an uninterrupted one. `_paginate` never re-emits these itself, so
# replaying them cannot double-count the terminal row it does re-emit.
_RECOVERED_DQ_CODES = frozenset({"count-unsupported-fell-back"})


# --------------------------------------------------------------------------- #
# Log / CSV hardening helpers (N1 / N2) -- applied to fetched-content-derived
# strings on the first live-egress path.
# --------------------------------------------------------------------------- #
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f-\x9f]")


def _sanitize_log(value: Any) -> str:
    """Strip CR/LF and other control chars from a fetched-content-derived string
    before it is logged, so a hostile URL / `next`-link cannot forge or inject log
    lines (log injection). Returns a single-line, control-char-free string."""
    return _CONTROL_CHARS_RE.sub("", str(value))

# The advertised search-enabled set a CapabilityStatement must cover to be treated
# as a Plan-Net directory on the "search set" positive branch (WI-3).
PLAN_NET_REQUIRED_SEARCH = frozenset({
    "InsurancePlan", "Practitioner", "PractitionerRole", "Location", "Organization",
})


@dataclass
class FhirConfig:
    """Knobs for the FHIR Plan-Net harvester (WI-2 / WI-5), all with safe defaults.

    max_pages:       MAX_FHIR_PAGES_PER_RESOURCE -- hard cap on Bundle `next` hops
                     per resource endpoint (cycle / unbounded-chain guard).
    same_host:       FHIR_SAME_HOST_PAGINATION -- only follow a `next` link that
                     stays on the resource's host (PO default; an off-host next is
                     refused and pagination stops + flags).
    metadata_suffix: FHIR_METADATA_SUFFIX -- the path appended to a bare base to
                     find the CapabilityStatement (default "metadata").
    max_page_bytes:  MAX_FHIR_PAGE_BYTES -- per-page byte ceiling for the SECOND,
                     smaller-capped hardened-fetcher instance the harvester uses
                     for every (untrusted) probe/page fetch, so a hostile body
                     cannot grow to MAX_DOWNLOAD_BYTES and OOM the JSON parser (F1).
    max_source_bytes: MAX_FHIR_SOURCE_BYTES -- cumulative byte budget across ALL
                     of one source's resource endpoints; harvest of that source
                     stops + flags once exceeded (disk-exhaustion guard, N4).
    page_count:      FHIR_PAGE_COUNT -- `_count` page-size HINT seeded into the
                     INITIAL query of each resource endpoint (WI-A2) so servers
                     return larger pages and the harvest needs far fewer round
                     trips. <=0 disables seeding; it is a hint bounded by max_pages
                     + max_source_bytes and is NEVER added to a server `next`.
    resume:          FHIR_RESUME -- resume an interrupted harvest from a per-source
                     checkpoint sidecar instead of restarting page 1 (WI-A5/A6).
    checkpoint_every_pages: FHIR_CHECKPOINT_EVERY_PAGES -- flush the resume
                     checkpoint every N stored pages during a long pagination chain
                     (<=0 flushes only at each resource's completion).
    """

    max_pages: int = 200
    same_host: bool = True
    metadata_suffix: str = "metadata"
    max_page_bytes: int = 64 * 1024 * 1024        # 64 MiB
    max_source_bytes: int = 2 * 1024 * 1024 * 1024  # 2 GiB
    page_count: int = 1000
    resume: bool = True
    checkpoint_every_pages: int = 25


class ConfigLoader:
    """Loads and manages configuration from .env file."""

    @staticmethod
    def load_config():
        """Load configuration from .env file."""
        load_dotenv()
    
    @staticmethod
    def get_csv_path() -> str:
        """Get the path to the CSV file containing starting URLs."""
        return os.getenv('STARTING_URLS_CSV', 'payer_url_list.csv')
    
    @staticmethod
    def get_output_dir() -> str:
        """Get the output directory for downloaded files."""
        return os.getenv('OUTPUT_DIRECTORY', 'payer_raw_data_cache')
    
    @staticmethod
    def get_freshness_days() -> int:
        """Get the freshness threshold in days (whole integers only)."""
        try:
            return int(os.getenv('DOWNLOAD_FRESHNESS_DAYS', '1'))
        except ValueError:
            logging.warning("step_10_download.py Warning: DOWNLOAD_FRESHNESS_DAYS must be an integer, using default of 1")
            return 1

    @staticmethod
    def _get_int(name: str, default: int) -> int:
        try:
            return int(os.getenv(name, str(default)))
        except (TypeError, ValueError):
            logging.warning(f"step_10_download.py Warning: {name} must be an integer, using default {default}")
            return default

    @staticmethod
    def _get_float(name: str, default: float) -> float:
        try:
            return float(os.getenv(name, str(default)))
        except (TypeError, ValueError):
            logging.warning(f"step_10_download.py Warning: {name} must be a number, using default {default}")
            return default

    @staticmethod
    def build_fetcher() -> HardenedPayerFetcher:
        """Construct the hardened transport from .env (all knobs have safe defaults)."""
        return HardenedPayerFetcher(
            connect_timeout=ConfigLoader._get_float('FETCH_CONNECT_TIMEOUT_SECONDS', 5.0),
            read_timeout=ConfigLoader._get_float('FETCH_READ_TIMEOUT_SECONDS', 15.0),
            total_deadline=ConfigLoader._get_float('FETCH_TOTAL_DEADLINE_SECONDS', 300.0),
            max_download_bytes=ConfigLoader._get_int('MAX_DOWNLOAD_BYTES', 512 * 1024 * 1024),
            max_redirects=ConfigLoader._get_int('MAX_REDIRECTS', 5),
            max_retries=ConfigLoader._get_int('FETCH_MAX_RETRIES', 3),
        )

    @staticmethod
    def build_politeness() -> "PolitenessGate":
        """Construct the per-host politeness gate from .env."""
        return PolitenessGate(
            delay_seconds=ConfigLoader._get_float('PER_HOST_DELAY_SECONDS', 1.0))

    @staticmethod
    def build_fhir_config() -> "FhirConfig":
        """Construct the FHIR Plan-Net harvester config from .env (safe defaults)."""
        same_host = os.getenv('FHIR_SAME_HOST_PAGINATION', 'true').strip().lower()
        suffix = os.getenv('FHIR_METADATA_SUFFIX', '/metadata').strip().strip('/')
        resume = os.getenv('FHIR_RESUME', 'true').strip().lower()
        return FhirConfig(
            max_pages=ConfigLoader._get_int('MAX_FHIR_PAGES_PER_RESOURCE', 200),
            same_host=same_host not in ('false', '0', 'no', 'off'),
            metadata_suffix=suffix or 'metadata',
            max_page_bytes=ConfigLoader._get_int('MAX_FHIR_PAGE_BYTES', 64 * 1024 * 1024),
            max_source_bytes=ConfigLoader._get_int(
                'MAX_FHIR_SOURCE_BYTES', 2 * 1024 * 1024 * 1024),
            page_count=ConfigLoader._get_int('FHIR_PAGE_COUNT', 1000),
            resume=resume not in ('false', '0', 'no', 'off'),
            checkpoint_every_pages=ConfigLoader._get_int(
                'FHIR_CHECKPOINT_EVERY_PAGES', 25),
        )

    @staticmethod
    def build_raw_backend():
        """Return a raw StorageBackend when RAW_BACKEND=s3, else None (local mirror
        is the deliverable). The raw bucket is DISTINCT from the split bucket and
        never conflated."""
        kind = os.getenv('RAW_BACKEND', 'local').strip().lower()
        if kind != 's3':
            return None
        return make_backend(
            kind='s3',
            bucket=os.getenv('RAW_S3_BUCKET'),
            prefix=os.getenv('RAW_S3_PREFIX', ''),
        )


class ExcludedDomains:
    """Manages list of domains that should not be crawled."""
    
    _excluded_domains: Set[str] = set()
    _loaded: bool = False
    
    @staticmethod
    def load_excluded_domains(*, csv_path: str = 'excluded_domain_list.csv') -> None:
        """
        Load excluded domains from CSV file.
        
        Args:
            csv_path: Path to CSV file with excluded domains
        """
        if ExcludedDomains._loaded:
            return
        
        try:
            with open(csv_path, 'r', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    domain = row.get('domain', '').strip().lower()
                    if domain:
                        ExcludedDomains._excluded_domains.add(domain)
            
            ExcludedDomains._loaded = True
            if ExcludedDomains._excluded_domains:
                logging.info(f"Loaded {len(ExcludedDomains._excluded_domains)} excluded domain(s)")
        except FileNotFoundError:
            logging.warning(f"step_10_download.py Warning: Excluded domains file not found: {csv_path}")
            ExcludedDomains._loaded = True
        except Exception as e:
            logging.warning(f"step_10_download.py Warning: Failed to load excluded domains: {e}")
            ExcludedDomains._loaded = True
    
    @staticmethod
    def is_excluded(*, url: str) -> bool:
        """
        Check if a URL's domain is in the excluded list.
        
        Args:
            url: URL to check
            
        Returns:
            True if domain is excluded, False otherwise
        """
        try:
            parsed = urlparse(url)
            domain = parsed.netloc.lower()
            
            # Check exact match or if domain ends with any excluded domain
            for excluded in ExcludedDomains._excluded_domains:
                if domain == excluded or domain.endswith('.' + excluded):
                    return True
            
            return False
        except Exception:
            return False


class URLParser:
    """Handles parsing and validation of URLs from CSV and JSON files."""
    
    @staticmethod
    def parse_rows(*, csv_path: str) -> List[Tuple[List[str], str, str]]:
        """
        Parse the CSV into per-row (urls, response_format, contract_id) tuples,
        preserving row grouping so Step 10 can ROUTE each row by its 'Response
        Format' (WI-1): a
        "FHIR JSON" row goes to the FHIR Plan-Net harvester, everything else
        (blank, "Machine-readable JSON", any *index* label) to the legacy
        doc-crawl. A row's space-separated URLs stay together as ONE unit because a
        multi-URL FHIR row enumerates that source's explicit resource endpoints.

        Validation is identical to the legacy parser: the 'URL' column is required,
        every URL is validated, and an invalid URL raises ValueError (halts the
        run) -- the seed CSV is operator-authored, so a malformed seed is a
        configuration error, not a per-URL skip. The 'Response Format' column is
        OPTIONAL; when absent every row is treated as doc-crawl (legacy behavior).

        Returns:
            List of (urls, response_format, contract_id) for every row with >=1 URL.
            contract_id is the seed's 'Contract ID' column (the HPMS payer id), or ""
            when the seed has no such column, so a flagged URL traces to the payer.

        Raises:
            ValueError: missing 'URL' column, or an invalid URL value.
        """
        rows: List[Tuple[List[str], str, str]] = []

        with open(csv_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)

            if not reader.fieldnames or 'URL' not in reader.fieldnames:
                raise ValueError(f"step_10_download.py Error: CSV file {csv_path} does not have a 'URL' column")

            for line_num, row in enumerate(reader, start=2):  # Start at 2 to account for header
                url_column = row.get('URL', '').strip()
                response_format = (row.get('Response Format') or '').strip()
                contract_id = (row.get('Contract ID') or '').strip()

                # Skip empty URL columns
                if not url_column:
                    continue

                row_urls: List[str] = []
                for url_part in url_column.split():
                    url_part = url_part.strip()
                    if not url_part:
                        continue

                    # Validate URL
                    if not URLParser._validate_url(url=url_part):
                        raise ValueError(
                            f"step_10_download.py Error: Invalid URL at line {line_num}\n"
                            f"URL column contents: {url_column}\n"
                            f"Invalid URL: {url_part}"
                        )

                    row_urls.append(url_part)

                if row_urls:
                    rows.append((row_urls, response_format, contract_id))

        return rows

    @staticmethod
    def parse_csv(*, csv_path: str) -> List[str]:
        """
        Parse CSV file and extract valid URLs as a flat list (legacy shape,
        preserved for callers that do not need per-row routing). Delegates to
        parse_rows so validation semantics stay in one place.

        Args:
            csv_path: Path to the CSV file

        Returns:
            List of valid URLs

        Raises:
            ValueError: If a URL column contains invalid content
        """
        urls: List[str] = []
        for row_urls, _response_format, _contract_id in URLParser.parse_rows(csv_path=csv_path):
            urls.extend(row_urls)
        return urls
    
    @staticmethod
    def _validate_url(*, url: str) -> bool:
        """
        Validate that a string is a properly formed URL.
        
        Args:
            url: URL string to validate
            
        Returns:
            True if valid, False otherwise
        """
        try:
            result = urlparse(url)
            # Must have scheme (http/https) and netloc (domain)
            return all([result.scheme in ('http', 'https'), result.netloc])
        except Exception:
            return False
    
    @staticmethod
    def extract_urls_from_json(*, json_content: bytes, base_url: str) -> Set[str]:
        """
        Extract URLs from JSON content.
        
        Permissive approach: looks for any string value that appears to be a URL.
        Supports both absolute URLs (http://, https://) and relative paths.
        Filters out URLs from excluded domains.
        
        Args:
            json_content: Raw JSON content as bytes
            base_url: Base URL for resolving relative paths
            
        Returns:
            Set of discovered URLs (excluding filtered domains)
        """
        urls = set()
        
        try:
            data = json.loads(json_content)
        except json.JSONDecodeError as e:
            logging.warning(f"step_10_download.py Warning: Failed to parse JSON from {base_url}: {e}")
            return urls
        
        # Recursively extract URLs from the JSON structure
        URLParser._extract_urls_recursive(data=data, base_url=base_url, urls=urls)
        
        # Filter out excluded domains
        filtered_urls = set()
        excluded_count = 0
        for url in urls:
            if ExcludedDomains.is_excluded(url=url):
                excluded_count += 1
            else:
                filtered_urls.add(url)
        
        if excluded_count > 0:
            logging.info(f"Filtered {excluded_count} URL(s) from excluded domains in {base_url}")
        
        return filtered_urls
    
    @staticmethod
    def _extract_urls_recursive(*, data: Any, base_url: str, urls: Set[str]) -> None:
        """
        Recursively walk JSON structure and extract URL-like strings.
        
        Args:
            data: JSON data (dict, list, or primitive)
            base_url: Base URL for resolving relative paths
            urls: Set to accumulate discovered URLs (modified in place)
        """
        if isinstance(data, dict):
            for value in data.values():
                URLParser._extract_urls_recursive(data=value, base_url=base_url, urls=urls)
        
        elif isinstance(data, list):
            for item in data:
                URLParser._extract_urls_recursive(data=item, base_url=base_url, urls=urls)
        
        elif isinstance(data, str):
            # Check if the string looks like a URL
            url_candidate = data.strip()
            
            # Absolute URLs
            if url_candidate.startswith(('http://', 'https://')):
                urls.add(url_candidate)
            
            # Relative URLs starting with /
            elif url_candidate.startswith('/'):
                absolute_url = urljoin(base_url, url_candidate)
                urls.add(absolute_url)
            
            # Other relative paths (contains / but not ://)
            elif '/' in url_candidate and '://' not in url_candidate:
                absolute_url = urljoin(base_url, url_candidate)
                urls.add(absolute_url)


class ResponseFormat:
    """Routes a CSV row's 'Response Format' to a harvest mode (WI-1).

    "FHIR JSON" -> the FHIR Plan-Net harvester (probe /metadata, discriminate,
    query resource endpoints with Bundle pagination). Everything else -- blank,
    "Machine-readable JSON", or any label naming an *index* -- takes the legacy
    doc-crawl path BYTE-IDENTICALLY. A blank format defaults to doc-crawl so an
    older, unlabeled CSV keeps its exact prior behavior.
    """

    FHIR = "fhir"
    DOC_CRAWL = "doc-crawl"

    @staticmethod
    def route(*, response_format: str) -> str:
        norm = (response_format or "").strip().lower()
        # A row explicitly labeled as an INDEX of machine-readable files is a
        # doc-crawl seed even if the word "fhir" appears in the label.
        if "fhir" in norm and "index" not in norm:
            return ResponseFormat.FHIR
        return ResponseFormat.DOC_CRAWL


@dataclass
class FhirTarget:
    """The derived shape of a FHIR JSON row (WI-2 / WI-4).

    base_url:  the server base with any trailing `/metadata` or trailing
               Plan-Net-type segment stripped (a bare base is used as-is).
    probe_url: the URL to fetch for the CapabilityStatement -- `{base}/metadata`
               for a bare base or a base+type-segment, the URL itself when it
               already ends in `/metadata`, and the URL itself (as-is) when it
               points at a concrete document (so content-sniff can hand an
               index/url-list back to doc-crawl).
    explicit_endpoints: {ResourceType: url} when the row enumerated its endpoints
               (space-separated); these are AUTHORITATIVE for enumeration (WI-4).
    probe_is_document: True when probe_url is the row URL itself (a concrete doc),
               so a non-CapabilityStatement body is a doc-crawl candidate rather
               than a hard flag+skip.
    bare_base_fallback: set True at runtime (WI-2b) when the synthesized
               `{base}/metadata` probe 4xx'd and the harvester recovered by GETting
               the bare base itself; like probe_is_document, it makes a
               non-CapabilityStatement/non-Bundle body a doc-crawl candidate (a
               static index/url-list server that answers on the base, not /metadata)
               rather than a hard flag+skip.
    """

    base_url: str
    probe_url: str
    explicit_endpoints: Dict[str, str] = field(default_factory=dict)
    probe_is_document: bool = False
    bare_base_fallback: bool = False

    @staticmethod
    def _split(url: str) -> Tuple[Any, List[str]]:
        parsed = urlparse(url)
        segs = [s for s in parsed.path.split('/') if s]
        return parsed, segs

    @staticmethod
    def _rebuild(parsed, segs: List[str], *, trailing_slash: bool = False) -> str:
        path = '/' + '/'.join(segs)
        if trailing_slash and not path.endswith('/'):
            path += '/'
        return urlunparse(parsed._replace(path=path, query='', fragment=''))

    @staticmethod
    def derive(*, urls: List[str], metadata_suffix: str = "metadata") -> "FhirTarget":
        suffix = metadata_suffix.strip('/').lower() or "metadata"

        # Multi-URL row: an explicit endpoint list. The base is the common parent
        # (first URL minus its trailing resource-type segment); each URL's last
        # segment names a resource type.
        if len(urls) > 1:
            explicit: Dict[str, str] = {}
            for u in urls:
                _p, segs = FhirTarget._split(u)
                if not segs:
                    continue
                canon = _PLAN_NET_BY_LOWER.get(segs[-1].lower())
                if canon:
                    explicit[canon] = u
            parsed0, segs0 = FhirTarget._split(urls[0])
            base = FhirTarget._rebuild(parsed0, segs0[:-1]) if segs0 else urls[0]
            probe = base.rstrip('/') + '/' + suffix
            return FhirTarget(base_url=base.rstrip('/'), probe_url=probe,
                              explicit_endpoints=explicit)

        url = urls[0]
        parsed, segs = FhirTarget._split(url)
        last = segs[-1].lower() if segs else ''

        # Already the metadata endpoint -> probe it as-is; base drops it.
        if last == suffix:
            base = FhirTarget._rebuild(parsed, segs[:-1])
            return FhirTarget(base_url=base.rstrip('/'), probe_url=url)

        # Trailing Plan-Net resource-type segment -> base drops it, probe /metadata.
        if last in _PLAN_NET_BY_LOWER:
            base = FhirTarget._rebuild(parsed, segs[:-1]).rstrip('/')
            return FhirTarget(base_url=base, probe_url=base + '/' + suffix)

        # A concrete document (last segment carries a file extension, e.g.
        # index.json / ProvidorUrlIndex.json) -> probe the URL itself and let
        # content-sniff route it (Bundle -> store, url-list -> doc-crawl).
        if '.' in (segs[-1] if segs else ''):
            return FhirTarget(base_url=url, probe_url=url, probe_is_document=True)

        # Bare base -> probe {base}/metadata (the load-bearing append: bare FHIR
        # bases 400 without it).
        base = url.rstrip('/')
        return FhirTarget(base_url=base, probe_url=base + '/' + suffix)


@dataclass
class PlanNetVerdict:
    """Result of the WI-3 discriminator: whether a CapabilityStatement describes a
    PUBLIC Plan-Net directory, the reason, and the advertised search-enabled type
    set (reused by enumeration so the two never disagree)."""

    is_plan_net: bool
    reason: str
    search_types: Set[str] = field(default_factory=set)


class PlanNetDiscriminator:
    """Pure, negative-tested classifier for a FHIR CapabilityStatement (WI-3).

    STRICT and fail-closed: any single patient-access clinical resource type, or
    an auth-mandating security stanza, is a NEGATIVE OVERRIDE that WINS over every
    positive signal -- the server is treated as NOT a public Plan-Net directory
    and is flagged + skipped with ZERO resource GETs (the crawler must never even
    attempt to read from a clinical/authn API). Only after those overrides clear
    does a positive signal (Plan-Net IG citation, or the full Plan-Net search set)
    make it a directory. This is deliberately conservative: a false "not Plan-Net"
    only skips a source; a false "Plan-Net" would GET from the wrong kind of API.
    """

    @staticmethod
    def _security_requires_auth(rest_entry: dict) -> bool:
        """STRICT (N5): a public Plan-Net directory advertises NO auth. Treat as
        auth-required any SMART/OAuth `oauth-uris` security extension, or any
        declared security.service coding that is not an explicitly-open code
        (e.g. `cors`), or oauth/smart in the service text."""
        sec = rest_entry.get('security') or {}
        # The standard SMART well-known endpoints declared as a security extension.
        for ext in (sec.get('extension') or []):
            if isinstance(ext, dict) and 'oauth-uris' in (ext.get('url') or '').lower():
                return True
        for svc in (sec.get('service') or []):
            for coding in (svc.get('coding') or []):
                code = (coding.get('code') or '').strip().lower()
                # Any declared, non-open auth mechanism (OAuth, SMART-on-FHIR,
                # Basic, Kerberos, Certificates, or anything unrecognized) -> auth.
                if code and code not in _SECURITY_OPEN_CODES:
                    return True
            text = (svc.get('text') or '').lower()
            if 'oauth' in text or 'smart' in text:
                return True
        return False

    @staticmethod
    def classify(*, capability_statement: Any) -> PlanNetVerdict:
        if not isinstance(capability_statement, dict):
            return PlanNetVerdict(False, "not-a-capabilitystatement")
        if capability_statement.get('resourceType') != 'CapabilityStatement':
            return PlanNetVerdict(False, "not-a-capabilitystatement")

        rest = capability_statement.get('rest') or []
        resource_types: Set[str] = set()
        search_types: Set[str] = set()
        auth_required = False

        for entry in rest:
            if not isinstance(entry, dict):
                continue
            if PlanNetDiscriminator._security_requires_auth(entry):
                auth_required = True
            for res in (entry.get('resource') or []):
                rt = res.get('type')
                if not rt:
                    continue
                resource_types.add(rt)
                interactions = {i.get('code') for i in (res.get('interaction') or [])}
                if 'search-type' in interactions:
                    search_types.add(rt)

        # --- NEGATIVE OVERRIDES (win over any positive signal) ---------------
        clinical = resource_types & CLINICAL_RESOURCE_TYPES
        if clinical:
            return PlanNetVerdict(
                False, "clinical-types:" + ",".join(sorted(clinical)), search_types)
        if auth_required:
            return PlanNetVerdict(False, "auth-required", search_types)

        # --- POSITIVE SIGNALS ------------------------------------------------
        igs: List[str] = []
        igs += capability_statement.get('instantiates') or []
        ig_val = capability_statement.get('implementationGuide')
        if isinstance(ig_val, list):
            igs += ig_val
        elif isinstance(ig_val, str):
            igs.append(ig_val)
        ig_blob = " ".join(igs).lower()
        if 'davinci-pdex-plan-net' in ig_blob or 'plan-net' in ig_blob or 'plannet' in ig_blob:
            return PlanNetVerdict(True, "cites-plannet-ig", search_types)

        if PLAN_NET_REQUIRED_SEARCH <= search_types:
            return PlanNetVerdict(True, "advertises-plannet-search-set", search_types)

        return PlanNetVerdict(False, "not-plannet-no-ig-no-search-set", search_types)


# Per-component filesystem name limit (NAME_MAX). 255 bytes on ext4/xfs/overlayfs
# (the Fargate task volume). A doc-crawl link extracted from a hostile/broken index
# can carry a path segment far longer than this (e.g. a full paragraph of website
# prose mis-encoded as a filename); composing it and touching the filesystem raises
# OSError(ENAMETOOLONG, errno 36). We reject such segments at composition time so
# the per-URL catch sites skip+continue instead of one bad link aborting the whole
# multi-host harvest.
MAX_PATH_SEGMENT_BYTES = 255


class UnsafePathError(Exception):
    """A URL composed to a filesystem path that cannot be safely/writably created:
    it escapes the output root (path traversal via `..`, an absolute/separator-
    bearing segment, or a resolved path outside the root), or it carries a segment
    longer than the filesystem's per-component limit (NAME_MAX). Callers fail-closed
    per-URL: log + continue, never crash."""


class FileSystemManager:
    """Manages filesystem operations for downloaded files."""

    @staticmethod
    def _is_within(*, root: Path, dest: Path) -> bool:
        """True iff `dest` resolves to a location at or under `root`. Used as the
        belt-and-suspenders containment check after per-segment rejection."""
        try:
            rp = Path(root).resolve()
            dp = Path(dest).resolve()
        except (OSError, RuntimeError):
            return False
        return dp == rp or dp.is_relative_to(rp)

    @staticmethod
    def url_to_filepath(*, url: str, output_dir: str) -> Path:
        """
        Convert URL to local filesystem path.

        Preserves the exact URL structure without adding extensions.

        SECURITY (C1): Phase-2 URLs are extracted from fetched HOSTILE JSON and
        added verbatim, so the URL path is attacker-controlled. Every derived
        segment is rejected if it is empty, `.`/`..`, absolute, or carries a path
        separator, and the composed destination is confined under `output_dir`.
        A violation raises UnsafePathError (caller logs + continues); this runs
        BEFORE any fetch, unlink, or convert pass touches the path.

        Args:
            url: URL to convert
            output_dir: Root output directory

        Returns:
            Path object for the local file

        Raises:
            UnsafePathError: if the URL would escape the output root.
        """
        parsed = urlparse(url)

        # Start with domain, then the URL path components.
        segments = [parsed.netloc]
        url_path = parsed.path.lstrip('/')

        if not url_path or url_path.endswith('/'):
            # URL ends with slash or has no path - use index.json
            if url_path:
                segments.extend(url_path.rstrip('/').split('/'))
            segments.append('index.json')
        else:
            # URL has a path - use it as-is (do not add extensions)
            segments.extend(url_path.split('/'))

        # C1: reject any traversal / absolute / separator / empty / null segment
        # BEFORE it is composed into a write path.
        for seg in segments:
            if (seg in ('', '.', '..')
                    or seg.startswith(('/', '\\'))
                    or '/' in seg or '\\' in seg or '\x00' in seg):
                raise UnsafePathError(
                    f"refusing unsafe path segment {seg!r} derived from URL {url!r}")
            # NAME_MAX: an over-long segment is un-storable -- creating/writing it
            # would raise OSError(ENAMETOOLONG). Reject here so the per-URL catch
            # skips it, rather than letting the OSError escape to the fatal handler
            # and abort every other host's harvest.
            if len(seg.encode('utf-8', 'surrogatepass')) > MAX_PATH_SEGMENT_BYTES:
                raise UnsafePathError(
                    f"refusing un-storable path segment ({len(seg)} chars > "
                    f"{MAX_PATH_SEGMENT_BYTES}-byte NAME_MAX) derived from URL {url!r}")

        root = Path(output_dir)
        dest = root.joinpath(*segments)

        # C1 belt-and-suspenders: the resolved destination MUST stay under root.
        if not FileSystemManager._is_within(root=root, dest=dest):
            raise UnsafePathError(
                f"refusing path outside output root: {url!r} -> {dest}")

        return dest
    
    @staticmethod
    def is_file_fresh(*, filepath: Path, freshness_days: int) -> bool:
        """
        Check if a file exists and is fresh (recent enough).
        
        Args:
            filepath: Path to the file
            freshness_days: Number of days to consider fresh
            
        Returns:
            True if file exists and is fresh, False otherwise
        """
        if not filepath.exists():
            return False
        
        # Get file modification time
        mtime = datetime.fromtimestamp(filepath.stat().st_mtime)
        
        # Check if it's fresh enough
        threshold = datetime.now() - timedelta(days=freshness_days)
        
        return mtime > threshold
    
    @staticmethod
    def ensure_directory_exists(*, filepath: Path) -> None:
        """
        Create parent directories for a file path if they don't exist.
        
        Handles the case where a path component exists as a file but needs to be a directory.
        In this case, the file is moved to index.json within a directory of that name.
        
        Args:
            filepath: Path to the file (directories will be created for parent)
        """
        parent = filepath.parent
        
        # Collect all path components that need to exist as directories
        path_components = []
        current = parent
        while current != current.parent:  # Stop at root
            path_components.insert(0, current)
            current = current.parent
        
        # Check each component - convert files to directories if needed
        for component_path in path_components:
            if component_path.exists() and component_path.is_file():
                # This path exists as a file but needs to be a directory
                # Move the file to index.json inside a directory of the same name
                logging.warning(
                    f"step_10_download.py Warning: Converting file to directory: {component_path}"
                )
                
                # Read the existing file content
                content = component_path.read_bytes()
                
                # Remove the file
                component_path.unlink()
                
                # Create as directory
                component_path.mkdir(parents=True, exist_ok=True)
                
                # Save content as index.json
                index_file = component_path / 'index.json'
                index_file.write_bytes(content)
                
                logging.info(f"  Moved to: {index_file}")
            elif not component_path.exists():
                # Create the directory if it doesn't exist
                component_path.mkdir(parents=True, exist_ok=True)
    
    @staticmethod
    def save_content(*, filepath: Path, content: bytes) -> None:
        """
        Save content to a file exactly as received (binary mode).
        
        Handles the case where filepath exists as a directory (saves to index.json inside).
        
        Args:
            filepath: Path where content should be saved
            content: Raw bytes to save
        """
        # If the target path exists as a directory, save to index.json inside it
        if filepath.exists() and filepath.is_dir():
            logging.warning(
                f"step_10_download.py Warning: Path exists as directory, saving to index.json: {filepath}"
            )
            filepath = filepath / 'index.json'
        
        with open(filepath, 'wb') as f:
            f.write(content)


class URLNormalizer:
    """Enforces the spec's 'use HTTPS whenever specified' as a fail-closed rule."""

    @staticmethod
    def to_https(*, url: str) -> Optional[str]:
        """
        Normalize an extracted/seed URL to https, or return None (refuse) if it
        cannot be. https:// is used as-is; http:// is UPGRADED to https:// (the
        hardened fetcher is https-only, so a plaintext target would be refused
        anyway); any other scheme is refused. The caller logs the refusal and
        continues (a bad target never halts the run).
        """
        parsed = urlparse(url)
        if parsed.scheme == "https":
            return url
        if parsed.scheme == "http":
            return urlunparse(parsed._replace(scheme="https"))
        return None


class PolitenessGate:
    """
    Per-host politeness: serialize requests to a host and enforce a minimum delay
    between them, so the crawler does not hammer any single payer origin.

    Thread-safe (HARVEST_HOST_WORKERS>1): each host has its OWN lock, so requests
    to the SAME host serialize and observe the inter-request spacing exactly as in
    a single-threaded run, while requests to DIFFERENT hosts proceed concurrently
    (the per-host sleep is never held under the shared guard). The host-parallel
    harvest additionally routes each host to a single worker, so same-host
    contention here is nil -- the per-host lock is a correctness backstop, not a
    hot path. With one worker the timing math is identical to the prior version.
    """

    def __init__(self, *, delay_seconds: float = 1.0, sleep=time.sleep,
                 clock=time.monotonic):
        self._delay = max(0.0, delay_seconds)
        self._last: dict = {}
        self._sleep = sleep
        self._clock = clock
        self._guard = threading.Lock()      # protects _last / _hlocks mutation
        self._hlocks: dict = {}             # host -> per-host Lock

    def _host_lock(self, host: str) -> threading.Lock:
        with self._guard:
            lock = self._hlocks.get(host)
            if lock is None:
                lock = threading.Lock()
                self._hlocks[host] = lock
            return lock

    def wait(self, *, host: str) -> None:
        if self._delay <= 0 or not host:
            with self._guard:
                self._last[host] = self._clock()
            return
        # Per-host lock so same-host requests serialize (and space out) without
        # blocking other hosts; the sleep happens OUTSIDE the shared guard.
        with self._host_lock(host):
            now = self._clock()
            last = self._last.get(host)
            if last is not None:
                elapsed = now - last
                if elapsed < self._delay:
                    self._sleep(self._delay - elapsed)
            self._last[host] = self._clock()


class Downloader:
    """Handles downloads via the hardened, SSRF-safe fetcher (streams to file)."""

    @staticmethod
    def download_to_file(*, url: str, filepath: Path, fetcher: HardenedPayerFetcher,
                         politeness: "PolitenessGate" = None) -> Tuple[bool, Optional[str]]:
        """
        Fetch `url` into `filepath` via the hardened fetcher. The fetcher follows
        redirects (re-validating each hop), enforces the byte ceiling mid-stream,
        and atomically publishes the completed file. Retry/backoff for transient
        failures happens inside the fetcher.

        Returns (success, error_message). A failure -- unreachable, oversize, or
        an SSRF/scheme refusal -- is logged and the run continues (never halts).
        """
        # Fail-closed https normalization: http -> https upgrade, else refuse.
        normalized = URLNormalizer.to_https(url=url)
        if normalized is None:
            msg = f"step_10_download.py Refused (non-http(s) scheme): {url}"
            logging.error(msg)
            return False, msg

        # Preserve the prior save_content behavior: if the target path already
        # exists as a directory, write into index.json inside it.
        dest = filepath
        if dest.exists() and dest.is_dir():
            logging.warning(
                f"step_10_download.py Warning: Path exists as directory, saving to index.json: {dest}"
            )
            dest = dest / "index.json"

        if politeness is not None:
            host = urlparse(normalized).hostname or ""
            politeness.wait(host=host)

        try:
            fetcher.fetch_to_file(url=normalized, dest_path=dest)
            logging.info(f"Downloading: {url}")
            return True, None
        except UnsafeTargetError as e:
            # SSRF / scheme / port refusal -- fail-closed, logged, run continues.
            msg = f"step_10_download.py Refused (unsafe target): {url} - {e}"
            logging.error(msg)
            return False, msg
        except OversizeError as e:
            msg = f"step_10_download.py Refused (oversize): {url} - {e}"
            logging.error(msg)
            return False, msg
        except FetchError as e:
            msg = f"step_10_download.py Error downloading {url}: {e}"
            logging.error(f"Failed: {url} - {msg}")
            return False, msg


class DataQualityReport:
    """Single-writer, idempotent per-run report of rows labeled "FHIR JSON" that
    turned out NOT to be public Plan-Net directories, each with a reason code (the
    NEW deliverable). Rows accumulate in memory during the run and are written
    ONCE at the end, so a re-run truncate-rewrites deterministically. It lives
    under the reserved `_harvest/` dir (skipped by iter_mirror_files, gitignored
    under the raw root) and holds NO PII -- URLs and reason codes only.
    """

    # url/probe_url/reason_code/detail are the original invariant (URLs + reason
    # codes only, NO PII). source_host/timestamp/http_status/contract_id were added
    # so the operator can chase a payer: which host, when, what HTTP status, and the
    # HPMS contract id from the seed. source_host is derived from `url`, timestamp
    # from the injected clock, contract_id from the per-thread harvest context; only
    # http_status is passed explicitly (and only where a status is actually known).
    COLUMNS = ["url", "probe_url", "reason_code", "detail",
               "source_host", "timestamp", "http_status", "contract_id"]
    # Canonical single-writer key (unsharded runs, and the merge target). In a
    # sharded AWS Batch ARRAY run the 16 children would all write this one key and
    # clobber one another (last-writer-wins => 15/16 of the payer-chase rows lost),
    # so each child writes its OWN per-index key under DQ_SHARDS_DIR instead; a
    # post-run merge folds them back into REL_PATH. Mirrors how Step 20/30 reports
    # are per-shard under `_shards/` (see mirror_paths.iter_mirror_rel_paths).
    REL_PATH = "_harvest/data_quality_report.csv"
    DQ_SHARDS_DIR = "_harvest/_dq_shards"

    @staticmethod
    def resolve_rel_path() -> str:
        """The DQ report rel_path for THIS process: the canonical REL_PATH normally,
        or a per-index shard key `_harvest/_dq_shards/data_quality_report.<i>.csv`
        when running as a Batch array shard (SHARD_PREFIX set + a valid array index),
        matching go.py's array-mode seed selection so shard reports never collide."""
        prefix = os.getenv("SHARD_PREFIX")
        index = os.getenv("AWS_BATCH_JOB_ARRAY_INDEX")
        if prefix and index is not None:
            try:
                int(index)
            except ValueError:
                return DataQualityReport.REL_PATH
            return f"{DataQualityReport.DQ_SHARDS_DIR}/data_quality_report.{index}.csv"
        return DataQualityReport.REL_PATH

    @staticmethod
    def _csv_safe(value: Any) -> str:
        """N1: neutralize CSV formula injection. A cell whose value begins with
        `= + - @` (or a leading tab / CR, which some spreadsheets also treat as a
        formula lead-in) is prefixed with a single quote so opening the report in
        Excel/Sheets cannot execute it. Also strips embedded control chars so a
        hostile URL cannot smuggle newlines into the CSV."""
        s = _CONTROL_CHARS_RE.sub("", str(value))
        if s and s[0] in ("=", "+", "-", "@"):
            return "'" + s
        return s

    def __init__(self, *, now=None):
        self._rows: List[dict] = []
        self._lock = threading.Lock()  # add() is multi-producer under host-parallel
        # Per-thread harvest context so `contract_id` flows to add() without
        # threading it through ~20 call sites. thread-local because one shared
        # harvester services DISTINCT hosts on DISTINCT worker threads under
        # HARVEST_HOST_WORKERS>1 -- a plain attribute would cross-contaminate.
        self._ctx = threading.local()
        # Injectable clock (returns the timestamp string) so the resume/idempotency
        # tests stay deterministic; production uses real UTC wall-clock. Introducing
        # a timestamp DELIBERATELY breaks byte-identical-across-different-runs (the
        # operator wants to know WHEN a URL failed); within-run and across-resume
        # determinism is preserved because a row is stamped ONCE at add() time and
        # the replay path carries the original timestamp through.
        self._now = now or (lambda: datetime.now(timezone.utc).isoformat())
        # Where THIS process writes its report -- per-shard in an array run so the
        # 16 children don't clobber the single canonical key (merged post-run).
        self._rel_path = self.resolve_rel_path()

    def set_context(self, *, contract_id: str = "") -> None:
        """Set the current thread's harvest context. Call once at the top of a
        source's harvest so every add() on this thread inherits its contract_id."""
        self._ctx.contract_id = contract_id or ""

    def _ctx_contract_id(self) -> str:
        return getattr(self._ctx, "contract_id", "")

    def add(self, *, url: str, probe_url: str, reason_code: str, detail: str = "",
            http_status=None, source_host=None, contract_id=None,
            timestamp=None) -> None:
        # Derive the enrichment columns unless the caller supplied them (the resume
        # replay passes the ORIGINAL stored values so a resumed report matches an
        # uninterrupted one exactly). `None` means "derive"; "" is a real value kept
        # as-is (e.g. an unparseable URL has no host).
        host = source_host if source_host is not None else (urlparse(url).hostname or "")
        ts = timestamp if timestamp is not None else self._now()
        cid = contract_id if contract_id is not None else self._ctx_contract_id()
        with self._lock:
            self._rows.append({
                "url": url, "probe_url": probe_url,
                "reason_code": reason_code, "detail": detail,
                "source_host": host, "timestamp": ts,
                "http_status": "" if http_status is None else http_status,
                "contract_id": cid,
            })

    @property
    def rows(self) -> List[dict]:
        return list(self._rows)

    def _render_csv(self) -> bytes:
        """Render the report to CSV bytes ONCE so the local file and the S3 mirror
        are byte-identical. csv writes CRLF line terminators; kept as-is."""
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=self.COLUMNS)
        writer.writeheader()
        for row in self._rows:
            writer.writerow({k: self._csv_safe(row.get(k, "")) for k in self.COLUMNS})
        return buf.getvalue().encode("utf-8")

    def write(self, *, output_dir: str, raw_backend=None) -> Optional[Path]:
        """Truncate-and-write the report to local disk AND (when given) mirror it to
        the raw backend so it SURVIVES a Fargate run -- previously it was written to
        the container's ephemeral disk only and discarded on exit. No-op (and removes
        any stale report on BOTH layers) when no rows were flagged, so a clean run
        leaves no misleading file in S3 either."""
        path = Path(output_dir) / self._rel_path
        if not self._rows:
            # A clean run must not leave a stale (now false) report behind -- locally
            # or in the raw bucket (S3Backend.delete is idempotent).
            try:
                path.unlink()
            except FileNotFoundError:
                pass
            if raw_backend is not None:
                raw_backend.delete(rel_path=self._rel_path)
            return None
        data = self._render_csv()
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "wb") as f:
            f.write(data)
        if raw_backend is not None:
            raw_backend.write(rel_path=self._rel_path, data=data)
        logging.info(f"Data-quality report: {len(self._rows)} flagged row(s) -> {path}")
        return path


@dataclass
class _HarvestCheckpoint:
    """Per-source resume sidecar (WI-A4). Records, per resource type, how far a
    pagination chain got so an OS-killed harvest resumes at page K+1 instead of
    restarting page 1. It lives under the reserved `_harvest/_checkpoint/` dir
    (excluded by iter_mirror_files, gitignored under the raw root) and holds NO PII
    -- URLs, page indices, sha256/byte counts only. Content carries NO wall-clock:
    freshness is judged by the file's mtime (FileSystemManager.is_file_fresh reusing
    DOWNLOAD_FRESHNESS_DAYS), so a load->save round-trip is byte-stable.

    Schema:
      { base_url, fingerprint, consumed_bytes: int, endpoints: {rt: url},
        progress: {rt: {done: bool, last_page_index: int,
                        next_url: str|null, files: [<6-key page record>...],
                        dq_rows: [<data-quality row>...]}} }

    `consumed_bytes` (the cumulative source bytes charged so far) and each
    resource's `dq_rows` (the exact rows DataQualityReport.add stored while that
    resource paginated) are the cross-invocation accounting state a resume must
    restore: without them a SIGKILL (which bypasses the run's `finally` DQ write)
    would drop a done resource's DQ row and reset the byte budget, so a resumed
    run would diverge from an uninterrupted one. Both keys are additive: a
    checkpoint written before this schema loads with consumed_bytes=0 and each
    resource's dq_rows=[] (no crash), reproducing the prior behavior.
    """

    path: Path
    base_url: str
    fingerprint: str
    endpoints: Dict[str, str]
    progress: Dict[str, dict] = field(default_factory=dict)
    consumed_bytes: int = 0
    # Fargate-retry resume: when the raw layer is S3 (RAW_BACKEND=s3), the sidecar
    # is ALSO mirrored to the raw bucket at `rel_path` so an attempt-2 container on
    # fresh ephemeral disk can rehydrate it. None/empty => local-only (unchanged).
    backend: Any = None
    rel_path: Optional[str] = None

    @staticmethod
    def compute_fingerprint(*, endpoints: Dict[str, str], page_count: int) -> str:
        """sha256 over the sorted endpoint set AND the page_count seed. A change to
        either (e.g. a re-classification that alters the endpoints, or a new
        FHIR_PAGE_COUNT) mismatches the checkpoint -> the source restarts fresh."""
        payload = json.dumps(
            {"endpoints": sorted(endpoints.items()), "page_count": int(page_count)},
            sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    @classmethod
    def load(cls, *, path: Path, backend=None,
             rel_path: Optional[str] = None) -> Optional["_HarvestCheckpoint"]:
        """Load a checkpoint, or return None on a missing / unreadable / corrupt /
        schema-incomplete file (never raises -- a bad checkpoint just means 'no
        resume', i.e. a fresh restart). `backend`/`rel_path` are carried onto the
        returned object so its subsequent save()/delete() mirror to the raw
        backend (S3) as well as local disk."""
        path = Path(path)
        try:
            data = json.loads(path.read_bytes())
        except (OSError, json.JSONDecodeError, ValueError, RecursionError):
            return None
        if not isinstance(data, dict):
            return None
        try:
            return cls(
                path=path,
                base_url=data["base_url"],
                fingerprint=data["fingerprint"],
                endpoints=dict(data.get("endpoints") or {}),
                progress=dict(data.get("progress") or {}),
                # Additive accounting state: a pre-schema checkpoint has no
                # consumed_bytes -> treat as 0 (never raise).
                consumed_bytes=int(data.get("consumed_bytes") or 0),
                backend=backend,
                rel_path=rel_path,
            )
        except (KeyError, TypeError, ValueError):
            return None

    def record(self, *, resource_type: str, done: bool, last_page_index: int,
               next_url: Optional[str], files: List[dict],
               dq_rows: Optional[List[dict]] = None) -> None:
        self.progress[resource_type] = {
            "done": bool(done),
            "last_page_index": int(last_page_index),
            "next_url": next_url,
            "files": [dict(f) for f in files],
            # The DQ rows this resource emitted (URL + reason_code + detail; NO
            # PII). Persisted so a done+skipped resource can REPLAY its rows on
            # resume -- a SIGKILL never lets the run's `finally` DQ write happen.
            "dq_rows": [dict(r) for r in (dq_rows or [])],
        }

    def _to_dict(self) -> dict:
        return {
            "base_url": self.base_url,
            "fingerprint": self.fingerprint,
            "consumed_bytes": int(self.consumed_bytes),
            "endpoints": self.endpoints,
            "progress": self.progress,
        }

    def save(self) -> None:
        """Atomically persist (tmp write + os.replace) so a mid-write failure leaves
        the prior checkpoint intact; a clean write leaves the new one. Deterministic
        (sorted keys, no wall-clock) for a byte-stable round-trip. When a raw backend
        is attached (RAW_BACKEND=s3) the SAME bytes are mirrored to S3 -- a single
        versioned put_object is atomic per key, so the tmp-rename dance is local-only."""
        payload = json.dumps(self._to_dict(), indent=2, sort_keys=True)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(self.path.name + ".tmp")
        tmp.write_text(payload, encoding="utf-8")
        os.replace(tmp, self.path)
        if self.backend is not None and self.rel_path:
            self.backend.write(rel_path=self.rel_path, data=payload.encode("utf-8"))

    def delete(self) -> None:
        """Remove the checkpoint (ignore an already-absent file) from local disk and,
        when attached, from the raw backend (S3) so a completed source is not
        rehydrated on a later Fargate retry."""
        try:
            self.path.unlink()
        except FileNotFoundError:
            pass
        if self.backend is not None and self.rel_path:
            self.backend.delete(rel_path=self.rel_path)


class FhirHarvester:
    """FHIR Plan-Net harvest mode (WI-2..WI-7).

    For a "FHIR JSON" row: derive the base, probe `{base}/metadata` via the SAME
    hardened fetcher, content-sniff the result, and -- only for a CapabilityStatement
    the STRICT discriminator accepts as a public Plan-Net directory -- enumerate the
    advertised (or row-explicit) Plan-Net resource endpoints and QUERY each with
    safe, same-host Bundle `next` pagination, writing deterministic pages that
    Step 20/30 then classify + split unchanged. Anything else is flagged in the
    data-quality report and skipped with ZERO resource GETs; a mislabeled url-list
    / index document is handed back to the doc-crawl.
    """

    def __init__(self, *, output_dir: str, fetcher: HardenedPayerFetcher,
                 config: "FhirConfig", dq_report: "DataQualityReport",
                 freshness_days: int, politeness: "PolitenessGate" = None,
                 raw_backend=None):
        self._output_dir = output_dir
        # F1: the harvester fetches ONLY untrusted FHIR content (metadata probe +
        # Bundle pages). Give it its OWN hardened-fetcher instance with a much
        # smaller per-body cap so a hostile 512 MiB / deeply-nested page cannot
        # reach json.loads and OOM the run. The frozen hardened_fetch_payer.py
        # module is NOT modified -- this is a SECOND instance that copies the
        # injected transport seams (resolver / connection_factory / clock) so
        # tests and production behave identically.
        self._fetcher = self._capped_fetcher(
            base=fetcher, max_bytes=config.max_page_bytes)
        self._config = config
        self._dq = dq_report
        self._freshness_days = freshness_days
        self._politeness = politeness
        self._raw_backend = raw_backend
        # Per-thread current-source context (the seed's contract id) so the manifest
        # can record it without threading contract_id through the harvest call chain.
        # thread-local: one shared harvester services distinct hosts on distinct
        # worker threads under HARVEST_HOST_WORKERS>1.
        self._row_ctx = threading.local()
        # N4: cumulative bytes written for the source currently being harvested
        # (reset at the start of each source); harvest stops when the budget is hit.
        self._budget_left = config.max_source_bytes

    @staticmethod
    def _capped_fetcher(*, base: HardenedPayerFetcher,
                        max_bytes: int) -> HardenedPayerFetcher:
        """Clone `base` into a second HardenedPayerFetcher with a smaller
        max_download_bytes, preserving every other setting AND the injected
        transport seams. Reads only attributes set in the frozen module's
        __init__; it does not modify that module (F1)."""
        return HardenedPayerFetcher(
            resolver=base._resolver, clock=base._clock,
            connect_timeout=base._connect_timeout, read_timeout=base._read_timeout,
            total_deadline=base._total_deadline, max_download_bytes=max_bytes,
            max_redirects=base._max_redirects, max_retries=base._max_retries,
            user_agent=base._user_agent, connection_factory=base._connection_factory)

    # -- public entry ---------------------------------------------------------
    def harvest_row(self, *, urls: List[str], contract_id: str = "") -> List[str]:
        """Harvest one FHIR JSON row. Returns a list of URLs to DEFER to the
        doc-crawl (a mislabeled index/url-list), or [] when the row was harvested
        or flagged+skipped. `contract_id` is the seed's HPMS Contract ID, recorded
        on any data-quality rows and in the manifest so a flagged URL can be traced
        back to the payer."""
        # Publish this source's contract id to (a) the DQ report, so every add() on
        # this thread inherits it, and (b) this harvester's per-thread context, read
        # by _write_manifest. Set FIRST so even an immediate flag+return carries it.
        self._dq.set_context(contract_id=contract_id)
        self._row_ctx.contract_id = contract_id or ""
        target = FhirTarget.derive(
            urls=urls, metadata_suffix=self._config.metadata_suffix)

        # PO ruling: a non-:443 FHIR base is flagged+skipped for v1 (do NOT relax
        # the :443-only guard). Detect it precisely here for a clear reason code
        # rather than letting it surface as a generic unsafe-target.
        try:
            probe_port = urlparse(target.probe_url).port
        except ValueError:
            probe_port = None
            self._dq.add(url=urls[0], probe_url=target.probe_url,
                         reason_code="malformed-url", detail="unparseable port")
            return []
        if probe_port not in (None, 443):
            logging.error(f"Refused (non-:443 FHIR base): {target.probe_url}")
            self._dq.add(url=urls[0], probe_url=target.probe_url,
                         reason_code="non-443-port", detail=f"port {probe_port}")
            return []

        # Fargate-retry resume: rehydrate a fresh S3-mirrored checkpoint to local
        # disk BEFORE the freshness/resume gates read it, so an attempt-2 container
        # on fresh ephemeral disk resumes an in-flight source instead of restarting
        # page 1. No-op under RAW_BACKEND=local or when a local sidecar exists.
        self._hydrate_checkpoint(base_url=target.base_url)

        # WI-7 freshness: skip the whole source if its manifest is still fresh. A
        # fresh manifest means a prior harvest completed, so any leftover checkpoint
        # is a stray -- drop the sidecar (local + S3 mirror) only (the pages are
        # valid, referenced by the manifest; never scoped-delete them here).
        manifest_path = self._manifest_path(base_url=target.base_url)
        if FileSystemManager.is_file_fresh(
                filepath=manifest_path, freshness_days=self._freshness_days):
            logging.info(f"FHIR source fresh, skipping: {target.base_url}")
            self._delete_checkpoint(base_url=target.base_url)
            return []

        # Probe the CapabilityStatement (or document) via the hardened fetcher.
        probe_bytes = self._probe(target=target, urls=urls)
        if probe_bytes is None:
            return []  # already flagged in the data-quality report

        try:
            doc = json.loads(probe_bytes)
        except (json.JSONDecodeError, ValueError, RecursionError, MemoryError) as e:
            # F1 secondary: a hostile/oversize-nested body can raise RecursionError
            # (or MemoryError) rather than a clean decode error; flag + skip either
            # way instead of letting it abort the run.
            logging.warning(f"FHIR probe unparseable: {_sanitize_log(target.probe_url)}: {e}")
            self._dq.add(url=urls[0], probe_url=target.probe_url,
                         reason_code="metadata-non-json", detail=str(e))
            return []

        rt = doc.get("resourceType") if isinstance(doc, dict) else None

        # -- content-sniff precedence (PO ruling) -----------------------------
        if rt == "CapabilityStatement":
            return self._harvest_capability(target=target, cs=doc, urls=urls)
        if rt == "Bundle":
            return self._harvest_bundle(target=target, urls=urls)
        if target.probe_is_document or target.bare_base_fallback:
            # Either a "FHIR JSON"-labeled concrete document, or a bare base whose
            # /metadata 4xx'd and answered on the base itself (WI-2b recovery):
            # neither a CapabilityStatement nor a Bundle -> it is a url-list / index,
            # so defer the base/URL to the doc-crawl (recovers static-index payers).
            logging.info(
                f"FHIR-labeled document is not a directory; deferring to doc-crawl: {urls}")
            return list(urls)
        # A bare/type-segment/metadata probe that returns non-CS, non-Bundle JSON
        # is not a directory endpoint (WI-2 AC): flag + skip, zero resource GETs.
        self._dq.add(url=urls[0], probe_url=target.probe_url,
                     reason_code="metadata-not-capabilitystatement",
                     detail=f"resourceType={rt}")
        return []

    # -- probe ----------------------------------------------------------------
    def _probe(self, *, target: "FhirTarget", urls: List[str]) -> Optional[bytes]:
        """Fetch the probe URL to a scratch file and return its bytes, or None
        (flagged) on any refusal/unreachability. ZERO resource GETs happen here."""
        scratch = Path(self._output_dir) / "_harvest" / "_probe" / (
            self._safe_name(base_url=target.base_url) + ".json")
        try:
            result = self._fetch(url=target.probe_url, dest=scratch)
        except UnsafeTargetError as e:
            logging.error(f"Refused (unsafe FHIR probe target): {_sanitize_log(target.probe_url)} - {e}")
            self._dq.add(url=urls[0], probe_url=target.probe_url,
                         reason_code="unsafe-target", detail=str(e))
            return None
        except OversizeError as e:
            self._dq.add(url=urls[0], probe_url=target.probe_url,
                         reason_code="metadata-oversize", detail=str(e))
            return None
        except FetchError as e:
            # 4xx (incl. 400/401/403), redirect exhaustion, or transient-exhausted.
            reason = "metadata-unreachable"
            msg = str(e)
            if "401" in msg or "403" in msg:
                reason = "auth-gated"
            elif "400" in msg or "404" in msg:
                reason = "metadata-4xx"
            # WI-2b recovery: a bare base whose SYNTHESIZED `/metadata` returns a
            # clean 400/404 is frequently a static index/url-list server that
            # answers on the base itself. GET the base ONCE (same hardened fetcher:
            # SSRF pin, byte cap, :443 already verified since base shares the probe
            # host:port) and hand its body to content-sniff. NEVER for a concrete
            # document (already GET'd its own URL), an authoritative explicit-
            # endpoint list, or an auth-gated (401/403) source.
            if (reason == "metadata-4xx"
                    and not target.probe_is_document
                    and not target.explicit_endpoints):
                recovered = self._probe_bare_base_fallback(
                    target=target, urls=urls, scratch=scratch)
                if recovered is not None:
                    return recovered
                return None  # fallback recorded its own data-quality row
            self._dq.add(url=urls[0], probe_url=target.probe_url,
                         reason_code=reason, detail=msg,
                         http_status=getattr(e, "status", None))
            return None

        # F2 (#4): the fetcher follows redirects SSRF-safely per hop, but with no
        # same-host pin -- so a same-host probe that 30x-redirects off-host would be
        # stored under this payer's tree. Enforce the pin on the RESOLVED final URL.
        if self._config.same_host:
            probe_host = urlparse(target.probe_url).hostname
            final_host = urlparse(result.final_url).hostname
            if final_host != probe_host:
                logging.error(
                    f"FHIR metadata probe redirected off-host: "
                    f"{_sanitize_log(result.final_url)}; refusing")
                try:
                    scratch.unlink()
                except FileNotFoundError:
                    pass
                self._dq.add(url=urls[0], probe_url=target.probe_url,
                             reason_code="metadata-off-host-redirect",
                             detail=_sanitize_log(result.final_url))
                return None

        try:
            data = scratch.read_bytes()
        finally:
            try:
                scratch.unlink()
            except FileNotFoundError:
                pass
        return data

    # -- probe fallback (WI-2b) ----------------------------------------------
    def _probe_bare_base_fallback(
            self, *, target: "FhirTarget", urls: List[str],
            scratch: Path) -> Optional[bytes]:
        """Recovery for a bare base whose synthesized `{base}/metadata` returned a
        clean 400/404: GET the base ONCE through the SAME hardened fetcher (SSRF
        resolution + pinning, byte cap, redirect re-validation per hop) and return
        its bytes for content-sniff, or None (with a data-quality row) on any
        refusal/unreachability. Sets `target.bare_base_fallback` on success so a
        non-CapabilityStatement/non-Bundle body defers to doc-crawl (a static
        index/url-list) instead of flag+skip. ZERO resource GETs happen here."""
        try:
            result = self._fetch(url=target.base_url, dest=scratch)
        except UnsafeTargetError as e:
            logging.error(
                f"Refused (unsafe FHIR base fallback target): "
                f"{_sanitize_log(target.base_url)} - {e}")
            self._dq.add(url=urls[0], probe_url=target.base_url,
                         reason_code="unsafe-target", detail=str(e))
            return None
        except OversizeError as e:
            self._dq.add(url=urls[0], probe_url=target.base_url,
                         reason_code="metadata-oversize",
                         detail=f"base-fallback: {e}")
            return None
        except FetchError as e:
            # The base is unreachable too -> the source is genuinely dead, not a
            # recoverable static index. Keep the original metadata-4xx verdict.
            self._dq.add(url=urls[0], probe_url=target.base_url,
                         reason_code="metadata-4xx",
                         detail=f"base-fallback: {e}",
                         http_status=getattr(e, "status", None))
            return None

        # Same-host redirect pin on the RESOLVED final URL (mirrors _probe): a base
        # that 30x-redirects off-host must not be stored under this payer's tree.
        if self._config.same_host:
            base_host = urlparse(target.base_url).hostname
            final_host = urlparse(result.final_url).hostname
            if final_host != base_host:
                logging.error(
                    f"FHIR base fallback redirected off-host: "
                    f"{_sanitize_log(result.final_url)}; refusing")
                try:
                    scratch.unlink()
                except FileNotFoundError:
                    pass
                self._dq.add(url=urls[0], probe_url=target.base_url,
                             reason_code="metadata-off-host-redirect",
                             detail=_sanitize_log(result.final_url))
                return None

        try:
            data = scratch.read_bytes()
        finally:
            try:
                scratch.unlink()
            except FileNotFoundError:
                pass
        # The base itself served the body, so repoint the probe at it: the Bundle
        # path re-fetches `probe_url` as page 1 (the /metadata URL 400'd and must
        # never be re-hit), and the same-host pin then keys off the real source URL.
        # The CapabilityStatement path builds endpoints from base_url, unaffected.
        target.probe_url = target.base_url
        target.bare_base_fallback = True
        return data

    # -- CapabilityStatement path (WI-3/4/5/6/7) ------------------------------
    def _harvest_capability(self, *, target: "FhirTarget", cs: dict,
                            urls: List[str]) -> List[str]:
        verdict = PlanNetDiscriminator.classify(capability_statement=cs)
        if not verdict.is_plan_net:
            if verdict.reason.startswith("clinical"):
                reason_code = "clinical"
            elif verdict.reason == "auth-required":
                reason_code = "auth-gated"
            else:
                reason_code = "not-plannet"
            logging.warning(
                f"Not a public Plan-Net directory ({verdict.reason}); flag+skip, "
                f"zero resource GETs: {target.base_url}")
            # WI-A6: a re-classification (e.g. a source that now returns clinical /
            # auth metadata) orphans any partial pages from a killed prior run --
            # scoped-delete those endpoints + drop the stale checkpoint. Zero GETs.
            self._cleanup_stale_checkpoint(base_url=target.base_url)
            self._dq.add(url=urls[0], probe_url=target.probe_url,
                         reason_code=reason_code, detail=verdict.reason)
            return []

        endpoints = self._enumerate(target=target, verdict=verdict)
        if not endpoints:
            self._cleanup_stale_checkpoint(base_url=target.base_url)
            self._dq.add(url=urls[0], probe_url=target.probe_url,
                         reason_code="no-plannet-endpoints",
                         detail="no advertised Plan-Net search endpoints")
            return []

        return self._harvest_endpoints(target=target, endpoints=endpoints)

    def _harvest_endpoints(self, *, target: "FhirTarget",
                           endpoints: Dict[str, str]) -> List[str]:
        """Shared harvest core for the CapabilityStatement and Bundle paths (WI-A6):
        resume-aware scoped-replace + per-resource pagination + manifest, driven by
        a per-source checkpoint. On a matching, fresh checkpoint (and FHIR_RESUME on)
        the source RESUMES (skip scoped-delete; truncate over-run pages; skip done
        resources; continue in-progress; start not-yet-seen fresh). Otherwise it
        restarts fresh (scoped-delete the union of the old-manifest types AND any
        stale checkpoint's endpoints, then re-harvest from page 1). The checkpoint is
        deleted on clean completion, AFTER the manifest is written."""
        ckpt_path = self._checkpoint_path(base_url=target.base_url)
        ckpt_rel = self._checkpoint_rel_path(base_url=target.base_url)
        fingerprint = _HarvestCheckpoint.compute_fingerprint(
            endpoints=endpoints, page_count=self._config.page_count)

        checkpoint = None
        resume = False
        if self._config.resume and FileSystemManager.is_file_fresh(
                filepath=ckpt_path, freshness_days=self._freshness_days):
            loaded = _HarvestCheckpoint.load(
                path=ckpt_path, backend=self._raw_backend, rel_path=ckpt_rel)
            if loaded is not None and loaded.fingerprint == fingerprint:
                checkpoint = loaded
                resume = True

        if resume:
            logging.info(f"FHIR harvest resuming from checkpoint: {target.base_url}")
            # Skip the scoped-delete; drop only pages written past the last
            # checkpointed page of each resource (partial pages from the interrupt).
            for rt in endpoints:
                self._truncate_resume_pages(
                    base_url=target.base_url, resource_type=rt, checkpoint=checkpoint)
        else:
            # WI-7 fresh: REPLACE this source's prior page set (scoped, proven-target
            # delete confined to this source's subtree), UNION-ing the old-manifest
            # types with any stale checkpoint's endpoints so an interrupted prior run
            # with a since-changed classification leaves no orphan pages.
            old_types = self._manifest_resource_types(base_url=target.base_url)
            stale = _HarvestCheckpoint.load(path=ckpt_path)
            stale_types = set(stale.endpoints) if stale is not None else set()
            self._scoped_delete(base_url=target.base_url,
                                resource_types=set(endpoints) | old_types | stale_types)
            checkpoint = _HarvestCheckpoint(
                path=ckpt_path, base_url=target.base_url, fingerprint=fingerprint,
                endpoints=dict(endpoints), progress={},
                backend=self._raw_backend, rel_path=ckpt_rel)
            checkpoint.save()

        # N4: per-source byte budget. On RESUME, carry over the bytes a prior
        # (killed) run already charged so kill+resume respects the SAME ceiling an
        # uninterrupted run would -- otherwise a fresh full budget lets a resumed
        # run consume ~2x MAX_FHIR_SOURCE_BYTES and over-paginate a source that is
        # over budget (manifest divergence).
        self._budget_left = (
            self._config.max_source_bytes - checkpoint.consumed_bytes
            if resume else self._config.max_source_bytes)
        all_files: List[dict] = []
        for rt in sorted(endpoints):
            prog = checkpoint.progress.get(rt) if resume else None
            if resume and prog is not None:
                if prog.get("done") or not prog.get("next_url"):
                    # Completed in a prior run (or paginated to its end) -> keep its
                    # recorded pages, no re-fetch.
                    all_files.extend(prog.get("files") or [])
                    # A SIGKILL bypasses the run's `finally` DQ write, so a done
                    # resource's terminal DQ row (pagination-cap / byte-budget /
                    # cycle / off-host / error) would vanish on resume. REPLAY the
                    # rows the prior run persisted for this resource so the resumed
                    # report matches an uninterrupted one. Only done+skipped
                    # resources replay; an in-progress resource re-enters _paginate
                    # below and re-emits its terminal row naturally (no double-count).
                    for r in (prog.get("dq_rows") or []):
                        self._dq.add(
                            url=r.get("url", ""), probe_url=r.get("probe_url", ""),
                            reason_code=r.get("reason_code", ""),
                            detail=r.get("detail", ""),
                            # Carry the ORIGINAL enrichment values so a resumed report
                            # is byte-identical to an uninterrupted one (no re-stamp).
                            source_host=r.get("source_host"),
                            timestamp=r.get("timestamp"),
                            http_status=r.get("http_status"),
                            contract_id=r.get("contract_id"))
                    continue
                # In-progress -> continue from the recorded cursor at page K+1.
                # Pass the persisted DQ rows so _paginate can REPLAY this resource's
                # recovered rows (emitted before the cursor); its terminal row is
                # re-emitted by _paginate itself, so terminal rows are NOT replayed.
                all_files.extend(self._paginate(
                    resource_type=rt, endpoint_url=endpoints[rt],
                    base_url=target.base_url,
                    start_page_index=int(prog.get("last_page_index", 0)),
                    start_next_url=prog.get("next_url"),
                    resume_files=prog.get("files") or [],
                    resume_dq_rows=prog.get("dq_rows") or [], checkpoint=checkpoint))
                continue
            # Fresh run, or a not-yet-seen resource on resume -> start at page 1.
            all_files.extend(self._paginate(
                resource_type=rt, endpoint_url=endpoints[rt],
                base_url=target.base_url, checkpoint=checkpoint))

        self._write_manifest(target=target, files=all_files,
                             response_format="FHIR JSON")
        checkpoint.delete()  # clean completion -> the sidecar is no longer needed
        return []

    def _enumerate(self, *, target: "FhirTarget",
                   verdict: "PlanNetVerdict") -> Dict[str, str]:
        """WI-4: the row's explicit endpoints are authoritative; otherwise query
        only advertised(search) ∩ PLAN_NET_TYPES (no GET for an unadvertised type)."""
        if target.explicit_endpoints:
            return dict(target.explicit_endpoints)
        endpoints: Dict[str, str] = {}
        for rt in sorted(verdict.search_types & PLAN_NET_TYPES):
            endpoints[rt] = target.base_url.rstrip('/') + '/' + rt
        return endpoints

    # -- probe-is-a-Bundle path (PO content-sniff) ----------------------------
    def _harvest_bundle(self, *, target: "FhirTarget", urls: List[str]) -> List[str]:
        """The probe URL itself served a searchset/collection Bundle: store it and
        follow its `next` (same-host, capped) as one 'Bundle' page set. Shares the
        resume-aware harvest core (WI-A6) via a single synthetic 'Bundle' endpoint."""
        return self._harvest_endpoints(
            target=target, endpoints={"Bundle": target.probe_url})

    # -- _count seeding (WI-A2) -----------------------------------------------
    @staticmethod
    def _seed_count(url: str, n: int) -> str:
        """Merge a `_count=n` page-size HINT into a FRESH initial endpoint query.

        Returns `url` UNCHANGED when: n<=0; the scheme is not http/https; the URL
        already carries a `_count` (case-insensitive -- never clobber an operator's
        value); or the merge would alter scheme/host/port (defensive post-check).
        Existing query params and the fragment are preserved. This is applied ONLY
        to the initial endpoint query -- a server-provided `next` cursor is followed
        byte-for-byte and NEVER re-seeded."""
        if n <= 0:
            return url
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https"):
            return url
        params = parse_qsl(parsed.query, keep_blank_values=True)
        if any(k.lower() == "_count" for k, _v in params):
            return url
        params.append(("_count", str(n)))
        merged = urlunparse(parsed._replace(query=urlencode(params)))
        check = urlparse(merged)
        if check.scheme != parsed.scheme or check.netloc != parsed.netloc:
            return url
        return merged

    # -- safe Bundle pagination (WI-5/6/A5) -----------------------------------
    def _paginate(self, *, resource_type: str, endpoint_url: str, base_url: str,
                  start_page_index: int = 0, start_next_url: Optional[str] = None,
                  resume_files: Optional[List[dict]] = None,
                  resume_dq_rows: Optional[List[dict]] = None,
                  checkpoint: Optional["_HarvestCheckpoint"] = None) -> List[dict]:
        page_dir = self._page_dir(base_url=base_url, resource_type=resource_type)
        # start_host is ALWAYS derived from the ORIGINAL endpoint_url (never the
        # seeded/resumed url), so the same-host pin is unaffected by seeding/resume.
        start_host = urlparse(endpoint_url).hostname
        seen: Set[str] = set()
        # Snapshot the DQ report length on entry so, at each checkpoint save, we can
        # persist EXACTLY the rows THIS resource emitted (self._dq.rows[dq_start:]).
        dq_start = len(self._dq.rows)

        if start_next_url is not None:
            # WI-A5 resume: continue from the server-provided cursor, UN-seeded,
            # numbering at K+1. The cycle-guard `seen` starts empty (a fresh chain).
            # Replay this resource's INFORMATIONAL/recovered rows (e.g. a page-1
            # count-unsupported-fell-back) that the killed run persisted BEFORE the
            # resume cursor -- otherwise they drop (the SIGKILL skipped the `finally`
            # DQ write and this run never re-emits them). They land AT/after dq_start,
            # so a second kill of THIS run re-persists them (multi-kill safe); only
            # recovered codes replay, so the terminal row the loop re-emits below is
            # never double-counted.
            for r in (resume_dq_rows or []):
                if r.get("reason_code") in _RECOVERED_DQ_CODES:
                    self._dq.add(
                        url=r.get("url", ""), probe_url=r.get("probe_url", ""),
                        reason_code=r.get("reason_code", ""),
                        detail=r.get("detail", ""),
                        # Preserve the original enrichment values (no re-stamp).
                        source_host=r.get("source_host"),
                        timestamp=r.get("timestamp"),
                        http_status=r.get("http_status"),
                        contract_id=r.get("contract_id"))
            files: List[dict] = list(resume_files or [])
            url: Optional[str] = start_next_url
            page_idx = start_page_index
            first_fresh = False
            # N4 fail-closed on resume: if the carried-over byte budget is already
            # exhausted, an uninterrupted run would have STOPPED at the page that
            # crossed it (already stored in resume_files). Re-emit that terminal row
            # and stop -- fetching another page would over-run the ceiling and
            # diverge the manifest from an uninterrupted run.
            if checkpoint is not None and self._budget_left <= 0:
                crossed = files[-1]["request_url"] if files else endpoint_url
                logging.warning(
                    f"FHIR source byte budget ({self._config.max_source_bytes}) "
                    f"already exhausted on resume at {resource_type} "
                    f"{_sanitize_log(base_url)}; stopping")
                self._dq.add(url=crossed, probe_url=endpoint_url,
                             reason_code="source-byte-budget",
                             detail=f"{resource_type} exceeded {self._config.max_source_bytes} bytes")
                checkpoint.consumed_bytes = (
                    self._config.max_source_bytes - self._budget_left)
                checkpoint.record(resource_type=resource_type, done=True,
                                  last_page_index=page_idx, next_url=None,
                                  files=files, dq_rows=self._dq.rows[dq_start:])
                checkpoint.save()
                return files
        else:
            # WI-A2 fresh: seed `_count` into the initial endpoint query only.
            files = []
            url = self._seed_count(endpoint_url, self._config.page_count)
            page_idx = 0
            first_fresh = True

        while url:
            if page_idx >= self._config.max_pages:
                logging.warning(
                    f"FHIR pagination cap ({self._config.max_pages}) hit for "
                    f"{resource_type} at {base_url}; stopping")
                self._dq.add(url=url, probe_url=endpoint_url,
                             reason_code="pagination-cap",
                             detail=f"{resource_type} exceeded {self._config.max_pages} pages")
                break
            if url in seen:
                logging.warning(f"FHIR pagination cycle at {_sanitize_log(url)}; stopping")
                self._dq.add(url=url, probe_url=endpoint_url,
                             reason_code="pagination-cycle", detail=resource_type)
                break
            seen.add(url)
            # WI-A2 cycle-guard alias: on the seeded first fetch, ALSO mark the bare
            # endpoint_url as seen so a `next` pointing back at the un-seeded endpoint
            # is still caught as a pagination cycle (the `in seen` check above runs
            # BEFORE this add, so it never false-positives on the seeded url itself).
            if first_fresh and url != endpoint_url:
                seen.add(endpoint_url)
            first_fresh = False
            # WI-5: refuse an off-host `next` STRING before fetching it.
            if self._config.same_host and urlparse(url).hostname != start_host:
                logging.error(f"Refusing off-host FHIR next-link: {_sanitize_log(url)}")
                self._dq.add(url=url, probe_url=endpoint_url,
                             reason_code="pagination-off-host", detail=resource_type)
                break

            page_idx += 1
            dest = page_dir / f"{page_idx:04d}.json"
            try:
                result = self._fetch(url=url, dest=dest)
            except FetchError as e:
                # WI-A7: some hosts 400 on the `_count`-seeded INITIAL query that the
                # pre-seed un-seeded path would have harvested. Retry the initial query
                # ONCE, un-seeded, then continue on the server's own `next` cursors.
                # Each guard clause is load-bearing: fresh chain only (never a resumed
                # cursor), initial page only (makes "only once" structural), the seed
                # actually applied (url != endpoint_url excludes page_count<=0 and the
                # operator's own _count), and a 4xx-class PERMANENT failure only
                # (UnreachableError but not its TransientError subclass, so 5xx/network
                # stay on the fetcher's own retry/backoff; Oversize/SSRF are sibling
                # FetchError types, excluded).
                fell_back = False
                if (start_next_url is None and page_idx == 1
                        and url != endpoint_url
                        and isinstance(e, UnreachableError)
                        and not isinstance(e, TransientError)):
                    logging.warning(
                        f"FHIR initial _count query rejected ({e}); retrying "
                        f"un-seeded: {_sanitize_log(endpoint_url)}")
                    self._dq.add(url=url, probe_url=endpoint_url,
                                 reason_code="count-unsupported-fell-back",
                                 detail=str(e),
                                 http_status=getattr(e, "status", None))
                    url = endpoint_url
                    try:
                        result = self._fetch(url=url, dest=dest)
                        fell_back = True
                    except FetchError as e2:
                        e = e2
                if not fell_back:
                    logging.error(f"FHIR page fetch failed: {_sanitize_log(url)} - {e}")
                    self._dq.add(url=url, probe_url=endpoint_url,
                                 reason_code="pagination-error", detail=str(e),
                                 http_status=getattr(e, "status", None))
                    page_idx -= 1
                    break

            # F2: a same-host `next` STRING can still 30x-redirect off-host. The
            # fetcher re-validates each hop for SSRF but does not host-pin, so check
            # the RESOLVED final URL and discard the page (wrong provenance) if it
            # landed on another host.
            if self._config.same_host and urlparse(result.final_url).hostname != start_host:
                logging.error(
                    f"FHIR next-link redirected off-host: "
                    f"{_sanitize_log(result.final_url)}; discarding page + stopping")
                try:
                    dest.unlink()
                except FileNotFoundError:
                    pass
                self._dq.add(url=url, probe_url=endpoint_url,
                             reason_code="pagination-off-host-redirect",
                             detail=_sanitize_log(result.final_url))
                page_idx -= 1
                break

            # This page was reached BY FOLLOWING the previous page's `next`.
            if files:
                files[-1]["next_followed"] = True

            page_bytes = dest.read_bytes()
            next_url = self._extract_next(page_bytes=page_bytes, base=url)
            files.append({
                "request_url": url,
                "resource_type": resource_type,
                "page_index": page_idx,
                "sha256": result.sha256,
                "num_bytes": result.num_bytes,
                "next_followed": False,
            })
            DownloadOrchestrator._publish_raw(
                raw_backend=self._raw_backend, filepath=dest, output_dir=self._output_dir)

            # N4: charge this page against the per-source byte budget FIRST, so the
            # checkpoint's persisted consumed_bytes reflects every stored page (a
            # resume subtracts it from the fresh budget). The stop check stays below
            # (the page is kept -- it is already within the per-page cap).
            self._budget_left -= result.num_bytes

            # WI-A5: flush the resume checkpoint every N stored pages, recording this
            # resource as in-progress (done=False) with the pending `next` cursor and
            # the cumulative bytes charged so far, so an OS kill resumes at page K+1
            # against the correct remaining budget. (<=0 disables periodic flushes;
            # the on-exit save below still records the final state.)
            every = self._config.checkpoint_every_pages
            if checkpoint is not None and every > 0 and page_idx % every == 0:
                checkpoint.consumed_bytes = (
                    self._config.max_source_bytes - self._budget_left)
                checkpoint.record(resource_type=resource_type, done=False,
                                  last_page_index=page_idx, next_url=next_url,
                                  files=files, dq_rows=self._dq.rows[dq_start:])
                checkpoint.save()

            if self._budget_left <= 0:
                logging.warning(
                    f"FHIR source byte budget ({self._config.max_source_bytes}) "
                    f"exhausted at {resource_type} {_sanitize_log(base_url)}; stopping")
                self._dq.add(url=url, probe_url=endpoint_url,
                             reason_code="source-byte-budget",
                             detail=f"{resource_type} exceeded {self._config.max_source_bytes} bytes")
                break
            url = next_url

        # WI-A5: on loop exit this resource is finished for this run (paginated to
        # its end, or stopped by a terminal guard) -> record it done so a later
        # resume skips it. A kill before this point leaves the last in-progress
        # periodic save on disk instead, which resume continues.
        if checkpoint is not None:
            checkpoint.consumed_bytes = (
                self._config.max_source_bytes - self._budget_left)
            checkpoint.record(resource_type=resource_type, done=True,
                              last_page_index=page_idx, next_url=None, files=files,
                              dq_rows=self._dq.rows[dq_start:])
            checkpoint.save()

        return files

    @staticmethod
    def _extract_next(*, page_bytes: bytes, base: str) -> Optional[str]:
        """Return the absolute URL of link[relation=next], or None. A relative
        next is resolved against the page's own request URL."""
        try:
            doc = json.loads(page_bytes)
        except (json.JSONDecodeError, ValueError, RecursionError, MemoryError):
            # F1 secondary: a hostile/oversize-nested page can raise more than a
            # decode error. The page is already stored; treat it as having no next
            # (pagination stops) rather than crashing the run.
            return None
        if not isinstance(doc, dict):
            return None
        for link in (doc.get("link") or []):
            if isinstance(link, dict) and link.get("relation") == "next":
                u = link.get("url")
                if u:
                    return urljoin(base, u)
        return None

    # -- deterministic page layout + manifest (WI-6) --------------------------
    def _page_dir(self, *, base_url: str, resource_type: str) -> Path:
        """`<output_dir>/<host>/<base-path>/<ResourceType>/` -- built through the
        C1 traversal guard (url_to_filepath) so a hostile base segment cannot
        escape the mirror root."""
        parsed = urlparse(base_url)
        host = parsed.netloc
        base_segs = [s for s in parsed.path.split('/') if s]
        synthetic = f"https://{host}/" + "/".join(base_segs + [resource_type, "0000.json"])
        guarded = FileSystemManager.url_to_filepath(
            url=synthetic, output_dir=self._output_dir)
        return guarded.parent

    def _manifest_path(self, *, base_url: str) -> Path:
        parsed = urlparse(base_url)
        return (Path(self._output_dir) / "_harvest"
                / (self._safe_name(base_url=base_url) + ".json"))

    @staticmethod
    def _safe_name(*, base_url: str) -> str:
        """`<host>__<base-path>` with path separators / ports flattened, for a
        single manifest (and scratch) file per source."""
        parsed = urlparse(base_url)
        host = parsed.netloc.replace(':', '_')
        base_path = parsed.path.strip('/').replace('/', '_') or 'root'
        return f"{host}__{base_path}"

    def _manifest_resource_types(self, *, base_url: str) -> Set[str]:
        """Resource types recorded in this source's prior manifest (for the scoped
        replace), or empty if none exists / it is unreadable."""
        path = self._manifest_path(base_url=base_url)
        if not path.exists():
            return set()
        try:
            data = json.loads(path.read_bytes())
        except (json.JSONDecodeError, OSError):
            return set()
        return {f.get("resource_type") for f in (data.get("files") or [])
                if f.get("resource_type")}

    def _scoped_delete(self, *, base_url: str, resource_types: Set[str]) -> None:
        """WI-7 proven-target delete: remove ONLY this source's own
        `<host>/<base-path>/<ResourceType>/` page dirs, each re-checked to be
        confined under both the mirror root AND this source's subtree, so a
        re-harvest never touches another source or the doc-crawl mirror."""
        root = Path(self._output_dir).resolve()
        parsed = urlparse(base_url)
        source_root = (Path(self._output_dir) / parsed.netloc).joinpath(
            *[s for s in parsed.path.split('/') if s]).resolve()
        for rt in sorted(resource_types):
            d = self._page_dir(base_url=base_url, resource_type=rt)
            dr = d.resolve()
            if not (dr == root or dr.is_relative_to(root)):
                logging.error(f"Refusing scoped delete outside mirror root: {d}")
                continue
            if not (dr == source_root or dr.is_relative_to(source_root)):
                logging.error(f"Refusing scoped delete outside source subtree: {d}")
                continue
            if d.exists() and d.is_dir():
                shutil.rmtree(d)

    # -- resume checkpoint sidecar (WI-A4/A6) ---------------------------------
    def _checkpoint_path(self, *, base_url: str) -> Path:
        """`<output_dir>/_harvest/_checkpoint/<host>__<base-path>.json` -- the
        per-source resume sidecar. Lives UNDER the reserved `_harvest/` tree, so it
        is auto-excluded from the raw-mirror walk (Steps 20/30 never see it)."""
        return (Path(self._output_dir) / "_harvest" / "_checkpoint"
                / (self._safe_name(base_url=base_url) + ".json"))

    def _checkpoint_rel_path(self, *, base_url: str) -> str:
        """The checkpoint sidecar path RELATIVE to output_dir -- the rel_path under
        which it is mirrored to the raw backend (S3), matching the _publish_raw
        convention so it lands beside the raw pages in the same bucket/prefix."""
        return self._checkpoint_path(base_url=base_url).relative_to(
            Path(self._output_dir)).as_posix()

    def _hydrate_checkpoint(self, *, base_url: str) -> None:
        """Fargate-retry resume (RAW_BACKEND=s3 only): an attempt-2 container starts
        on FRESH ephemeral disk, so the local sidecar an interrupted attempt wrote is
        gone -- only the S3 mirror survives. If the local sidecar is absent but a
        FRESH one exists in the raw bucket, download it to disk so the existing local
        resume path (is_file_fresh -> load -> truncate -> resume) runs UNCHANGED. A
        stale S3 sidecar (older than the freshness window, by S3 LastModified) is left
        alone -> fresh restart, matching local semantics. No-op when RAW_BACKEND=local
        (backend is None) or a local sidecar already exists (local wins)."""
        backend = self._raw_backend
        if backend is None:
            return
        ckpt_path = self._checkpoint_path(base_url=base_url)
        if ckpt_path.exists():
            return
        rel = self._checkpoint_rel_path(base_url=base_url)
        mtime = backend.mtime(rel_path=rel)
        if mtime is None:
            return  # no mirrored checkpoint for this source
        if datetime.now(timezone.utc) - mtime > timedelta(days=self._freshness_days):
            return  # stale -> do not resume; let the source restart fresh
        data = backend.read(rel_path=rel)
        if data is None:
            return
        ckpt_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = ckpt_path.with_name(ckpt_path.name + ".tmp")
        tmp.write_bytes(data)
        os.replace(tmp, ckpt_path)

    def _delete_checkpoint(self, *, base_url: str) -> None:
        """Remove the checkpoint sidecar from BOTH local disk and the raw backend
        (S3), so a stray/stale sidecar cannot be rehydrated on a later Fargate
        retry. Idempotent on both layers."""
        try:
            self._checkpoint_path(base_url=base_url).unlink()
        except FileNotFoundError:
            pass
        if self._raw_backend is not None:
            self._raw_backend.delete(
                rel_path=self._checkpoint_rel_path(base_url=base_url))

    def _truncate_resume_pages(self, *, base_url: str, resource_type: str,
                               checkpoint: "_HarvestCheckpoint") -> None:
        """On resume, drop any page files this resource wrote PAST its last
        checkpointed page -- partials produced between the final periodic save and
        the interrupt. Resume re-fetches from the recorded `next` cursor at page
        K+1, so keeping stale higher-numbered pages would orphan them. Confined to
        this source's own `<host>/<base-path>/<ResourceType>/` dir (same proven-
        target guard as the scoped delete)."""
        prog = checkpoint.progress.get(resource_type)
        if prog is None:
            return
        files = prog.get("files") or []
        recorded_max = max((int(f.get("page_index", 0)) for f in files), default=0)
        if prog.get("done") or not prog.get("next_url"):
            keep_through = recorded_max          # finished: keep every recorded page
        else:
            keep_through = int(prog.get("last_page_index", 0))
        page_dir = self._page_dir(base_url=base_url, resource_type=resource_type)
        root = Path(self._output_dir).resolve()
        parsed = urlparse(base_url)
        source_root = (Path(self._output_dir) / parsed.netloc).joinpath(
            *[s for s in parsed.path.split('/') if s]).resolve()
        dr = page_dir.resolve()
        if not (dr == source_root or dr.is_relative_to(source_root)):
            logging.error(f"Refusing resume-truncate outside source subtree: {page_dir}")
            return
        if not (dr == root or dr.is_relative_to(root)) or not page_dir.is_dir():
            return
        for p in page_dir.iterdir():
            if p.suffix != ".json":
                continue
            try:
                idx = int(p.stem)
            except ValueError:
                continue
            if idx > keep_through:
                try:
                    p.unlink()
                except FileNotFoundError:
                    pass

    def _cleanup_stale_checkpoint(self, *, base_url: str) -> None:
        """A source that no longer classifies as a public Plan-Net directory (now
        clinical/auth, or advertising no Plan-Net endpoints) may still have orphan
        partial pages + a sidecar from a KILLED prior harvest. Scoped-delete exactly
        that checkpoint's endpoint pages and drop the sidecar. Zero resource GETs; a
        prior COMPLETE harvest (no checkpoint) is left untouched."""
        ckpt_path = self._checkpoint_path(base_url=base_url)
        stale = _HarvestCheckpoint.load(path=ckpt_path)
        if stale is not None and stale.endpoints:
            self._scoped_delete(base_url=base_url,
                                resource_types=set(stale.endpoints))
        # Drop the sidecar on both layers (local + S3 mirror) so it cannot be
        # rehydrated on a later Fargate retry of a source that no longer qualifies.
        self._delete_checkpoint(base_url=base_url)

    def _write_manifest(self, *, target: "FhirTarget", files: List[dict],
                        response_format: str) -> Path:
        """Write the per-source harvest manifest deterministically (sorted, no
        wall-clock time) so a re-run reproduces it byte-for-byte."""
        parsed = urlparse(target.base_url)
        manifest = {
            "host": parsed.netloc,
            "base_path": parsed.path.strip('/'),
            "base_url": target.base_url,
            "contract_id": getattr(self._row_ctx, "contract_id", ""),
            "response_format": response_format,
            "files": sorted(
                files, key=lambda f: (f["resource_type"], f["page_index"])),
        }
        path = self._manifest_path(base_url=target.base_url)
        path.parent.mkdir(parents=True, exist_ok=True)
        data = json.dumps(manifest, indent=2, sort_keys=True).encode("utf-8")
        path.write_bytes(data)
        # Mirror to the raw backend (S3) so the manifest survives a Fargate run --
        # same seam the raw pages and checkpoint sidecar already use.
        if self._raw_backend is not None:
            rel = path.relative_to(Path(self._output_dir)).as_posix()
            self._raw_backend.write(rel_path=rel, data=data)
        logging.info(
            f"FHIR harvest manifest: {len(files)} page(s) -> {path}")
        return path

    # -- shared fetch (politeness + hardened transport) -----------------------
    def _fetch(self, *, url: str, dest: Path):
        normalized = URLNormalizer.to_https(url=url)
        if normalized is None:
            raise UnsafeTargetError(f"non-http(s) scheme: {url}")
        if self._politeness is not None:
            self._politeness.wait(host=urlparse(normalized).hostname or "")
        FileSystemManager.ensure_directory_exists(filepath=dest)
        return self._fetcher.fetch_to_file(url=normalized, dest_path=dest)


class DownloadQueue:
    """Manages a queue of URLs to download with deduplication."""
    
    _queue: Set[str] = set()
    _processed: Set[str] = set()
    
    @staticmethod
    def add_url(*, url: str) -> bool:
        """
        Add a URL to the download queue if not already present.
        
        Args:
            url: URL to add
            
        Returns:
            True if added, False if duplicate
        """
        if url not in DownloadQueue._processed and url not in DownloadQueue._queue:
            DownloadQueue._queue.add(url)
            return True
        return False
    
    @staticmethod
    def add_urls(*, urls: List[str]) -> int:
        """
        Add multiple URLs to the queue.
        
        Args:
            urls: List of URLs to add
            
        Returns:
            Number of URLs actually added (excluding duplicates)
        """
        added = 0
        for url in urls:
            if DownloadQueue.add_url(url=url):
                added += 1
        return added
    
    @staticmethod
    def get_next() -> Optional[str]:
        """
        Get the next URL from the queue.
        
        Returns:
            Next URL or None if queue is empty
        """
        if DownloadQueue._queue:
            url = DownloadQueue._queue.pop()
            DownloadQueue._processed.add(url)
            return url
        return None
    
    @staticmethod
    def is_empty() -> bool:
        """Check if the queue is empty."""
        return len(DownloadQueue._queue) == 0
    
    @staticmethod
    def clear() -> None:
        """Clear the queue and processed set."""
        DownloadQueue._queue.clear()
        DownloadQueue._processed.clear()


class DownloadOrchestrator:
    """Orchestrates the two-phase download process."""
    
    @staticmethod
    def run(*, csv_path: str, output_dir: str, freshness_days: int,
            fetcher: HardenedPayerFetcher, politeness: "PolitenessGate" = None,
            raw_backend=None, fhir_config: "FhirConfig" = None) -> None:
        """
        Main entry point for the download process.

        Args:
            csv_path: Path to CSV file with starting URLs
            output_dir: Output directory for downloads
            freshness_days: Freshness threshold in days
            fetcher: The hardened SSRF-safe transport used for every download.
            politeness: Optional per-host politeness gate.
            raw_backend: Optional StorageBackend to ALSO publish each raw file to
                (e.g. a versioned S3 bucket when RAW_BACKEND=s3). The local mirror
                at output_dir is always maintained regardless.
            fhir_config: Optional FhirConfig for the FHIR Plan-Net harvest mode
                (defaults are safe when omitted).
        """
        if fhir_config is None:
            fhir_config = FhirConfig()

        logging.info("="*70)
        logging.info("FHIR Dataset Downloader - Starting")
        logging.info(f"CSV file: {csv_path}")
        logging.info(f"Output directory: {output_dir}")
        logging.info(f"Freshness threshold: {freshness_days} days")
        logging.info("="*70)

        # Load excluded domains
        logging.info("\nLoading excluded domains...")
        ExcludedDomains.load_excluded_domains()

        # Parse CSV into per-row (urls, response_format) so each row can be ROUTED
        # by its Response Format (WI-1).
        logging.info("\nParsing CSV file...")
        try:
            rows = URLParser.parse_rows(csv_path=csv_path)
            logging.info(f"Found {len(rows)} URL row(s) in CSV file")
        except Exception as e:
            logging.error(f"step_10_download.py Error: Failed to parse CSV: {e}")
            raise

        # PHASE 0: route rows. "FHIR JSON" rows go to the FHIR Plan-Net harvester;
        # everything else (and any FHIR row whose probe turns out to be a mislabeled
        # url-list/index) feeds the legacy doc-crawl BYTE-IDENTICALLY.
        logging.info("\n" + "="*70)
        logging.info("PHASE 0: Routing rows (FHIR Plan-Net harvest vs doc-crawl)")
        logging.info("="*70)
        dq_report = DataQualityReport()
        harvester = FhirHarvester(
            output_dir=output_dir, fetcher=fetcher, config=fhir_config,
            dq_report=dq_report, freshness_days=freshness_days,
            politeness=politeness, raw_backend=raw_backend)
        doc_crawl_urls: List[str] = []
        fhir_rows = 0

        def _harvest_one(row_urls: List[str], contract_id: str = "") -> List[str]:
            # F3: per-source blast-radius isolation. One source's uncaught failure
            # (incl. RecursionError / MemoryError, both Exception subclasses) must
            # NOT abort the other hosts or the doc-crawl: flag it in the
            # data-quality report and continue. Shared across the serial and the
            # host-parallel paths so both isolate failures identically.
            # Publish the contract id on THIS thread so even a harvest_row that
            # raises before its own set_context yields a harvest-error row tagged
            # with the payer's contract id.
            dq_report.set_context(contract_id=contract_id)
            try:
                return harvester.harvest_row(urls=row_urls, contract_id=contract_id)
            except Exception as e:  # noqa: BLE001 - deliberate per-source barrier
                src = row_urls[0] if row_urls else ""
                logging.error(
                    f"FHIR harvest crashed for {_sanitize_log(src)}; "
                    f"skipping source, run continues: {e}")
                dq_report.add(url=src, probe_url="",
                              reason_code="harvest-error",
                              detail=_sanitize_log(f"{type(e).__name__}: {e}"))
                return []

        def _host_key(row_urls: List[str]) -> str:
            # Group rows by FHIR host EXACTLY as make_shards.py does (reuse
            # FhirTarget.derive), so each host is handled by one worker and its
            # per-host politeness spacing is preserved. A row whose base cannot be
            # derived gets its own group keyed by the raw URL (harvest_row will
            # flag it) -- it is never merged with a real host.
            try:
                base = FhirTarget.derive(
                    urls=row_urls,
                    metadata_suffix=fhir_config.metadata_suffix).base_url
                return urlparse(base).netloc.lower() or (row_urls[0] if row_urls else "")
            except Exception:  # noqa: BLE001 - malformed row falls into its own group
                return row_urls[0] if row_urls else ""

        # HARVEST_HOST_WORKERS>1 harvests DISTINCT hosts concurrently while keeping
        # every request to a SINGLE host serial+polite (the safety argument
        # make_shards.py makes for array shards, applied in-process). Default 1 =
        # the original serial, interleaved-order loop (byte-identical output).
        host_workers = ConfigLoader._get_int('HARVEST_HOST_WORKERS', 1)
        try:
            if host_workers <= 1:
                for row_urls, response_format, contract_id in rows:
                    if ResponseFormat.route(response_format=response_format) != ResponseFormat.FHIR:
                        doc_crawl_urls.extend(row_urls)
                        continue
                    fhir_rows += 1
                    doc_crawl_urls.extend(_harvest_one(row_urls, contract_id))
            else:
                # Partition rows: non-FHIR -> doc-crawl (row order); FHIR -> grouped
                # by host (first-seen order preserved within each group). Each group
                # entry carries (row_urls, contract_id) so the seed's contract id
                # still tags flagged rows under host-parallel harvest.
                fhir_groups: Dict[str, List[Tuple[List[str], str]]] = {}
                for row_urls, response_format, contract_id in rows:
                    if ResponseFormat.route(response_format=response_format) != ResponseFormat.FHIR:
                        doc_crawl_urls.extend(row_urls)
                        continue
                    fhir_rows += 1
                    fhir_groups.setdefault(_host_key(row_urls), []).append((row_urls, contract_id))

                def _run_group(group_rows: List[Tuple[List[str], str]]) -> List[str]:
                    out: List[str] = []
                    for row_urls, contract_id in group_rows:
                        out.extend(_harvest_one(row_urls, contract_id))
                    return out

                logging.info(
                    f"Host-parallel harvest: {len(fhir_groups)} host(s) "
                    f"across {host_workers} workers")
                with ThreadPoolExecutor(max_workers=host_workers) as ex:
                    for group_out in ex.map(_run_group, list(fhir_groups.values())):
                        doc_crawl_urls.extend(group_out)
            logging.info(
                f"Routed {fhir_rows} FHIR row(s); {len(doc_crawl_urls)} URL(s) to doc-crawl")
        finally:
            # Partial findings must survive a mid-run failure (F3): always write.
            # Pass raw_backend so the report is mirrored to S3 -- on Fargate the
            # local output_dir is ephemeral and vanishes when the task exits.
            dq_report.write(output_dir=output_dir, raw_backend=raw_backend)

        # Phase 1: Download index files
        logging.info("\n" + "="*70)
        logging.info("PHASE 1: Downloading index files from CSV")
        logging.info("="*70)
        index_files = DownloadOrchestrator._download_phase_1(
            urls=doc_crawl_urls,
            output_dir=output_dir,
            freshness_days=freshness_days,
            fetcher=fetcher,
            politeness=politeness,
            raw_backend=raw_backend
        )
        logging.info(f"\nPhase 1 complete: {len(index_files)} index files available")
        
        # Phase 2: Parse index files and download referenced resources
        logging.info("\n" + "="*70)
        logging.info("PHASE 2: Parsing index files and downloading referenced resources")
        logging.info("="*70)
        DownloadOrchestrator._download_phase_2(
            index_files=index_files,
            output_dir=output_dir,
            freshness_days=freshness_days,
            fetcher=fetcher,
            politeness=politeness,
            raw_backend=raw_backend
        )
        
        logging.info("\n" + "="*70)
        logging.info("FHIR Dataset Downloader - Complete")
        logging.info("="*70)
    
    @staticmethod
    def _download_phase_1(*, urls: List[str], output_dir: str, freshness_days: int,
                          fetcher: HardenedPayerFetcher, politeness: "PolitenessGate" = None,
                          raw_backend=None) -> List[Path]:
        """
        Phase 1: Download index files from CSV.

        Args:
            urls: List of URLs to download
            output_dir: Output directory
            freshness_days: Freshness threshold
            fetcher: Hardened transport
            politeness: Optional per-host politeness gate
            raw_backend: Optional StorageBackend to also publish raw files to

        Returns:
            List of successfully downloaded (or fresh) index file paths
        """
        # Deduplicate URLs while preserving order
        unique_urls = []
        seen = set()
        for url in urls:
            if url not in seen:
                unique_urls.append(url)
                seen.add(url)
        
        if len(unique_urls) < len(urls):
            duplicates = len(urls) - len(unique_urls)
            logging.info(f"Removed {duplicates} duplicate URL(s), processing {len(unique_urls)} unique URLs")
        
        index_files = []
        download_count = 0
        
        for url in unique_urls:
            try:
                filepath = FileSystemManager.url_to_filepath(url=url, output_dir=output_dir)
            except UnsafePathError as e:
                logging.error(f"step_10_download.py Refused (unsafe path): {url} - {e}")
                continue

            # Check if file is fresh (applies to BOTH Phase 1 and Phase 2)
            if FileSystemManager.is_file_fresh(filepath=filepath, freshness_days=freshness_days):
                # Skip silently - no logging for fresh files
                index_files.append(filepath)
                continue
            
            # Count only files being downloaded
            download_count += 1
            logging.info(f"\nDownload #{download_count}: {url}")
            
            # Resolve file/dir conflicts, then stream the file into the mirror.
            FileSystemManager.ensure_directory_exists(filepath=filepath)
            success, error = Downloader.download_to_file(
                url=url, filepath=filepath, fetcher=fetcher, politeness=politeness)

            if success:
                index_files.append(filepath)
                DownloadOrchestrator._publish_raw(
                    raw_backend=raw_backend, filepath=filepath, output_dir=output_dir)
            else:
                logging.error(f"step_10_download.py Error: Failed to download index file: {url}")

        return index_files

    @staticmethod
    def _publish_raw(*, raw_backend, filepath: Path, output_dir: str) -> None:
        """Optionally publish a just-downloaded raw file to the raw StorageBackend
        (e.g. a versioned S3 bucket) at its mirror-relative path. No-op when
        RAW_BACKEND=local (the local mirror is the deliverable)."""
        if raw_backend is None:
            return
        # The fetcher may have redirected a bare path to index.json; publish
        # whatever actually landed on disk.
        actual = filepath
        if actual.is_dir():
            actual = actual / "index.json"
        if not actual.exists():
            return
        try:
            rel_path = str(actual.relative_to(output_dir))
        except ValueError:
            rel_path = actual.name
        raw_backend.write(rel_path=rel_path, data=actual.read_bytes())
    
    @staticmethod
    def _download_phase_2(*, index_files: List[Path], output_dir: str, freshness_days: int,
                          fetcher: HardenedPayerFetcher, politeness: "PolitenessGate" = None,
                          raw_backend=None) -> None:
        """
        Phase 2: Parse index files and download referenced resources.

        Args:
            index_files: List of index file paths to parse
            output_dir: Output directory
            freshness_days: Freshness threshold
            fetcher: Hardened transport
            politeness: Optional per-host politeness gate
            raw_backend: Optional StorageBackend to also publish raw files to
        """
        # Clear the queue from any previous runs
        DownloadQueue.clear()
        
        # Parse all index files and collect URLs
        logging.info("\nParsing index files to extract URLs...")
        total_urls_found = 0
        
        for index_file in index_files:
            try:
                # Read the index file
                with open(index_file, 'rb') as f:
                    content = f.read()
                
                # Reconstruct the base URL from the filepath
                # This is needed to resolve relative URLs
                base_url = DownloadOrchestrator._reconstruct_url_from_path(
                    filepath=index_file,
                    output_dir=output_dir
                )
                
                # Extract URLs
                urls = URLParser.extract_urls_from_json(json_content=content, base_url=base_url)
                
                if urls:
                    added = DownloadQueue.add_urls(urls=list(urls))
                    total_urls_found += len(urls)
                    logging.info(f"Extracted {len(urls)} URLs from {index_file.name} ({added} new)")
                
            except Exception as e:
                logging.warning(f"step_10_download.py Warning: Failed to parse {index_file}: {e}")
        
        logging.info(f"\nTotal URLs found: {total_urls_found}")
        logging.info(f"Unique URLs to process: {len(DownloadQueue._queue)}")
        
        # PREPROCESSING PASS: Identify which path components must be directories
        # This prevents file/directory conflicts before downloading
        logging.info("\nPreprocessing: Analyzing URL structure...")
        DownloadOrchestrator._preprocess_directory_structure(
            urls=list(DownloadQueue._queue),
            output_dir=output_dir
        )
        
        # Download all queued resources
        logging.info("\nDownloading referenced resources...")
        downloaded = 0
        skipped = 0
        failed = 0
        
        while not DownloadQueue.is_empty():
            url = DownloadQueue.get_next()
            if url is None:
                break
            
            try:
                filepath = FileSystemManager.url_to_filepath(url=url, output_dir=output_dir)
            except UnsafePathError as e:
                logging.error(f"step_10_download.py Refused (unsafe path): {url} - {e}")
                failed += 1
                continue

            # Check if file is fresh
            if FileSystemManager.is_file_fresh(filepath=filepath, freshness_days=freshness_days):
                # Skip silently - no logging for fresh files
                skipped += 1
                continue
            
            # Resolve file/dir conflicts, then stream the file into the mirror.
            FileSystemManager.ensure_directory_exists(filepath=filepath)
            success, error = Downloader.download_to_file(
                url=url, filepath=filepath, fetcher=fetcher, politeness=politeness)

            if success:
                downloaded += 1
                DownloadOrchestrator._publish_raw(
                    raw_backend=raw_backend, filepath=filepath, output_dir=output_dir)
            else:
                failed += 1
        
        logging.info(f"\nPhase 2 complete:")
        logging.info(f"  Downloaded: {downloaded}")
        logging.info(f"  Skipped (fresh): {skipped}")
        logging.info(f"  Failed: {failed}")
    
    @staticmethod
    def _preprocess_directory_structure(*, urls: List[str], output_dir: str) -> None:
        """
        Preprocess filesystem to identify path components that must be directories.
        
        Converts any existing files to directories if they are part of a longer path.
        For example, if 'resources' exists as a file but 'resources/file.json' needs
        to be downloaded, convert 'resources' to a directory with the content moved
        to 'resources/index.json'.
        
        Args:
            urls: List of all URLs that will be downloaded
            output_dir: Root output directory
        """
        # Collect all path components that need to be directories
        paths_must_be_dirs = set()
        
        for url in urls:
            try:
                filepath = FileSystemManager.url_to_filepath(url=url, output_dir=output_dir)
            except UnsafePathError:
                # Unsafe URL is skipped here too; the download loop logs+skips it.
                continue

            # All parent directories must exist as directories
            parent = filepath.parent
            while parent != parent.parent:  # Stop at root
                paths_must_be_dirs.add(parent)
                parent = parent.parent
        
        # Sort by depth (shortest first) to process top-down
        sorted_paths = sorted(paths_must_be_dirs, key=lambda p: len(p.parts))
        
        # Convert any files to directories
        conversions = 0
        for path in sorted_paths:
            if path.exists() and path.is_file():
                logging.warning(
                    f"step_10_download.py Warning: Converting file to directory: {path}"
                )
                
                # Read the existing file content
                content = path.read_bytes()
                
                # Remove the file
                path.unlink()
                
                # Create as directory
                path.mkdir(parents=True, exist_ok=True)
                
                # Save content as index.json
                index_file = path / 'index.json'
                index_file.write_bytes(content)
                
                logging.info(f"  Moved to: {index_file}")
                conversions += 1
        
        if conversions > 0:
            logging.info(f"Converted {conversions} file(s) to directories")
        else:
            logging.info("No file/directory conflicts detected")
    
    @staticmethod
    def _reconstruct_url_from_path(*, filepath: Path, output_dir: str) -> str:
        """
        Reconstruct the original URL from a filesystem path.
        
        Args:
            filepath: Path to the downloaded file
            output_dir: Root output directory
            
        Returns:
            Reconstructed URL
        """
        # Get relative path from output_dir
        try:
            rel_path = filepath.relative_to(output_dir)
        except ValueError:
            # If filepath is not relative to output_dir, just use it as-is
            rel_path = filepath
        
        # First part is the domain
        parts = list(rel_path.parts)
        if not parts:
            return ""
        
        domain = parts[0]
        path_parts = parts[1:]
        
        # Remove 'index.json' if it's the last part
        if path_parts and path_parts[-1] == 'index.json':
            path_parts = path_parts[:-1]
        
        # Construct URL
        path = '/' + '/'.join(path_parts) if path_parts else '/'
        url = f"https://{domain}{path}"
        
        return url


def main():
    """Main entry point when script is run directly."""
    # Set up logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(message)s'
    )
    
    # Parse command-line arguments
    parser = argparse.ArgumentParser(
        description='Download FHIR dataset resources from starting URLs'
    )
    parser.add_argument(
        'csv_path',
        help='Path to CSV file containing starting URLs'
    )
    parser.add_argument(
        'output_dir',
        help='Output directory for downloaded files'
    )
    
    args = parser.parse_args()
    
    # Load configuration (for freshness + transport/backend settings)
    ConfigLoader.load_config()
    freshness_days = ConfigLoader.get_freshness_days()
    fetcher = ConfigLoader.build_fetcher()
    politeness = ConfigLoader.build_politeness()
    raw_backend = ConfigLoader.build_raw_backend()
    fhir_config = ConfigLoader.build_fhir_config()

    # Run the downloader
    try:
        DownloadOrchestrator.run(
            csv_path=args.csv_path,
            output_dir=args.output_dir,
            freshness_days=freshness_days,
            fetcher=fetcher,
            politeness=politeness,
            raw_backend=raw_backend,
            fhir_config=fhir_config
        )
    except Exception as e:
        logging.error(f"step_10_download.py Error: Fatal error: {e}")
        sys.exit(1)


if __name__ == '__main__':
    main()
