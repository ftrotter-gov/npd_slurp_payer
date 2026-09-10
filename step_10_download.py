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
import json
import logging
import re
import shutil
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Set, Tuple, Optional, Any
from urllib.parse import urlparse, urljoin, urlunparse

from dotenv import load_dotenv
import os

# Transport is the hardened, SSRF-safe fetcher (vendored) -- NOT requests. It
# streams to a `.part` tempfile under a byte ceiling and atomically publishes into
# the mirror, follows redirects with per-hop re-validation, and pins the resolved
# public IP. See hardened_fetch_payer.py.
from hardened_fetch_payer import (
    HardenedPayerFetcher, FetchError, UnsafeTargetError, OversizeError,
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
    """

    max_pages: int = 200
    same_host: bool = True
    metadata_suffix: str = "metadata"
    max_page_bytes: int = 64 * 1024 * 1024        # 64 MiB
    max_source_bytes: int = 2 * 1024 * 1024 * 1024  # 2 GiB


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
        return FhirConfig(
            max_pages=ConfigLoader._get_int('MAX_FHIR_PAGES_PER_RESOURCE', 200),
            same_host=same_host not in ('false', '0', 'no', 'off'),
            metadata_suffix=suffix or 'metadata',
            max_page_bytes=ConfigLoader._get_int('MAX_FHIR_PAGE_BYTES', 64 * 1024 * 1024),
            max_source_bytes=ConfigLoader._get_int(
                'MAX_FHIR_SOURCE_BYTES', 2 * 1024 * 1024 * 1024),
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
    def parse_rows(*, csv_path: str) -> List[Tuple[List[str], str]]:
        """
        Parse the CSV into per-row (urls, response_format) tuples, preserving row
        grouping so Step 10 can ROUTE each row by its 'Response Format' (WI-1): a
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
            List of (urls, response_format) for every row with >=1 URL.

        Raises:
            ValueError: missing 'URL' column, or an invalid URL value.
        """
        rows: List[Tuple[List[str], str]] = []

        with open(csv_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)

            if not reader.fieldnames or 'URL' not in reader.fieldnames:
                raise ValueError(f"step_10_download.py Error: CSV file {csv_path} does not have a 'URL' column")

            for line_num, row in enumerate(reader, start=2):  # Start at 2 to account for header
                url_column = row.get('URL', '').strip()
                response_format = (row.get('Response Format') or '').strip()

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
                    rows.append((row_urls, response_format))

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
        for row_urls, _response_format in URLParser.parse_rows(csv_path=csv_path):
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
    """

    base_url: str
    probe_url: str
    explicit_endpoints: Dict[str, str] = field(default_factory=dict)
    probe_is_document: bool = False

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


class UnsafePathError(Exception):
    """A URL composed to a filesystem path that escapes the output root (path
    traversal via `..`, an absolute/separator-bearing segment, or a resolved path
    outside the root). Callers fail-closed per-URL: log + continue, never crash."""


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
    between them, so the crawler does not hammer any single payer origin. The
    orchestrator is single-threaded, so per-host serialization is inherent; this
    adds the configurable inter-request spacing.
    """

    def __init__(self, *, delay_seconds: float = 1.0, sleep=time.sleep,
                 clock=time.monotonic):
        self._delay = max(0.0, delay_seconds)
        self._last: dict = {}
        self._sleep = sleep
        self._clock = clock

    def wait(self, *, host: str) -> None:
        if self._delay <= 0 or not host:
            self._last[host] = self._clock()
            return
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

    COLUMNS = ["url", "probe_url", "reason_code", "detail"]
    REL_PATH = "_harvest/data_quality_report.csv"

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

    def __init__(self):
        self._rows: List[dict] = []

    def add(self, *, url: str, probe_url: str, reason_code: str, detail: str = "") -> None:
        self._rows.append({
            "url": url, "probe_url": probe_url,
            "reason_code": reason_code, "detail": detail,
        })

    @property
    def rows(self) -> List[dict]:
        return list(self._rows)

    def write(self, *, output_dir: str) -> Optional[Path]:
        """Truncate-and-write the report. No-op (and removes any stale report) when
        no rows were flagged, so a clean run leaves no misleading file."""
        path = Path(output_dir) / self.REL_PATH
        if not self._rows:
            # A clean run must not leave a stale (now false) report behind.
            try:
                path.unlink()
            except FileNotFoundError:
                pass
            return None
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=self.COLUMNS)
            writer.writeheader()
            for row in self._rows:
                writer.writerow({k: self._csv_safe(row.get(k, "")) for k in self.COLUMNS})
        logging.info(f"Data-quality report: {len(self._rows)} flagged row(s) -> {path}")
        return path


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
    def harvest_row(self, *, urls: List[str]) -> List[str]:
        """Harvest one FHIR JSON row. Returns a list of URLs to DEFER to the
        doc-crawl (a mislabeled index/url-list), or [] when the row was harvested
        or flagged+skipped."""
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

        # WI-7 freshness: skip the whole source if its manifest is still fresh.
        manifest_path = self._manifest_path(base_url=target.base_url)
        if FileSystemManager.is_file_fresh(
                filepath=manifest_path, freshness_days=self._freshness_days):
            logging.info(f"FHIR source fresh, skipping: {target.base_url}")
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
        if target.probe_is_document:
            # A "FHIR JSON"-labeled concrete document that is neither a
            # CapabilityStatement nor a Bundle is a url-list / index -> doc-crawl.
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
            self._dq.add(url=urls[0], probe_url=target.probe_url,
                         reason_code=reason, detail=msg)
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
            self._dq.add(url=urls[0], probe_url=target.probe_url,
                         reason_code=reason_code, detail=verdict.reason)
            return []

        endpoints = self._enumerate(target=target, verdict=verdict)
        if not endpoints:
            self._dq.add(url=urls[0], probe_url=target.probe_url,
                         reason_code="no-plannet-endpoints",
                         detail="no advertised Plan-Net search endpoints")
            return []

        # WI-7: REPLACE this source's prior page set (scoped, proven-target delete
        # confined to this source's subtree) before re-harvesting.
        old_types = self._manifest_resource_types(base_url=target.base_url)
        self._scoped_delete(base_url=target.base_url,
                            resource_types=set(endpoints) | old_types)

        self._budget_left = self._config.max_source_bytes  # N4: per-source budget
        all_files: List[dict] = []
        for rt in sorted(endpoints):
            all_files.extend(self._paginate(
                resource_type=rt, endpoint_url=endpoints[rt], base_url=target.base_url))
        self._write_manifest(target=target, files=all_files,
                             response_format="FHIR JSON")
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
        follow its `next` (same-host, capped) as one 'Bundle' page set."""
        old_types = self._manifest_resource_types(base_url=target.base_url)
        self._scoped_delete(base_url=target.base_url,
                            resource_types={"Bundle"} | old_types)
        self._budget_left = self._config.max_source_bytes  # N4: per-source budget
        files = self._paginate(resource_type="Bundle",
                               endpoint_url=target.probe_url, base_url=target.base_url)
        self._write_manifest(target=target, files=files, response_format="FHIR JSON")
        return []

    # -- safe Bundle pagination (WI-5/6) --------------------------------------
    def _paginate(self, *, resource_type: str, endpoint_url: str,
                  base_url: str) -> List[dict]:
        page_dir = self._page_dir(base_url=base_url, resource_type=resource_type)
        start_host = urlparse(endpoint_url).hostname
        files: List[dict] = []
        seen: Set[str] = set()
        url = endpoint_url
        page_idx = 0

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
                logging.error(f"FHIR page fetch failed: {_sanitize_log(url)} - {e}")
                self._dq.add(url=url, probe_url=endpoint_url,
                             reason_code="pagination-error", detail=str(e))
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

            # N4: charge this page against the per-source byte budget; stop (with
            # the page kept -- it is already within the per-page cap) once exceeded.
            self._budget_left -= result.num_bytes
            if self._budget_left <= 0:
                logging.warning(
                    f"FHIR source byte budget ({self._config.max_source_bytes}) "
                    f"exhausted at {resource_type} {_sanitize_log(base_url)}; stopping")
                self._dq.add(url=url, probe_url=endpoint_url,
                             reason_code="source-byte-budget",
                             detail=f"{resource_type} exceeded {self._config.max_source_bytes} bytes")
                break
            url = next_url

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

    def _write_manifest(self, *, target: "FhirTarget", files: List[dict],
                        response_format: str) -> Path:
        """Write the per-source harvest manifest deterministically (sorted, no
        wall-clock time) so a re-run reproduces it byte-for-byte."""
        parsed = urlparse(target.base_url)
        manifest = {
            "host": parsed.netloc,
            "base_path": parsed.path.strip('/'),
            "base_url": target.base_url,
            "response_format": response_format,
            "files": sorted(
                files, key=lambda f: (f["resource_type"], f["page_index"])),
        }
        path = self._manifest_path(base_url=target.base_url)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps(manifest, indent=2, sort_keys=True), encoding="utf-8")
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
        try:
            for row_urls, response_format in rows:
                if ResponseFormat.route(response_format=response_format) != ResponseFormat.FHIR:
                    doc_crawl_urls.extend(row_urls)
                    continue
                fhir_rows += 1
                # F3: per-source blast-radius isolation. One source's uncaught
                # failure (incl. RecursionError / MemoryError, both Exception
                # subclasses) must NOT abort the other ~182 hosts or the doc-crawl:
                # flag it in the data-quality report and continue to the next row.
                try:
                    doc_crawl_urls.extend(harvester.harvest_row(urls=row_urls))
                except Exception as e:  # noqa: BLE001 - deliberate per-source barrier
                    src = row_urls[0] if row_urls else ""
                    logging.error(
                        f"FHIR harvest crashed for {_sanitize_log(src)}; "
                        f"skipping source, run continues: {e}")
                    dq_report.add(url=src, probe_url="",
                                  reason_code="harvest-error",
                                  detail=_sanitize_log(f"{type(e).__name__}: {e}"))
            logging.info(
                f"Routed {fhir_rows} FHIR row(s); {len(doc_crawl_urls)} URL(s) to doc-crawl")
        finally:
            # Partial findings must survive a mid-run failure (F3): always write.
            dq_report.write(output_dir=output_dir)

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
