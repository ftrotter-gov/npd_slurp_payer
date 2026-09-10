#!/usr/bin/env python3
"""
Provenance builder for the split layer (Step 30).

Every split file is an INLINE-WRAPPER object (PO decision D3): one JSON object per
file, `{"provenance": {...}, "resource": {...}}` for FHIR or
`{"provenance": {...}, "entry": {...}}` for machine-readable JSON -- NOT a sidecar.
This module builds the `provenance` block and the deterministic identifiers used to
name and de-duplicate split files. The raw Step-10 mirror is NEVER touched;
provenance lives ONLY in the split layer (AC14).

Field set (all structural fields non-null; npi is null only when the entity
carries no NPI):
  source_url, source_host, bundle_source_file, format, resource_type,
  resource_id, npi, npi_valid, retrieved_at, split_at,
  sha256   -- of the CANONICAL resource JSON (sorted keys, tight separators), so
              the same resource always hashes the same regardless of byte layout
  uuid5    -- uuid5(FIXED_NAMESPACE, "{source_url}#{resource_type}/{resource_id}")
              so it is stable across re-runs and unique per that tuple (AC12).
"""

import hashlib
import json
import uuid
from datetime import datetime, timezone
from urllib.parse import urlparse

from npi_check import is_valid_npi

# FIXED namespace constant -- must never change, or every uuid5 would shift and
# split files would stop de-duplicating against prior runs (AC12).
FIXED_NAMESPACE = uuid.UUID("1e6f4d2a-3c5b-4a7e-9f81-0b2d6c4a8e13")

# The FHIR NPI identifier system.
NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"


def canonical_json_bytes(*, obj) -> bytes:
    """Deterministic serialization for hashing: sorted keys, tight separators,
    UTF-8. Two structurally-equal resources hash identically regardless of the
    server's original byte layout."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False).encode("utf-8")


def sha256_of(*, obj) -> str:
    """SHA-256 hex of the canonical JSON of `obj`."""
    return hashlib.sha256(canonical_json_bytes(obj=obj)).hexdigest()


def compute_uuid5(*, source_url: str, resource_type: str, resource_id: str) -> str:
    """uuid5 over the FIXED namespace and the tuple that identifies the entity."""
    name = f"{source_url}#{resource_type}/{resource_id}"
    return str(uuid.uuid5(FIXED_NAMESPACE, name))


def extract_npi_from_fhir(*, resource: dict):
    """Return the NPI string from resource.identifier[system=us-npi], or None."""
    for ident in (resource.get("identifier") or []):
        if isinstance(ident, dict) and ident.get("system") == NPI_SYSTEM:
            value = ident.get("value")
            if value:
                return str(value)
    return None


def build_provenance(*, source_url: str, bundle_source_file: str, fmt: str,
                     resource: dict, resource_type: str, resource_id: str,
                     npi, retrieved_at: str) -> dict:
    """
    Build the provenance block for one split entity.

    Args:
        source_url: the URL the raw bundle/file was fetched from.
        bundle_source_file: the raw mirror path the entity was split out of.
        fmt: 'fhir-plannet' or 'machine-readable-json'.
        resource: the resource/entry object (used for the canonical-JSON sha256).
        resource_type: FHIR ResourceType, or 'entry' for MRJSON.
        resource_id: FHIR resource.id, or the 0-based entry index for MRJSON.
        npi: the NPI string if the entity carries one, else None.
        retrieved_at: ISO-8601 timestamp the raw file was retrieved (its mtime).
    """
    npi_str = str(npi) if npi is not None else None
    return {
        "source_url": source_url,
        "source_host": urlparse(source_url).netloc or "",
        "bundle_source_file": bundle_source_file,
        "format": fmt,
        "resource_type": resource_type,
        "resource_id": resource_id,
        "npi": npi_str,
        "npi_valid": is_valid_npi(npi=npi_str) if npi_str else False,
        "retrieved_at": retrieved_at,
        # A2 (known, accepted for v1): split_at is regenerated each run, so a
        # re-split churns the wrapper bytes (and one S3 object version) even
        # though path/uuid5/sha256 are stable. Preserving it would require a
        # backend READ primitive (the StorageBackend interface has only
        # write/exists/open_append); that interface expansion isn't justified for
        # a cosmetic, non-correctness churn on a versioned bucket. Revisit if
        # object-version cost matters at scale.
        "split_at": datetime.now(timezone.utc).isoformat(),
        "sha256": sha256_of(obj=resource),
        "uuid5": compute_uuid5(source_url=source_url, resource_type=resource_type,
                               resource_id=resource_id),
    }
