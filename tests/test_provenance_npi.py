"""NPI Luhn + provenance identifiers (canonical sha256, stable/unique uuid5)."""

from npi_check import is_valid_npi
from provenance import (
    canonical_json_bytes, sha256_of, compute_uuid5, extract_npi_from_fhir,
    build_provenance, FIXED_NAMESPACE, NPI_SYSTEM,
)
from conftest import VALID_NPI, INVALID_NPI


# --- NPI Luhn check ----------------------------------------------------------
def test_valid_npi():
    assert is_valid_npi(npi=VALID_NPI) is True


def test_invalid_npi_bad_check_digit():
    assert is_valid_npi(npi=INVALID_NPI) is False


def test_npi_wrong_length():
    assert is_valid_npi(npi="123") is False
    assert is_valid_npi(npi="12345678901") is False


def test_npi_accepts_int():
    assert is_valid_npi(npi=int(VALID_NPI)) is True


def test_npi_none():
    assert is_valid_npi(npi=None) is False


# --- canonical JSON + sha256 stability ---------------------------------------
def test_canonical_json_is_key_order_independent():
    a = {"b": 1, "a": 2, "c": {"y": 1, "x": 2}}
    b = {"a": 2, "c": {"x": 2, "y": 1}, "b": 1}
    assert canonical_json_bytes(obj=a) == canonical_json_bytes(obj=b)
    assert sha256_of(obj=a) == sha256_of(obj=b)


# --- uuid5 stability + uniqueness (AC12) -------------------------------------
def test_uuid5_stable_for_same_tuple():
    u1 = compute_uuid5(source_url="https://x/y", resource_type="Practitioner",
                       resource_id="p1")
    u2 = compute_uuid5(source_url="https://x/y", resource_type="Practitioner",
                       resource_id="p1")
    assert u1 == u2


def test_uuid5_unique_per_tuple():
    u1 = compute_uuid5(source_url="https://x/y", resource_type="Practitioner",
                       resource_id="p1")
    u2 = compute_uuid5(source_url="https://x/y", resource_type="Practitioner",
                       resource_id="p2")
    u3 = compute_uuid5(source_url="https://x/z", resource_type="Practitioner",
                       resource_id="p1")
    assert len({u1, u2, u3}) == 3


# --- NPI extraction from FHIR identifier -------------------------------------
def test_extract_npi_from_fhir():
    res = {"identifier": [{"system": NPI_SYSTEM, "value": VALID_NPI}]}
    assert extract_npi_from_fhir(resource=res) == VALID_NPI


def test_extract_npi_absent():
    assert extract_npi_from_fhir(resource={"identifier": []}) is None
    assert extract_npi_from_fhir(resource={}) is None


# --- full provenance block ---------------------------------------------------
def test_build_provenance_all_fields():
    res = {"resourceType": "Practitioner", "id": "p1",
           "identifier": [{"system": NPI_SYSTEM, "value": VALID_NPI}]}
    prov = build_provenance(
        source_url="https://example.org/data/bundle.json",
        bundle_source_file="example.org/data/bundle.json",
        fmt="fhir-plannet", resource=res, resource_type="Practitioner",
        resource_id="p1", npi=VALID_NPI, retrieved_at="2026-09-09T00:00:00+00:00")
    for field in ("source_url", "source_host", "bundle_source_file", "format",
                  "resource_type", "resource_id", "npi", "npi_valid",
                  "retrieved_at", "split_at", "sha256", "uuid5"):
        assert field in prov
    assert prov["source_host"] == "example.org"
    assert prov["npi"] == VALID_NPI
    assert prov["npi_valid"] is True
    assert prov["sha256"] == sha256_of(obj=res)


def test_build_provenance_npi_valid_false_for_bad_npi():
    res = {"resourceType": "Organization", "id": "o1"}
    prov = build_provenance(
        source_url="https://example.org/x", bundle_source_file="example.org/x",
        fmt="fhir-plannet", resource=res, resource_type="Organization",
        resource_id="o1", npi=None, retrieved_at="2026-09-09T00:00:00+00:00")
    assert prov["npi"] is None
    assert prov["npi_valid"] is False
