"""Shared fixtures + fakes for the payer-slurp test suite.

The hardened fetcher's SSRF guard forbids pointing the real transport at a
loopback stub, so the transport tests inject:
  * a FAKE resolver (drives the SSRF / rebinding refusals deterministically), and
  * a FAKE connection factory (drives redirect / streaming / byte-cap / retry
    paths without a real socket).
Everything else is exercised on real fixtures + the real code paths.
"""

import json
import socket
import sys
from pathlib import Path

import pytest

# Make the repo modules importable (tests live in tests/).
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

# A real, Luhn-valid NPI (prefix 80840 + first 9 digits -> check digit 3).
VALID_NPI = "1234567893"
# A 10-digit number whose check digit is WRONG.
INVALID_NPI = "1234567890"


# --------------------------------------------------------------------------- #
# Fake HTTP transport (for hardened_fetch_payer transport paths)
# --------------------------------------------------------------------------- #
class FakeResponse:
    """Minimal http.client.HTTPResponse stand-in."""

    def __init__(self, *, status, headers=None, body=b""):
        self.status = status
        self._headers = headers or {}
        self._body = body
        self._pos = 0

    def getheader(self, name):
        for k, v in self._headers.items():
            if k.lower() == name.lower():
                return v
        return None

    def read(self, n=-1):
        if self._pos >= len(self._body):
            return b""
        if n is None or n < 0:
            chunk = self._body[self._pos:]
            self._pos = len(self._body)
        else:
            chunk = self._body[self._pos:self._pos + n]
            self._pos += len(chunk)
        return chunk


class FakeConnection:
    """Records the request and hands back a preconfigured FakeResponse."""

    def __init__(self, *, response, host, pinned_ip):
        self._response = response
        self.host = host
        self.pinned_ip = pinned_ip
        self.method = None
        self.path = None
        self.headers = None
        self.closed = False

    def request(self, method, path, headers=None):
        self.method = method
        self.path = path
        self.headers = headers or {}

    def getresponse(self):
        return self._response

    def close(self):
        self.closed = True


class FakeConnectionFactory:
    """Callable(host=, pinned_ip=) that pops the next queued response per hop."""

    def __init__(self, responses):
        self._responses = list(responses)
        self.connections = []
        self._i = 0

    def __call__(self, *, host, pinned_ip):
        resp = self._responses[self._i]
        self._i += 1
        conn = FakeConnection(response=resp, host=host, pinned_ip=pinned_ip)
        self.connections.append(conn)
        return conn


def make_resolver(mapping=None, *, default="93.184.216.34"):
    """Build a getaddrinfo-shaped resolver. `mapping` maps host -> ip (or None to
    raise gaierror). Unmapped hosts resolve to `default` (a public IP)."""
    mapping = mapping or {}

    def _resolver(host, port, proto=None):
        ip = mapping.get(host, default)
        if ip is None:
            raise socket.gaierror(f"no such host: {host}")
        return [(socket.AF_INET, socket.SOCK_STREAM, proto or 0, "", (ip, port))]

    return _resolver


# --------------------------------------------------------------------------- #
# FHIR / MRJSON fixture builders
# --------------------------------------------------------------------------- #
def plannet_bundle_bytes():
    bundle = {
        "resourceType": "Bundle",
        "type": "collection",
        "entry": [
            {"resource": {
                "resourceType": "Practitioner",
                "id": "prac-1",
                "identifier": [
                    {"system": "http://hl7.org/fhir/sid/us-npi", "value": VALID_NPI}
                ],
                "name": [{"family": "Smith", "given": ["Ada"]}],
            }},
            {"resource": {
                "resourceType": "Organization",
                "id": "org-1",
                "name": "Acme Health",
            }},
        ],
    }
    return json.dumps(bundle).encode("utf-8")


def single_plannet_resource_bytes():
    res = {
        "resourceType": "InsurancePlan",
        "id": "plan-1",
        "name": "Gold PPO",
    }
    return json.dumps(res).encode("utf-8")


def mrjson_bytes():
    arr = [
        {"npi": VALID_NPI, "type": "Individual", "plans": ["planA"]},
        {"npi": INVALID_NPI, "type": "Facility", "plans": ["planB"]},
    ]
    return json.dumps(arr).encode("utf-8")


def index_bytes():
    doc = {"links": [
        "https://example.org/a.json",
        "https://example.org/b.json",
        "/c.json",
    ]}
    return json.dumps(doc).encode("utf-8")


def other_bytes():
    return json.dumps({"hello": "world", "count": 5}).encode("utf-8")


def ndjson_bytes():
    """FHIR NDJSON: one Plan-Net resource per line (the FHIR Bulk Data $export
    shape). Mixes an NPI-bearing Practitioner, an Organization, and an id-less
    Location so split tests exercise both the real-id and fallback-id paths."""
    lines = [
        {"resourceType": "Practitioner", "id": "prac-1",
         "identifier": [{"system": "http://hl7.org/fhir/sid/us-npi", "value": VALID_NPI}],
         "name": [{"family": "Smith", "given": ["Ada"]}]},
        {"resourceType": "Organization", "id": "org-1", "name": "Acme Health"},
        {"resourceType": "Location", "name": "Downtown Clinic"},  # NO id
    ]
    return b"\n".join(json.dumps(x).encode("utf-8") for x in lines) + b"\n"


def ndjson_idless_bytes():
    """NDJSON where NO line carries an id -> the splitter must mint a DISTINCT
    line-scoped fallback id per line (a naive per-line index would collide every
    uuid5, since uuid5 is keyed on source_url + resource_type + resource_id)."""
    lines = [
        {"resourceType": "Location", "name": "Clinic A"},
        {"resourceType": "Location", "name": "Clinic B"},
        {"resourceType": "Location", "name": "Clinic C"},
    ]
    return b"\n".join(json.dumps(x).encode("utf-8") for x in lines) + b"\n"


def pretty_plannet_bundle_bytes():
    """A SINGLE Plan-Net Bundle, pretty-printed across many lines. It is one JSON
    document (not NDJSON) -- the multi-line layout must NOT be misread as NDJSON."""
    return json.dumps(json.loads(plannet_bundle_bytes()), indent=2).encode("utf-8")


# --------------------------------------------------------------------------- #
# FHIR Plan-Net harvest fixtures (Step-10 FHIR mode): CapabilityStatements and
# paginated searchset Bundles, driven through the injected fake transport.
# --------------------------------------------------------------------------- #
PLAN_NET_7 = ["InsurancePlan", "Location", "Organization",
              "OrganizationAffiliation", "Practitioner", "PractitionerRole",
              "HealthcareService"]


def _cap_resource(rt, *, search=True):
    interactions = [{"code": "read"}]
    if search:
        interactions.append({"code": "search-type"})
    return {"type": rt, "interaction": interactions}


def plannet_capability_bytes(*, types=None, security=None, instantiates=None,
                             implementation_guide=None):
    """A CapabilityStatement. Defaults to a clean public Plan-Net directory: the
    full Plan-Net search set advertised, NO clinical types, NO auth stanza."""
    types = types if types is not None else list(PLAN_NET_7)
    cs = {
        "resourceType": "CapabilityStatement",
        "status": "active",
        "fhirVersion": "4.0.1",
        "rest": [{
            "mode": "server",
            "resource": [_cap_resource(rt) for rt in types],
        }],
    }
    if security is not None:
        cs["rest"][0]["security"] = security
    if instantiates is not None:
        cs["instantiates"] = instantiates
    if implementation_guide is not None:
        cs["implementationGuide"] = implementation_guide
    return json.dumps(cs).encode("utf-8")


def plannet_capability_via_ig_bytes():
    """A CapabilityStatement that is Plan-Net purely by IG citation (its advertised
    resource set is deliberately sparse, so ONLY the IG signal can pass it)."""
    return plannet_capability_bytes(
        types=["InsurancePlan"],
        instantiates=[
            "http://hl7.org/fhir/us/davinci-pdex-plan-net/CapabilityStatement/plan-net"],
    )


def oauth_security():
    return {"service": [{"coding": [{
        "system": "http://terminology.hl7.org/CodeSystem/restful-security-service",
        "code": "OAuth"}], "text": "OAuth2 using SMART-on-FHIR profile"}]}


def oauth_uris_security():
    """A security stanza whose ONLY auth signal is the standard SMART `oauth-uris`
    extension (no service.coding) -- the N5-widened discriminator must still treat
    it as auth-required."""
    return {"extension": [{
        "url": "http://fhir-registry.smarthealthit.org/StructureDefinition/oauth-uris",
        "extension": [
            {"url": "token", "valueUri": "https://auth.example.org/token"},
            {"url": "authorize", "valueUri": "https://auth.example.org/authorize"},
        ]}]}


def basic_auth_security():
    """A security stanza declaring HTTP Basic auth -- an 'unrecognized' (non-open)
    service code the N5-widened discriminator must treat as auth-required."""
    return {"service": [{"coding": [{
        "system": "http://terminology.hl7.org/CodeSystem/restful-security-service",
        "code": "Basic"}], "text": "HTTP Basic"}]}


def cors_only_security():
    """A security stanza advertising ONLY CORS -- an explicitly-open code that must
    NOT be treated as an auth requirement (a public Plan-Net directory may set it)."""
    return {"cors": True, "service": [{"coding": [{
        "system": "http://terminology.hl7.org/CodeSystem/restful-security-service",
        "code": "cors"}], "text": "CORS"}]}


def clinical_capability_bytes():
    """A patient-access CLINICAL CapabilityStatement (Humana-like): clinical types
    present AND OAuth mandated -> the discriminator MUST reject it."""
    return plannet_capability_bytes(
        types=PLAN_NET_7 + ["Patient", "Coverage", "ExplanationOfBenefit"],
        security=oauth_security())


def searchset_page_bytes(*, next_url=None, entry_type="Practitioner", npi=None):
    """A FHIR searchset Bundle page carrying one Plan-Net resource, with an
    OPTIONAL link[relation=next] to drive pagination."""
    resource = {"resourceType": entry_type, "id": entry_type.lower() + "-1"}
    if npi:
        resource["identifier"] = [
            {"system": "http://hl7.org/fhir/sid/us-npi", "value": npi}]
    bundle = {
        "resourceType": "Bundle",
        "type": "searchset",
        "entry": [{"resource": resource}],
        "link": [{"relation": "self", "url": "https://x/self"}],
    }
    if next_url:
        bundle["link"].append({"relation": "next", "url": next_url})
    return json.dumps(bundle).encode("utf-8")


@pytest.fixture
def raw_mirror(tmp_path):
    """A populated raw mirror under tmp_path/raw with one of each class."""
    root = tmp_path / "raw"
    (root / "example.org" / "data").mkdir(parents=True)
    (root / "example.org" / "data" / "bundle.json").write_bytes(plannet_bundle_bytes())
    (root / "example.org" / "single.json").write_bytes(single_plannet_resource_bytes())
    (root / "example.org" / "mrjson.json").write_bytes(mrjson_bytes())
    (root / "example.org" / "index.json").write_bytes(index_bytes())
    (root / "example.org" / "junk.json").write_bytes(other_bytes())
    return root


# --------------------------------------------------------------------------- #
# Step-40 validation fixtures: a RICH, complete split tree (all 7 FHIR types +
# fully-populated MRJSON entries) so the advisory inlaw suite has real data to
# validate. Kept SEPARATE from raw_mirror so Step 20/30's exact-count tests are
# untouched.
# --------------------------------------------------------------------------- #
NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"
# A second Luhn-valid NPI (distinct from VALID_NPI) for a second FHIR entity.
VALID_NPI_2 = "1245319599"


def complete_plannet_bundle_bytes():
    """A Bundle carrying ALL 7 Da Vinci PDex Plan-Net types, InsurancePlan with an
    identifier, and 10-digit NPIs declared under the us-npi system."""
    def entry(rt, extra=None):
        res = {"resourceType": rt, "id": rt.lower() + "-1"}
        if extra:
            res.update(extra)
        return {"resource": res}

    bundle = {
        "resourceType": "Bundle",
        "type": "collection",
        "entry": [
            entry("InsurancePlan", {
                "identifier": [{"system": "http://example.org/plan", "value": "GOLD-1"}],
                "name": "Gold PPO"}),
            entry("Location", {"name": "Downtown Clinic"}),
            entry("Organization", {
                "identifier": [{"system": NPI_SYSTEM, "value": VALID_NPI}],
                "name": "Acme Health"}),
            entry("OrganizationAffiliation", {"active": True}),
            entry("Practitioner", {
                "identifier": [{"system": NPI_SYSTEM, "value": VALID_NPI_2}],
                "name": [{"family": "Smith", "given": ["Ada"]}]}),
            entry("PractitionerRole", {"active": True}),
            entry("HealthcareService", {"name": "Cardiology"}),
        ],
    }
    return json.dumps(bundle).encode("utf-8")


def _spec_address(*, state="NJ", zip_="07030"):
    """One spec-shaped Address Sub-Type object (docs/specific_requirements.md)."""
    return {"address": "1 Main St", "address2": "Suite 200", "city": "Hoboken",
            "state": state, "zip": zip_, "phone": "1112223333"}


def _spec_plan(*, ma_plan_id="H1234-001-002", state="NJ", zip_="07030"):
    """One spec-shaped Plans Sub-Type object with a nested addresses[] array."""
    return {"maPlanId": ma_plan_id, "year": 2027,
            "addresses": [_spec_address(state=state, zip_=zip_)],
            "specialty": ["207Q00000X"], "accepting": "Accepting",
            "networkId": "NET-001"}


def _spec_entry(*, npi=None, etype="Individual", ma_plan_id="H1234-001-002",
                state="NJ", zip_="07030", last_updated="2026-01-15"):
    """One spec-shaped MRJSON entry: core fields at top level, maPlanId under
    plans[], and state/zip under plans[].addresses[] (the real nesting)."""
    return {"npi": npi or VALID_NPI, "type": etype,
            "lastUpdatedOn": last_updated,
            "plans": [_spec_plan(ma_plan_id=ma_plan_id, state=state, zip_=zip_)]}


def rich_mrjson_bytes():
    """MRJSON entries with EVERY spec field populated and valid, correctly NESTED:
    maPlanId under plans[], state/zip under plans[].addresses[]."""
    arr = [
        _spec_entry(npi=VALID_NPI, etype="Individual",
                    ma_plan_id="H1234-001-002", state="NJ", zip_="07030",
                    last_updated="2026-01-15"),
        _spec_entry(npi="9876543210", etype="Facility",
                    ma_plan_id="H9999-010-020", state="NY", zip_="10001",
                    last_updated="2026-02-20"),
    ]
    return json.dumps(arr).encode("utf-8")


def spec_mrjson_bad_maplanid_bytes():
    """Spec-shaped, but plans[].maPlanId is malformed -> MrjsonMaPlanIdFormat FAILS."""
    return json.dumps([_spec_entry(ma_plan_id="TOTALLY-BAD-FORMAT")]).encode("utf-8")


def spec_mrjson_bad_state_bytes():
    """Spec-shaped, but plans[].addresses[].state is not 2-letter -> STATE check FAILS."""
    return json.dumps([_spec_entry(state="New Jersey")]).encode("utf-8")


def spec_mrjson_bad_zip_bytes():
    """Spec-shaped, but plans[].addresses[].zip is not 5-digit -> ZIP check FAILS."""
    return json.dumps([_spec_entry(zip_="7030")]).encode("utf-8")


def build_split_tree(tmp_path, *, host="pay.example.org", mrjson=None, bundle=None):
    """Write a raw mirror (complete bundle + rich MRJSON) and run the real Step-30
    split. Returns the split root (a Path). Provenance (sha256/uuid5) is REAL."""
    from storage import LocalDirBackend
    from step_30_split import SplitOrchestrator

    raw = tmp_path / "raw" / host
    raw.mkdir(parents=True, exist_ok=True)
    (raw / "bundle.json").write_bytes(bundle if bundle is not None
                                      else complete_plannet_bundle_bytes())
    (raw / "mrjson.json").write_bytes(mrjson if mrjson is not None
                                      else rich_mrjson_bytes())
    split = tmp_path / "split"
    SplitOrchestrator.run(
        raw_root=str(tmp_path / "raw"),
        split_backend=LocalDirBackend(root=str(split)),
        lineage_rel_path="data_lineage.csv", sample_every_n=500)
    return split


@pytest.fixture
def validation_split(tmp_path):
    """A complete, all-valid split tree ready for Step-40 advisory validation."""
    return build_split_tree(tmp_path)
