"""Step 10 FHIR Plan-Net harvest mode (WI-1..WI-7) + the data-quality report.

Every path is driven OFFLINE through the injected fake transport (fake resolver +
fake connection factory) -- ZERO live egress -- plus the REAL Humana canary
CapabilityStatement fixture for the WI-3 negative assertion. The safety gates are
proven to BLOCK (clinical skip, off-host/private next-link, non-:443), not just to
pass something clean (EICAR pattern).
"""

import csv
import json
from pathlib import Path

import pytest

from step_10_download import (
    ResponseFormat, URLParser, FhirTarget, PlanNetDiscriminator, FhirConfig,
    FhirHarvester, DataQualityReport, DownloadOrchestrator, ConfigLoader,
    _HarvestCheckpoint,
)
from hardened_fetch_payer import HardenedPayerFetcher
from storage import LocalDirBackend
from step_20_classify import ClassifyOrchestrator, PLAN_NET_TYPES
from step_30_split import SplitOrchestrator
from mirror_paths import iter_mirror_files
from conftest import (
    FakeResponse, FakeConnectionFactory, make_resolver,
    plannet_capability_bytes, plannet_capability_via_ig_bytes,
    clinical_capability_bytes, oauth_security, searchset_page_bytes,
    mrjson_bytes, index_bytes, VALID_NPI, PLAN_NET_7,
    oauth_uris_security, basic_auth_security, cors_only_security,
)

FIXTURES = Path(__file__).resolve().parent / "fixtures"

# A Da Vinci PDex Plan-Net IG citation -- lets a CapabilityStatement pass the
# STRICT discriminator with a DELIBERATELY sparse advertised type set, so a
# pagination/enumeration test can pin exactly which endpoints get queried.
_IG = ["http://hl7.org/fhir/us/davinci-pdex-plan-net/CapabilityStatement/plan-net"]


def _plannet_cs(types):
    """A Plan-Net CapabilityStatement advertising exactly `types` (each search-
    enabled), passing the discriminator via its IG citation."""
    return plannet_capability_bytes(types=types, instantiates=_IG)


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #
def _resp(body=b"{}", status=200, headers=None):
    return FakeResponse(status=status, headers=headers or {}, body=body)


def _harvester(tmp_path, responses, *, resolver_map=None, config=None,
               freshness_days=0, out=None, fetch_max_retries=None, raw_backend=None):
    """Build a FhirHarvester over the fake transport; returns
    (harvester, dq_report, output_dir, connection_factory). `fetch_max_retries=1`
    makes a 5xx raise TransientError immediately (no backoff sleep). Pass
    `raw_backend` to exercise the S3-mirror / Fargate-retry-resume path."""
    factory = FakeConnectionFactory(responses)
    fetcher_kw = {} if fetch_max_retries is None else {"max_retries": fetch_max_retries}
    fetcher = HardenedPayerFetcher(
        resolver=make_resolver(resolver_map or {}), connection_factory=factory,
        **fetcher_kw)
    # Fixed clock: DQ timestamps must be deterministic so idempotency and
    # cross-run byte-identity assertions hold (no wall-clock in tests).
    dq = DataQualityReport(now=lambda: "2026-01-01T00:00:00+00:00")
    output_dir = str(out or (tmp_path / "raw"))
    h = FhirHarvester(
        output_dir=output_dir, fetcher=fetcher, config=config or FhirConfig(),
        dq_report=dq, freshness_days=freshness_days, raw_backend=raw_backend)
    return h, dq, output_dir, factory


# =========================================================================== #
# WI-1: route by Response Format
# =========================================================================== #
def test_route_fhir_vs_doccrawl():
    assert ResponseFormat.route(response_format="FHIR JSON") == ResponseFormat.FHIR
    assert ResponseFormat.route(response_format="Machine-readable JSON") == ResponseFormat.DOC_CRAWL
    assert ResponseFormat.route(response_format="") == ResponseFormat.DOC_CRAWL
    # A label naming an *index* is a doc-crawl seed even if it says "fhir".
    assert ResponseFormat.route(response_format="FHIR index") == ResponseFormat.DOC_CRAWL


def test_parse_rows_carries_format(tmp_path):
    csv_path = tmp_path / "urls.csv"
    csv_path.write_text(
        "Contract ID,URL,Response Format\n"
        "H1,https://fhir.humana.com/api,FHIR JSON\n"
        "H2,https://mr.example.org/mr.json,Machine-readable JSON\n"
        "H3,https://a.org/x https://a.org/y,FHIR JSON\n")
    rows = URLParser.parse_rows(csv_path=str(csv_path))
    assert rows == [
        (["https://fhir.humana.com/api"], "FHIR JSON", "H1"),
        (["https://mr.example.org/mr.json"], "Machine-readable JSON", "H2"),
        (["https://a.org/x", "https://a.org/y"], "FHIR JSON", "H3"),
    ]


def test_parse_csv_flat_shape_preserved(tmp_path):
    """WI-8 regression: the legacy flat parse_csv is unchanged (list of URLs)."""
    csv_path = tmp_path / "urls.csv"
    csv_path.write_text("URL\nhttps://a.org/x https://b.org/y\n\nhttps://c.org/z\n")
    assert URLParser.parse_csv(csv_path=str(csv_path)) == [
        "https://a.org/x", "https://b.org/y", "https://c.org/z"]


def test_run_dispatches_fhir_row_to_harvester_mrjson_to_doccrawl(tmp_path, monkeypatch):
    """WI-1 AC: a FHIR row goes to the FHIR harvester, an MRJSON row to doc-crawl."""
    calls = {"fhir": []}

    def _fake_harvest(self, *, urls, contract_id=""):
        calls["fhir"].append(urls)
        return []

    monkeypatch.setattr(FhirHarvester, "harvest_row", _fake_harvest)

    csv_path = tmp_path / "urls.csv"
    csv_path.write_text(
        "URL,Response Format\n"
        "https://fhir.example.org/api,FHIR JSON\n"
        "https://mr.example.org/mr.json,Machine-readable JSON\n")

    # doc-crawl fetch of the MRJSON url (mrjson has no crawlable urls -> phase 2 no-op).
    factory = FakeConnectionFactory([_resp(mrjson_bytes())])
    fetcher = HardenedPayerFetcher(resolver=make_resolver(), connection_factory=factory)
    DownloadOrchestrator.run(
        csv_path=str(csv_path), output_dir=str(tmp_path / "raw"),
        freshness_days=0, fetcher=fetcher)

    assert calls["fhir"] == [["https://fhir.example.org/api"]]  # FHIR row only
    # The MRJSON row reached the doc-crawl fetcher (byte-identical legacy path).
    assert factory.connections[0].path == "/mr.json"


# =========================================================================== #
# WI-2: base derivation + /metadata probe URL
# =========================================================================== #
def test_derive_bare_base():
    t = FhirTarget.derive(urls=["https://fhir.humana.com/api"])
    assert t.base_url == "https://fhir.humana.com/api"
    assert t.probe_url == "https://fhir.humana.com/api/metadata"
    assert t.explicit_endpoints == {}


def test_derive_metadata_suffixed():
    u = "https://api-ahp-prd.safhir.io/v1/api/provider-directory/metadata"
    t = FhirTarget.derive(urls=[u])
    assert t.probe_url == u                       # probed as-is
    assert t.base_url == "https://api-ahp-prd.safhir.io/v1/api/provider-directory"


def test_derive_trailing_type_segment():
    u = "https://us107.ir4.edifecscloud.com/lac/fhir/pd/R4/Practitioner"
    t = FhirTarget.derive(urls=[u])
    assert t.base_url == "https://us107.ir4.edifecscloud.com/lac/fhir/pd/R4"
    assert t.probe_url == "https://us107.ir4.edifecscloud.com/lac/fhir/pd/R4/metadata"


def test_derive_explicit_endpoints():
    base = "https://apif1.aetna.com/fhir/v1/providerdirectorydata"
    urls = [f"{base}/{seg}" for seg in
            ["healthcareservice", "insuranceplan", "location", "organization",
             "organizationaffiliation", "practitioner", "practitionerrole"]]
    t = FhirTarget.derive(urls=urls)
    assert t.base_url == base
    assert t.probe_url == base + "/metadata"
    assert set(t.explicit_endpoints) == set(PLAN_NET_TYPES)
    assert t.explicit_endpoints["PractitionerRole"] == base + "/practitionerrole"


def test_derive_document_is_probe_as_is():
    u = "https://d17y0kd1bpes7q.cloudfront.net/cms-mpf/CY2027/H1722/index.json"
    t = FhirTarget.derive(urls=[u])
    assert t.probe_url == u
    assert t.probe_is_document is True


def test_derive_respects_custom_metadata_suffix():
    t = FhirTarget.derive(urls=["https://x.org/api"], metadata_suffix="/fhir-metadata/")
    assert t.probe_url == "https://x.org/api/fhir-metadata"


# =========================================================================== #
# WI-3: Plan-Net discriminator (pure, negative-tested, STRICT)
# =========================================================================== #
def test_discriminator_accepts_search_set():
    v = PlanNetDiscriminator.classify(
        capability_statement=json.loads(plannet_capability_bytes()))
    assert v.is_plan_net is True
    assert v.reason == "advertises-plannet-search-set"


def test_discriminator_accepts_ig_citation():
    v = PlanNetDiscriminator.classify(
        capability_statement=json.loads(plannet_capability_via_ig_bytes()))
    assert v.is_plan_net is True
    assert v.reason == "cites-plannet-ig"


def test_discriminator_rejects_clinical_types():
    v = PlanNetDiscriminator.classify(
        capability_statement=json.loads(clinical_capability_bytes()))
    assert v.is_plan_net is False
    assert v.reason.startswith("clinical-types:")


def test_discriminator_rejects_oauth_only():
    cs = json.loads(plannet_capability_bytes(security=oauth_security()))
    v = PlanNetDiscriminator.classify(capability_statement=cs)
    assert v.is_plan_net is False
    assert v.reason == "auth-required"


def test_discriminator_negative_override_wins_over_positive():
    """A single clinical type overrides BOTH positive signals (IG + full set)."""
    cs = json.loads(plannet_capability_bytes(
        instantiates=["http://hl7.org/fhir/us/davinci-pdex-plan-net"]))
    cs["rest"][0]["resource"].append({"type": "Patient",
                                      "interaction": [{"code": "search-type"}]})
    v = PlanNetDiscriminator.classify(capability_statement=cs)
    assert v.is_plan_net is False
    assert v.reason.startswith("clinical-types:")


def test_discriminator_rejects_non_capabilitystatement():
    v = PlanNetDiscriminator.classify(
        capability_statement={"resourceType": "Bundle"})
    assert v.is_plan_net is False
    assert v.reason == "not-a-capabilitystatement"


def test_discriminator_real_canary_is_not_plannet():
    """AC: the REAL Humana canary CapabilityStatement is a clinical/authn server
    and MUST be classified NOT Plan-Net (proves the heuristic on a live artifact)."""
    cs = json.loads((FIXTURES / "humana_capabilitystatement.json").read_bytes())
    v = PlanNetDiscriminator.classify(capability_statement=cs)
    assert v.is_plan_net is False
    assert v.reason.startswith("clinical-types:")


# =========================================================================== #
# WI-2 AC: probe outcomes -> flag + skip, ZERO resource GETs, run continues
# =========================================================================== #
def test_probe_400_flags_and_skips(tmp_path):
    """A bare base whose /metadata 400s attempts the WI-2b base fallback; when the
    base ALSO 400s the source is genuinely dead -> flagged metadata-4xx, nothing
    deferred, and ZERO resource GETs (no page tree written under the source)."""
    h, dq, out, factory = _harvester(
        tmp_path, [_resp(status=400, body=b"bad"), _resp(status=400, body=b"bad")])
    deferred = h.harvest_row(urls=["https://fhir.example.org/api"])
    assert deferred == []
    assert len(factory.connections) == 2                 # /metadata probe + base attempt
    assert not list((Path(out) / "fhir.example.org").rglob("*.json"))   # zero resource GETs
    assert dq.rows[0]["reason_code"] == "metadata-4xx"


def test_probe_non_json_flags_and_skips(tmp_path):
    h, dq, out, factory = _harvester(tmp_path, [_resp(body=b"<html>not json</html>")])
    h.harvest_row(urls=["https://fhir.example.org/api"])
    assert len(factory.connections) == 1
    assert dq.rows[0]["reason_code"] == "metadata-non-json"


def test_probe_non_capabilitystatement_flags_and_skips(tmp_path):
    body = json.dumps({"resourceType": "OperationOutcome"}).encode()
    h, dq, out, factory = _harvester(tmp_path, [_resp(body=body)])
    h.harvest_row(urls=["https://fhir.example.org/api"])
    assert len(factory.connections) == 1
    assert dq.rows[0]["reason_code"] == "metadata-not-capabilitystatement"


def test_probe_401_is_auth_gated(tmp_path):
    h, dq, out, factory = _harvester(tmp_path, [_resp(status=401, body=b"no")])
    h.harvest_row(urls=["https://fhir.example.org/api"])
    assert dq.rows[0]["reason_code"] == "auth-gated"


# =========================================================================== #
# WI-2b: bare-base recovery -- a SYNTHESIZED /metadata that 400/404s but whose
# base itself serves a directory index / CapabilityStatement / Bundle is
# recovered, not silently dropped (recovers static-index payers). Every existing
# guard (auth-gated, concrete-doc, explicit-endpoints, off-host redirect) still
# blocks the fallback; all offline through the fake transport, ZERO live egress.
# =========================================================================== #
def test_bare_base_4xx_recovers_index_to_doccrawl(tmp_path):
    """The load-bearing recovery: bare base, /metadata 400s, the base serves a
    url-list/index -> the base is DEFERRED to doc-crawl. A deferral is not a
    quality failure. Exactly two GETs: the /metadata probe + the base fallback."""
    h, dq, out, factory = _harvester(
        tmp_path, [_resp(status=400, body=b"bad"), _resp(index_bytes())])
    deferred = h.harvest_row(urls=["https://fhir.example.org/api"])
    assert deferred == ["https://fhir.example.org/api"]
    assert len(factory.connections) == 2                 # /metadata probe + base GET
    assert dq.rows == []


def test_bare_base_4xx_recovers_capabilitystatement(tmp_path):
    """Bare base, /metadata 404s, but the base ITSELF serves a Plan-Net
    CapabilityStatement -> harvested normally (not deferred), zero DQ flags."""
    cs = _plannet_cs(["Practitioner"])
    h, dq, out, factory = _harvester(
        tmp_path,
        [_resp(status=404, body=b"nope"), _resp(cs),
         _resp(searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI))])
    deferred = h.harvest_row(urls=["https://fhir.example.org/api"])
    assert deferred == []
    assert (Path(out) / "fhir.example.org" / "api" / "Practitioner" / "0001.json").exists()
    assert dq.rows == []


def test_bare_base_4xx_recovers_bundle(tmp_path):
    """Bare base, /metadata 400s, the base serves a searchset Bundle -> stored, not
    deferred. The Bundle path re-fetches the BASE (not the 400'd /metadata) as
    page 1: probe(400) + sniff + page1 = 3 GETs."""
    bundle = searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI)  # no next
    h, dq, out, factory = _harvester(
        tmp_path, [_resp(status=400, body=b"bad"), _resp(bundle), _resp(bundle)])
    deferred = h.harvest_row(urls=["https://fhir.example.org/api"])
    assert deferred == []
    assert (Path(out) / "fhir.example.org" / "api" / "Bundle" / "0001.json").exists()
    assert dq.rows == []


def test_bare_base_401_does_not_fall_back(tmp_path):
    """An auth-gated (401) /metadata is NEVER retried against the base -- exactly one
    GET, flagged auth-gated (we do not probe around an authentication wall)."""
    h, dq, out, factory = _harvester(tmp_path, [_resp(status=401, body=b"no")])
    deferred = h.harvest_row(urls=["https://fhir.example.org/api"])
    assert deferred == []
    assert len(factory.connections) == 1                 # NO base fallback GET
    assert dq.rows[0]["reason_code"] == "auth-gated"


def test_concrete_document_4xx_does_not_fall_back(tmp_path):
    """A concrete document that 404s is a genuine dead link, not a bare base: no
    /metadata was synthesized, so there is no base to fall back to -- one GET,
    flagged metadata-4xx."""
    h, dq, out, factory = _harvester(tmp_path, [_resp(status=404, body=b"gone")])
    deferred = h.harvest_row(urls=["https://fhir.example.org/ProviderIndex.json"])
    assert deferred == []
    assert len(factory.connections) == 1                 # NO fallback for a document
    assert dq.rows[0]["reason_code"] == "metadata-4xx"


def test_explicit_endpoint_row_4xx_does_not_fall_back(tmp_path):
    """An authoritative explicit-endpoint row whose /metadata 400s is NOT recovered
    via a base GET (the endpoints, not a base directory doc, are the source of
    truth) -- one GET, flagged metadata-4xx."""
    base = "https://fhir.example.org/api"
    urls = [f"{base}/practitioner", f"{base}/location"]
    h, dq, out, factory = _harvester(tmp_path, [_resp(status=400, body=b"bad")])
    deferred = h.harvest_row(urls=urls)
    assert deferred == []
    assert len(factory.connections) == 1                 # NO base fallback GET
    assert dq.rows[0]["reason_code"] == "metadata-4xx"


def test_bare_base_fallback_off_host_redirect_refused(tmp_path):
    """/metadata 400s; the base GET 30x-redirects OFF-host -> refused on the resolved
    final URL (the off-host body is never stored/deferred), flagged
    metadata-off-host-redirect."""
    redirect = FakeResponse(status=302,
                            headers={"Location": "https://evil.other/index"}, body=b"")
    h, dq, out, factory = _harvester(
        tmp_path, [_resp(status=400, body=b"bad"), redirect, _resp(index_bytes())])
    deferred = h.harvest_row(urls=["https://fhir.example.org/api"])
    assert deferred == []
    assert dq.rows[0]["reason_code"] == "metadata-off-host-redirect"


# =========================================================================== #
# WI-3 AC (EICAR): a clinical CapabilityStatement BLOCKS -> zero resource GETs
# =========================================================================== #
def test_clinical_metadata_blocks_zero_resource_gets(tmp_path):
    h, dq, out, factory = _harvester(tmp_path, [_resp(clinical_capability_bytes())])
    deferred = h.harvest_row(urls=["https://fhir.example.org/api"])
    assert deferred == []
    assert len(factory.connections) == 1                 # probe ONLY, no resource GET
    assert dq.rows[0]["reason_code"] == "clinical"
    # No page tree was written under the source.
    assert not list((Path(out) / "fhir.example.org").rglob("*.json"))


# =========================================================================== #
# WI-4: resource enumeration (from metadata, and from an explicit row)
# =========================================================================== #
def test_enumerate_from_metadata_only_advertised_search(tmp_path):
    """Only advertised(search) ∩ PLAN_NET_TYPES are queried; no GET for others."""
    cs = _plannet_cs(["Practitioner", "Location"])
    responses = [_resp(cs),
                 _resp(searchset_page_bytes(entry_type="Location")),
                 _resp(searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI))]
    h, dq, out, factory = _harvester(tmp_path, responses)
    h.harvest_row(urls=["https://fhir.example.org/api"])
    base = Path(out) / "fhir.example.org" / "api"
    assert (base / "Location" / "0001.json").exists()
    assert (base / "Practitioner" / "0001.json").exists()
    # No unadvertised type was fetched: exactly probe + 2 endpoints.
    assert len(factory.connections) == 3


def test_enumerate_from_explicit_row_is_authoritative(tmp_path):
    base = "https://apif1.aetna.com/fhir/v1/providerdirectorydata"
    urls = [f"{base}/{seg}" for seg in
            ["healthcareservice", "insuranceplan", "location", "organization",
             "organizationaffiliation", "practitioner", "practitionerrole"]]
    # probe (Plan-Net CS) + 7 explicit endpoint pages (each single page, no next).
    responses = [_resp(plannet_capability_bytes())] + [
        _resp(searchset_page_bytes(entry_type=rt)) for rt in sorted(PLAN_NET_TYPES)]
    h, dq, out, factory = _harvester(tmp_path, responses)
    h.harvest_row(urls=urls)
    src = Path(out) / "apif1.aetna.com" / "fhir" / "v1" / "providerdirectorydata"
    for rt in PLAN_NET_TYPES:
        assert (src / rt / "0001.json").exists(), rt
    assert len(factory.connections) == 8                 # probe + 7 endpoints


# =========================================================================== #
# WI-5: safe Bundle pagination (same-host, cap, cycle, private-IP refuse)
# =========================================================================== #
def test_pagination_two_pages_both_stored_and_split(tmp_path):
    cs = _plannet_cs(["Practitioner"])
    p1 = searchset_page_bytes(next_url="https://fhir.example.org/api/Practitioner?page=2",
                              npi=VALID_NPI)
    p2 = searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI)
    h, dq, out, factory = _harvester(tmp_path, [_resp(cs), _resp(p1), _resp(p2)])
    h.harvest_row(urls=["https://fhir.example.org/api"])

    prac = Path(out) / "fhir.example.org" / "api" / "Practitioner"
    assert (prac / "0001.json").exists() and (prac / "0002.json").exists()
    assert len(factory.connections) == 3                 # probe + 2 pages

    # Step 30 splits BOTH pages' entries (2 Practitioner resources).
    split = tmp_path / "split"
    SplitOrchestrator.run(raw_root=out, split_backend=LocalDirBackend(root=str(split)),
                          lineage_rel_path="data_lineage.csv", sample_every_n=500)
    prac_split = list(split.rglob("fhir-plannet/Practitioner/*.json"))
    assert len(prac_split) == 2


def test_pagination_off_host_next_refused(tmp_path):
    cs = _plannet_cs(["Practitioner"])
    p1 = searchset_page_bytes(next_url="https://evil.other/steal?page=2", npi=VALID_NPI)
    off = searchset_page_bytes(entry_type="Practitioner")   # must NOT be fetched
    h, dq, out, factory = _harvester(tmp_path, [_resp(cs), _resp(p1), _resp(off)])
    h.harvest_row(urls=["https://fhir.example.org/api"])

    prac = Path(out) / "fhir.example.org" / "api" / "Practitioner"
    assert (prac / "0001.json").exists()
    assert not (prac / "0002.json").exists()
    assert len(factory.connections) == 2                 # probe + p1 only; off-host NOT fetched
    assert any(r["reason_code"] == "pagination-off-host" for r in dq.rows)


def test_pagination_private_ip_next_refused(tmp_path):
    """With same-host disabled, an off-host next that resolves to a PRIVATE IP is
    still refused by the hardened fetcher's SSRF guard (never fetched)."""
    cs = _plannet_cs(["Practitioner"])
    p1 = searchset_page_bytes(next_url="https://internal.evil/p2", npi=VALID_NPI)
    private = searchset_page_bytes(entry_type="Practitioner")   # must NOT be fetched
    h, dq, out, factory = _harvester(
        tmp_path, [_resp(cs), _resp(p1), _resp(private)],
        resolver_map={"internal.evil": "127.0.0.1"},
        config=FhirConfig(same_host=False))
    h.harvest_row(urls=["https://fhir.example.org/api"])

    prac = Path(out) / "fhir.example.org" / "api" / "Practitioner"
    assert (prac / "0001.json").exists() and not (prac / "0002.json").exists()
    assert len(factory.connections) == 2                 # SSRF refusal before a socket to p2
    assert any(r["reason_code"] == "pagination-error" for r in dq.rows)


def test_pagination_cycle_terminates(tmp_path):
    cs = _plannet_cs(["Practitioner"])
    self_url = "https://fhir.example.org/api/Practitioner"
    p1 = searchset_page_bytes(next_url=self_url, npi=VALID_NPI)  # next -> itself
    h, dq, out, factory = _harvester(tmp_path, [_resp(cs), _resp(p1)])
    h.harvest_row(urls=["https://fhir.example.org/api"])
    prac = Path(out) / "fhir.example.org" / "api" / "Practitioner"
    assert (prac / "0001.json").exists() and not (prac / "0002.json").exists()
    assert len(factory.connections) == 2
    assert any(r["reason_code"] == "pagination-cycle" for r in dq.rows)


def test_pagination_cap_terminates(tmp_path):
    cs = _plannet_cs(["Practitioner"])
    ep = "https://fhir.example.org/api/Practitioner"
    p1 = searchset_page_bytes(next_url=ep + "?p=2", npi=VALID_NPI)
    p2 = searchset_page_bytes(next_url=ep + "?p=3", npi=VALID_NPI)
    h, dq, out, factory = _harvester(
        tmp_path, [_resp(cs), _resp(p1), _resp(p2)], config=FhirConfig(max_pages=2))
    h.harvest_row(urls=["https://fhir.example.org/api"])
    prac = Path(out) / "fhir.example.org" / "api" / "Practitioner"
    assert (prac / "0001.json").exists() and (prac / "0002.json").exists()
    assert not (prac / "0003.json").exists()
    assert len(factory.connections) == 3                 # probe + p1 + p2, capped before p3
    assert any(r["reason_code"] == "pagination-cap" for r in dq.rows)


# =========================================================================== #
# WI-6: deterministic layout + manifest; Step 20 classifies; re-run byte-stable
# =========================================================================== #
def _plannet_single_page_responses():
    return [_resp(_plannet_cs(["Practitioner"])),
            _resp(searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI))]


def test_manifest_layout_and_step20_classifies(tmp_path):
    h, dq, out, factory = _harvester(tmp_path, _plannet_single_page_responses())
    h.harvest_row(urls=["https://fhir.example.org/api"])

    page = Path(out) / "fhir.example.org" / "api" / "Practitioner" / "0001.json"
    assert page.exists()

    manifest = Path(out) / "_harvest" / "fhir.example.org__api.json"
    assert manifest.exists()
    m = json.loads(manifest.read_bytes())
    assert m["host"] == "fhir.example.org" and m["base_path"] == "api"
    f0 = m["files"][0]
    assert set(f0) == {"request_url", "resource_type", "page_index", "sha256",
                       "num_bytes", "next_followed"}
    assert f0["resource_type"] == "Practitioner" and f0["page_index"] == 1
    assert f0["next_followed"] is False

    # Step 20 classifies the page fhir-plannet and does NOT see _harvest/.
    split = tmp_path / "split"
    counts = ClassifyOrchestrator.run(
        raw_root=out, split_backend=LocalDirBackend(root=str(split)),
        report_rel_path="classification.csv", sample_every_n=500)
    assert counts["fhir-plannet"] == 1
    rows = list(csv.DictReader((split / "classification.csv").open()))
    assert len(rows) == 1                                 # manifest excluded


def test_manifest_byte_stable_on_rerun(tmp_path):
    out = str(tmp_path / "raw")
    h1, _, _, _ = _harvester(tmp_path, _plannet_single_page_responses(), out=out)
    h1.harvest_row(urls=["https://fhir.example.org/api"])
    first = (Path(out) / "_harvest" / "fhir.example.org__api.json").read_bytes()
    h2, _, _, _ = _harvester(tmp_path, _plannet_single_page_responses(), out=out)
    h2.harvest_row(urls=["https://fhir.example.org/api"])
    second = (Path(out) / "_harvest" / "fhir.example.org__api.json").read_bytes()
    assert first == second                                # deterministic, no wall-clock


def test_iter_mirror_files_skips_harvest_dir(tmp_path):
    root = tmp_path / "raw"
    (root / "host" / "api" / "Practitioner").mkdir(parents=True)
    (root / "host" / "api" / "Practitioner" / "0001.json").write_bytes(b"{}")
    (root / "_harvest").mkdir()
    (root / "_harvest" / "host__api.json").write_bytes(b"{}")
    (root / "_harvest" / "data_quality_report.csv").write_bytes(b"url\n")
    files = [str(p.relative_to(root)) for p in iter_mirror_files(raw_root=str(root))]
    assert files == ["host/api/Practitioner/0001.json"]


# =========================================================================== #
# WI-7: idempotent per-source harvest (freshness skip + scoped replace)
# =========================================================================== #
def test_fresh_source_is_skipped_without_fetch(tmp_path):
    h, dq, out, factory = _harvester(
        tmp_path, [], freshness_days=1)   # no responses queued -> no fetch may happen
    # Pre-write a fresh manifest for the source.
    man = Path(out) / "_harvest" / "fhir.example.org__api.json"
    man.parent.mkdir(parents=True, exist_ok=True)
    man.write_text(json.dumps({"files": []}))
    deferred = h.harvest_row(urls=["https://fhir.example.org/api"])
    assert deferred == []
    assert len(factory.connections) == 0                 # whole source skipped


def test_reharvest_replaces_shrinking_page_set_no_collateral(tmp_path):
    out = str(tmp_path / "raw")
    src = Path(out) / "fhir.example.org" / "api" / "Practitioner"

    # A neighbouring doc-crawl file on the SAME host must survive the scoped delete.
    neighbour = Path(out) / "fhir.example.org" / "other" / "keep.json"
    neighbour.parent.mkdir(parents=True, exist_ok=True)
    neighbour.write_bytes(b'{"keep": true}')

    # Run 1: three Practitioner pages.
    ep = "https://fhir.example.org/api/Practitioner"
    r1 = [_resp(_plannet_cs(["Practitioner"])),
          _resp(searchset_page_bytes(next_url=ep + "?p=2", npi=VALID_NPI)),
          _resp(searchset_page_bytes(next_url=ep + "?p=3", npi=VALID_NPI)),
          _resp(searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI))]
    h1, _, _, _ = _harvester(tmp_path, r1, out=out)
    h1.harvest_row(urls=["https://fhir.example.org/api"])
    assert {p.name for p in src.glob("*.json")} == {"0001.json", "0002.json", "0003.json"}

    # Run 2 (not fresh): a single Practitioner page must REPLACE the set.
    r2 = _plannet_single_page_responses()
    h2, _, _, _ = _harvester(tmp_path, r2, out=out)
    h2.harvest_row(urls=["https://fhir.example.org/api"])
    assert {p.name for p in src.glob("*.json")} == {"0001.json"}   # 2 & 3 gone
    assert neighbour.exists()                                       # no collateral


# =========================================================================== #
# NEW deliverable: payer data-quality report (URLs + reason codes, no PII)
# =========================================================================== #
def test_data_quality_report_written_and_idempotent(tmp_path):
    dq = DataQualityReport()
    dq.add(url="https://fhir.humana.com/api",
           probe_url="https://fhir.humana.com/api/metadata",
           reason_code="clinical", detail="clinical-types:Patient")
    out = str(tmp_path / "raw")
    p1 = dq.write(output_dir=out)
    assert p1 == Path(out) / "_harvest" / "data_quality_report.csv"
    first = p1.read_bytes()
    # Re-writing the SAME accumulated rows is byte-stable (single-writer, truncate).
    assert dq.write(output_dir=out).read_bytes() == first

    rows = list(csv.DictReader(p1.open()))
    assert rows[0]["url"] == "https://fhir.humana.com/api"
    assert rows[0]["reason_code"] == "clinical"
    # No PII columns -- URLs + reason codes + provenance metadata only.
    assert set(rows[0]) == {"url", "probe_url", "reason_code", "detail",
                            "source_host", "timestamp", "http_status", "contract_id"}
    # source_host is auto-derived from the URL; timestamp is present (ISO-8601).
    assert rows[0]["source_host"] == "fhir.humana.com"
    assert rows[0]["timestamp"]  # non-empty stamp


def test_clean_run_writes_no_report(tmp_path):
    dq = DataQualityReport()
    out = str(tmp_path / "raw")
    assert dq.write(output_dir=out) is None
    assert not (Path(out) / "_harvest" / "data_quality_report.csv").exists()


def test_clean_run_removes_stale_report(tmp_path):
    """D1: a clean re-run (zero flagged rows) must UNLINK a stale report left by a
    prior run, not leave a now-false file on disk."""
    out = str(tmp_path / "raw")
    stale = Path(out) / "_harvest" / "data_quality_report.csv"
    stale.parent.mkdir(parents=True, exist_ok=True)
    stale.write_text("url,probe_url,reason_code,detail\nhttps://old/,,clinical,old\n")
    assert stale.exists()                                 # pre-seeded stale report

    dq = DataQualityReport()                              # zero rows this run
    assert dq.write(output_dir=out) is None
    assert not stale.exists()                             # unlinked, no false report


# =========================================================================== #
# PO ruling: non-:443 FHIR base -> flag + skip (do NOT relax the :443 guard)
# =========================================================================== #
def test_non_443_base_flagged_and_skipped(tmp_path):
    h, dq, out, factory = _harvester(tmp_path, [])   # never fetched
    deferred = h.harvest_row(urls=["https://data.healthlx.com:8004/LEONHEALTH/"])
    assert deferred == []
    assert len(factory.connections) == 0             # short-circuited before any fetch
    assert dq.rows[0]["reason_code"] == "non-443-port"


# =========================================================================== #
# PO ruling: a mislabeled url-list/index document is handed to doc-crawl
# =========================================================================== #
def test_document_url_list_deferred_to_doccrawl(tmp_path):
    h, dq, out, factory = _harvester(tmp_path, [_resp(index_bytes())])
    deferred = h.harvest_row(
        urls=["https://d17y0kd1bpes7q.cloudfront.net/cms-mpf/H1722/index.json"])
    assert deferred == ["https://d17y0kd1bpes7q.cloudfront.net/cms-mpf/H1722/index.json"]
    assert dq.rows == []                              # a deferral is NOT a quality failure


def test_probe_bundle_stored_and_paginated(tmp_path):
    """A 'FHIR JSON' document that serves a searchset Bundle is stored + paginated.
    The probe fetch content-sniffs the Bundle, then pagination re-fetches the same
    URL as page 1 (hence b1 is queued twice: once for the sniff, once as page 1)."""
    b1 = searchset_page_bytes(
        next_url="https://fhir.example.org/data.json?p=2", npi=VALID_NPI)
    b2 = searchset_page_bytes(entry_type="Organization")
    h, dq, out, factory = _harvester(tmp_path, [_resp(b1), _resp(b1), _resp(b2)])
    deferred = h.harvest_row(urls=["https://fhir.example.org/data.json"])
    assert deferred == []
    bundle_dir = Path(out) / "fhir.example.org" / "data.json" / "Bundle"
    assert (bundle_dir / "0001.json").exists() and (bundle_dir / "0002.json").exists()


# =========================================================================== #
# Config knobs
# =========================================================================== #
def test_config_loader_reads_fhir_knobs(monkeypatch):
    monkeypatch.setenv("MAX_FHIR_PAGES_PER_RESOURCE", "42")
    monkeypatch.setenv("FHIR_SAME_HOST_PAGINATION", "false")
    monkeypatch.setenv("FHIR_METADATA_SUFFIX", "/fhir-meta")
    monkeypatch.setenv("MAX_FHIR_PAGE_BYTES", "12345")
    monkeypatch.setenv("MAX_FHIR_SOURCE_BYTES", "67890")
    cfg = ConfigLoader.build_fhir_config()
    assert cfg.max_pages == 42
    assert cfg.same_host is False
    assert cfg.metadata_suffix == "fhir-meta"
    assert cfg.max_page_bytes == 12345          # F1 knob
    assert cfg.max_source_bytes == 67890        # N4 knob


def test_config_loader_fhir_defaults(monkeypatch):
    for k in ("MAX_FHIR_PAGES_PER_RESOURCE", "FHIR_SAME_HOST_PAGINATION",
              "FHIR_METADATA_SUFFIX", "MAX_FHIR_PAGE_BYTES", "MAX_FHIR_SOURCE_BYTES"):
        monkeypatch.delenv(k, raising=False)
    cfg = ConfigLoader.build_fhir_config()
    # N4: the per-resource page cap default was lowered from 1000 to 200.
    assert cfg.max_pages == 200 and cfg.same_host is True
    assert cfg.metadata_suffix == "metadata"
    assert cfg.max_page_bytes == 64 * 1024 * 1024          # F1 default 64 MiB
    assert cfg.max_source_bytes == 2 * 1024 * 1024 * 1024  # N4 default 2 GiB


# =========================================================================== #
# SECURITY-REVIEW NEGATIVE TESTS (F1/F2/F3 + N1..N5)
# Each proves a hardening control BLOCKS the hostile input, with ZERO live
# egress -- driven entirely through the injected fake transport.
# =========================================================================== #

def _padded_searchset(*, pad: int, next_url=None):
    """A valid searchset Bundle page inflated with a padding field so its encoded
    size exceeds a chosen per-page byte cap (F1 oversize-page driver)."""
    resource = {"resourceType": "Practitioner", "id": "practitioner-1",
                "identifier": [{"system": "http://hl7.org/fhir/sid/us-npi",
                                "value": VALID_NPI}],
                "_pad": "x" * pad}
    bundle = {"resourceType": "Bundle", "type": "searchset",
              "entry": [{"resource": resource}],
              "link": [{"relation": "self", "url": "https://x/self"}]}
    if next_url:
        bundle["link"].append({"relation": "next", "url": next_url})
    return json.dumps(bundle).encode("utf-8")


# --- F1: untrusted-JSON DoS -- the harvester's OWN smaller-capped fetcher ---- #
def test_f1_oversize_page_rejected_source_flagged_run_continues(tmp_path):
    """F1: a resource page larger than MAX_FHIR_PAGE_BYTES is rejected mid-stream by
    the harvester's own smaller-capped fetcher (never reaching json.loads), the
    source is flagged, the page is NOT stored, and the run continues."""
    cs = _plannet_cs(["Practitioner"])          # small: passes the tiny cap
    big = _padded_searchset(pad=200_000)        # ~200 KB >> the 4 KiB cap below
    h, dq, out, factory = _harvester(
        tmp_path, [_resp(cs), _resp(big)],
        config=FhirConfig(max_page_bytes=4096))
    deferred = h.harvest_row(urls=["https://fhir.example.org/api"])

    assert deferred == []                        # run continues (no crash, no defer)
    prac = Path(out) / "fhir.example.org" / "api" / "Practitioner"
    assert not (prac / "0001.json").exists()     # oversize page discarded, not stored
    row = next(r for r in dq.rows if r["reason_code"] == "pagination-error")
    assert "exceeds" in row["detail"]            # rejected by the byte cap, not decoded


def test_f1_oversize_metadata_rejected_zero_resource_gets(tmp_path):
    """F1 (probe path): an oversize /metadata body is rejected by the capped fetcher
    before json.loads; the source is flagged and ZERO resource GETs are attempted."""
    h, dq, out, factory = _harvester(
        tmp_path, [_resp(clinical_capability_bytes())],
        config=FhirConfig(max_page_bytes=32))    # smaller than any real CS body
    deferred = h.harvest_row(urls=["https://fhir.example.org/api"])
    assert deferred == []
    assert len(factory.connections) == 1         # probe only; no resource GET
    assert dq.rows[0]["reason_code"] == "metadata-oversize"


def test_f1_frozen_module_cap_untouched():
    """F1 invariant: the capped fetcher is a SECOND instance -- the base fetcher's
    (frozen-module) max_download_bytes is never mutated by deriving the harvester."""
    base = HardenedPayerFetcher(
        resolver=make_resolver(),
        connection_factory=FakeConnectionFactory([]),
        max_download_bytes=512 * 1024 * 1024)
    FhirHarvester(output_dir="/tmp/x", fetcher=base,
                  config=FhirConfig(max_page_bytes=64 * 1024 * 1024),
                  dq_report=DataQualityReport(), freshness_days=0)
    assert base._max_download_bytes == 512 * 1024 * 1024   # base untouched
    capped = FhirHarvester._capped_fetcher(base=base, max_bytes=64 * 1024 * 1024)
    assert capped._max_download_bytes == 64 * 1024 * 1024
    assert capped is not base


# --- F2: same-host pin on the RESOLVED final URL (probe AND pagination) ------ #
def test_f2_probe_redirects_off_host_refused(tmp_path):
    """F2: a same-host /metadata probe that 30x-redirects OFF-host is refused on the
    resolved final URL and flagged -- the redirected body is not used, ZERO
    resource GETs happen."""
    redirect = FakeResponse(status=302,
                            headers={"Location": "https://evil.other/meta"}, body=b"")
    h, dq, out, factory = _harvester(
        tmp_path, [redirect, _resp(_plannet_cs(["Practitioner"]))])
    deferred = h.harvest_row(urls=["https://fhir.example.org/api"])

    assert deferred == []
    assert len(factory.connections) == 2         # 302 + off-host body; no resource GET
    assert not list((Path(out) / "fhir.example.org").rglob("*.json"))
    assert dq.rows[0]["reason_code"] == "metadata-off-host-redirect"


def test_f2_pagination_next_redirects_off_host_discarded(tmp_path):
    """F2: a SAME-host `next` string whose fetch 30x-redirects off-host is discarded
    on the resolved final URL (wrong provenance) -- the page is deleted, the source
    flagged, pagination stops."""
    cs = _plannet_cs(["Practitioner"])
    ep = "https://fhir.example.org/api/Practitioner"
    p1 = searchset_page_bytes(next_url=ep + "?page=2", npi=VALID_NPI)  # same-host next
    redirect = FakeResponse(status=302,
                            headers={"Location": "https://evil.other/p2"}, body=b"")
    off_body = searchset_page_bytes(entry_type="Practitioner")        # off-host landing
    h, dq, out, factory = _harvester(
        tmp_path, [_resp(cs), _resp(p1), redirect, _resp(off_body)])
    h.harvest_row(urls=["https://fhir.example.org/api"])

    prac = Path(out) / "fhir.example.org" / "api" / "Practitioner"
    assert (prac / "0001.json").exists()          # page 1 (same-host) kept
    assert not (prac / "0002.json").exists()       # off-host-redirected page discarded
    assert len(factory.connections) == 4           # probe + p1 + (302 + off-host body)
    assert any(r["reason_code"] == "pagination-off-host-redirect" for r in dq.rows)


# --- F3: per-source blast-radius isolation ---------------------------------- #
def test_f3_one_crashing_source_skipped_others_harvest(tmp_path, monkeypatch):
    """F3: an UNCAUGHT error in one FHIR source is flagged 'harvest-error' and the
    run continues -- the other FHIR source still harvests fully, and the report is
    written (in the finally) recording the crashed source."""
    bad = "https://bad.example.org/api"
    good = "https://good.example.org/api"
    csv_path = tmp_path / "urls.csv"
    csv_path.write_text(
        "URL,Response Format\n"
        f"{bad},FHIR JSON\n"
        f"{good},FHIR JSON\n")

    real = FhirHarvester.harvest_row

    def _maybe_crash(self, *, urls, contract_id=""):
        if urls and "bad.example.org" in urls[0]:
            raise RuntimeError("boom in source")   # simulate an unexpected crash
        return real(self, urls=urls, contract_id=contract_id)

    monkeypatch.setattr(FhirHarvester, "harvest_row", _maybe_crash)

    # Only the GOOD source touches the transport: probe (CS) + 1 Practitioner page.
    factory = FakeConnectionFactory(_plannet_single_page_responses())
    fetcher = HardenedPayerFetcher(resolver=make_resolver(), connection_factory=factory)
    out = str(tmp_path / "raw")
    DownloadOrchestrator.run(csv_path=str(csv_path), output_dir=out,
                             freshness_days=0, fetcher=fetcher)

    # The good source harvested despite the bad one raising first.
    assert (Path(out) / "good.example.org" / "api" / "Practitioner" / "0001.json").exists()
    # The report survived the crash (written in the finally) and records the skip.
    report = Path(out) / "_harvest" / "data_quality_report.csv"
    rows = list(csv.DictReader(report.open()))
    assert any(r["reason_code"] == "harvest-error" and "bad.example.org" in r["url"]
               for r in rows)


# --- N1: CSV formula-injection guard ---------------------------------------- #
def test_n1_csv_formula_injection_neutralized(tmp_path):
    """N1: report cells beginning with = + - @ are prefixed with a single quote so a
    spreadsheet cannot execute a formula smuggled through a hostile URL/detail."""
    dq = DataQualityReport()
    dq.add(url="=cmd|'/c calc'!A1", probe_url="https://x/meta",
           reason_code="not-plannet", detail="+HYPERLINK(0)")
    dq.add(url="-2+3", probe_url="@SUM(1)", reason_code="not-plannet", detail="ok")
    p = dq.write(output_dir=str(tmp_path / "raw"))

    rows = list(csv.reader(p.open()))
    assert rows[1][0].startswith("'=")            # url cell defused
    assert rows[1][3].startswith("'+")            # detail cell defused
    assert rows[2][0].startswith("'-")            # leading '-' defused
    assert rows[2][1].startswith("'@")            # leading '@' defused


# --- N2: log / CSV-row injection guard (CR/LF + control chars) -------------- #
def test_n2_sanitize_log_strips_crlf_and_control_chars():
    """N2: CR/LF and other control characters are stripped from a fetched-content-
    derived string before it is logged, so it cannot forge a second log line."""
    from step_10_download import _sanitize_log
    clean = _sanitize_log("https://evil/\r\nFAKE 500 ERROR\x00\x1b[31m")
    assert "\r" not in clean and "\n" not in clean and "\x00" not in clean
    assert clean == "https://evil/FAKE 500 ERROR[31m"


def test_n2_report_cell_newlines_stripped_no_row_injection(tmp_path):
    """N2 (CSV): a newline smuggled into a URL must not split the report into extra
    rows -- control chars are stripped so header + one data row remain exactly."""
    dq = DataQualityReport()
    dq.add(url="https://x/\r\ninjected,row,cells", probe_url="",
           reason_code="not-plannet", detail="d")
    p = dq.write(output_dir=str(tmp_path / "raw"))
    rows = list(csv.reader(p.open()))
    assert len(rows) == 2                          # header + exactly ONE data row
    assert "\n" not in rows[1][0] and "\r" not in rows[1][0]


# --- N3: Step-20 recursion/depth bound on attacker-influenced stored pages --- #
def test_n3_collect_strings_depth_bounded():
    """N3: _collect_strings ignores leaves deeper than the depth bound rather than
    risking a native RecursionError on a hostile deeply-nested stored page."""
    from step_20_classify import _collect_strings, _MAX_JSON_DEPTH
    node = {"url": "https://shallow/"}
    deep = node
    for _ in range(_MAX_JSON_DEPTH + 50):
        child = {}
        deep["next"] = child
        deep = child
    deep["deepest"] = "https://too-deep/leaf"     # ONLY at the very bottom

    out: list = []
    _collect_strings(node, out)                    # must not raise
    assert "https://shallow/" in out               # shallow leaf collected
    assert "https://too-deep/leaf" not in out      # beyond the bound -> ignored


def test_n3_deeply_nested_json_classified_other_not_crash():
    """N3: a deeply-nested stored page (RecursionError from json.loads, or bounded
    collection) is classified 'other' rather than crashing Step 20."""
    from step_20_classify import _analyze
    data = (b'{"a":' * 4000) + b'1' + (b'}' * 4000)
    assert _analyze(data=data)["classification"] == "other"


# --- N4: per-source cumulative byte budget ---------------------------------- #
def test_n4_source_byte_budget_stops_and_flags(tmp_path):
    """N4: once a source's cumulative stored bytes exceed MAX_FHIR_SOURCE_BYTES,
    harvest of that source stops and is flagged -- the next page is never fetched."""
    cs = _plannet_cs(["Practitioner"])
    ep = "https://fhir.example.org/api/Practitioner"
    p1 = searchset_page_bytes(next_url=ep + "?p=2", npi=VALID_NPI)
    p2 = searchset_page_bytes(next_url=ep + "?p=3", npi=VALID_NPI)  # must NOT be fetched
    h, dq, out, factory = _harvester(
        tmp_path, [_resp(cs), _resp(p1), _resp(p2)],
        config=FhirConfig(max_source_bytes=10))    # tiny: page 1 blows the budget
    h.harvest_row(urls=["https://fhir.example.org/api"])

    prac = Path(out) / "fhir.example.org" / "api" / "Practitioner"
    assert (prac / "0001.json").exists()            # first page kept (within per-page cap)
    assert not (prac / "0002.json").exists()         # budget exhausted -> stopped
    assert len(factory.connections) == 2             # probe + p1 only; p2 never fetched
    assert any(r["reason_code"] == "source-byte-budget" for r in dq.rows)


# --- N5: widened clinical denylist + oauth-uris / unrecognized security ------ #
@pytest.mark.parametrize("clinical_type",
                         ["Claim", "ClaimResponse", "Encounter",
                          "Procedure", "DiagnosticReport"])
def test_n5_discriminator_rejects_widened_clinical_types(clinical_type):
    """N5: each newly-added clinical/claims type is a negative override even with a
    Plan-Net IG citation present."""
    cs = json.loads(plannet_capability_bytes(
        types=list(PLAN_NET_7) + [clinical_type], instantiates=_IG))
    v = PlanNetDiscriminator.classify(capability_statement=cs)
    assert v.is_plan_net is False
    assert v.reason.startswith("clinical-types:") and clinical_type in v.reason


def test_n5_discriminator_rejects_oauth_uris_extension():
    """N5: a SMART `oauth-uris` security EXTENSION (no service.coding) is treated as
    auth-required."""
    cs = json.loads(plannet_capability_bytes(security=oauth_uris_security()))
    v = PlanNetDiscriminator.classify(capability_statement=cs)
    assert v.is_plan_net is False and v.reason == "auth-required"


def test_n5_discriminator_rejects_unrecognized_security_service():
    """N5: an unrecognized (non-open) security.service code -- e.g. HTTP Basic -- is
    treated as auth-required, not silently allowed."""
    cs = json.loads(plannet_capability_bytes(security=basic_auth_security()))
    v = PlanNetDiscriminator.classify(capability_statement=cs)
    assert v.is_plan_net is False and v.reason == "auth-required"


def test_n5_discriminator_allows_cors_only_security():
    """N5 (no over-block): an explicitly-open code (CORS) is NOT an auth signal, so a
    public directory advertising only CORS still passes."""
    cs = json.loads(plannet_capability_bytes(security=cors_only_security()))
    v = PlanNetDiscriminator.classify(capability_statement=cs)
    assert v.is_plan_net is True


def test_n5_oauth_uris_metadata_blocks_zero_resource_gets(tmp_path):
    """N5 (EICAR, end-to-end): an oauth-uris-only CapabilityStatement blocks the
    whole source -- probe ONLY, zero resource GETs, flagged auth-gated."""
    h, dq, out, factory = _harvester(
        tmp_path, [_resp(plannet_capability_bytes(security=oauth_uris_security()))])
    deferred = h.harvest_row(urls=["https://fhir.example.org/api"])
    assert deferred == []
    assert len(factory.connections) == 1            # probe only; no resource GET
    assert dq.rows[0]["reason_code"] == "auth-gated"
    assert not list((Path(out) / "fhir.example.org").rglob("*.json"))


def test_n5_widened_clinical_metadata_blocks_zero_resource_gets(tmp_path):
    """N5 (EICAR, end-to-end): a widened-clinical (Claim) CapabilityStatement blocks
    the whole source -- probe ONLY, zero resource GETs, flagged clinical."""
    cs = plannet_capability_bytes(types=list(PLAN_NET_7) + ["Claim"], instantiates=_IG)
    h, dq, out, factory = _harvester(tmp_path, [_resp(cs)])
    deferred = h.harvest_row(urls=["https://fhir.example.org/api"])
    assert deferred == []
    assert len(factory.connections) == 1            # probe only; no resource GET
    assert dq.rows[0]["reason_code"] == "clinical"
    assert not list((Path(out) / "fhir.example.org").rglob("*.json"))


# =========================================================================== #
# WI-A2 / WI-A7: `_count` seeding of the INITIAL endpoint query only.
# The fake connection factory records each request's path (path?query), so a
# seeded first page is provable, and a server-provided `next` cursor is provably
# followed BYTE-FOR-BYTE (never re-seeded). Zero live egress.
# =========================================================================== #
def test_seed_count_unit_merges_preserves_and_guards():
    """WI-A2 AC: `_seed_count` merges `_count` into a bare endpoint, preserves any
    existing query + fragment, is a no-op for n<=0 / non-http / a pre-existing
    (case-insensitive) `_count`, and never alters scheme/host."""
    seed = FhirHarvester._seed_count
    # Bare endpoint -> _count appended.
    assert seed("https://h.org/api/Practitioner", 1000) == \
        "https://h.org/api/Practitioner?_count=1000"
    # Existing query preserved AND _count added.
    merged = seed("https://h.org/api/Practitioner?_lastUpdated=2020-01-01", 500)
    assert "_lastUpdated=2020-01-01" in merged and "_count=500" in merged
    # Fragment preserved.
    assert seed("https://h.org/api/Practitioner#frag", 10).endswith("#frag")
    # n<=0 -> unchanged (knob disabled).
    u = "https://h.org/api/Practitioner"
    assert seed(u, 0) == u and seed(u, -5) == u
    # Operator's own _count is NEVER clobbered (case-insensitive).
    assert seed("https://h.org/api/Practitioner?_count=5", 1000) == \
        "https://h.org/api/Practitioner?_count=5"
    assert seed("https://h.org/api/Practitioner?_COUNT=5", 1000) == \
        "https://h.org/api/Practitioner?_COUNT=5"
    # Non-http scheme -> unchanged.
    assert seed("ftp://h.org/x", 1000) == "ftp://h.org/x"


def test_seed_applied_to_initial_page_only_not_to_next(tmp_path):
    """WI-A2 AC (chokepoint): the FIRST endpoint fetch is seeded with `_count`; the
    server-provided `next` cursor is followed unchanged (no re-seed)."""
    cs = _plannet_cs(["Practitioner"])
    p1 = searchset_page_bytes(
        next_url="https://fhir.example.org/api/Practitioner?page=2", npi=VALID_NPI)
    p2 = searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI)
    h, dq, out, factory = _harvester(
        tmp_path, [_resp(cs), _resp(p1), _resp(p2)], config=FhirConfig(page_count=1000))
    h.harvest_row(urls=["https://fhir.example.org/api"])
    # connections: [0]=metadata probe, [1]=seeded page 1, [2]=next cursor un-seeded.
    assert factory.connections[1].path == "/api/Practitioner?_count=1000"
    assert factory.connections[2].path == "/api/Practitioner?page=2"


def test_seed_disabled_when_page_count_zero(tmp_path):
    """WI-A2 AC: FHIR_PAGE_COUNT<=0 disables seeding -- the initial query is bare
    (today's exact behavior is reproduced)."""
    cs = _plannet_cs(["Practitioner"])
    p1 = searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI)
    h, dq, out, factory = _harvester(
        tmp_path, [_resp(cs), _resp(p1)], config=FhirConfig(page_count=0))
    h.harvest_row(urls=["https://fhir.example.org/api"])
    assert factory.connections[1].path == "/api/Practitioner"   # no ?_count


def test_seed_applies_to_bundle_probe_path(tmp_path):
    """WI-A2 AC (no exemption): the `_harvest_bundle` probe_url path is seeded too --
    the metadata sniff fetch is un-seeded, but its re-fetch as Bundle page 1 carries
    `_count`."""
    b1 = searchset_page_bytes(
        next_url="https://fhir.example.org/data.json?p=2", npi=VALID_NPI)
    b2 = searchset_page_bytes(entry_type="Organization")
    h, dq, out, factory = _harvester(
        tmp_path, [_resp(b1), _resp(b1), _resp(b2)], config=FhirConfig(page_count=1000))
    h.harvest_row(urls=["https://fhir.example.org/data.json"])
    assert factory.connections[0].path == "/data.json"                 # probe sniff
    assert factory.connections[1].path == "/data.json?_count=1000"     # seeded page 1
    assert factory.connections[2].path == "/data.json?p=2"             # next un-seeded


def test_seeded_cycle_guard_still_terminates(tmp_path):
    """WI-A2: with seeding on, a `next` that points back at the BARE endpoint is
    still caught by the cycle guard (the seeded url aliases the bare endpoint)."""
    cs = _plannet_cs(["Practitioner"])
    self_url = "https://fhir.example.org/api/Practitioner"          # bare, un-seeded
    p1 = searchset_page_bytes(next_url=self_url, npi=VALID_NPI)
    h, dq, out, factory = _harvester(
        tmp_path, [_resp(cs), _resp(p1)], config=FhirConfig(page_count=1000))
    h.harvest_row(urls=["https://fhir.example.org/api"])
    prac = Path(out) / "fhir.example.org" / "api" / "Practitioner"
    assert (prac / "0001.json").exists() and not (prac / "0002.json").exists()
    assert len(factory.connections) == 2                           # probe + seeded p1 only
    assert any(r["reason_code"] == "pagination-cycle" for r in dq.rows)


def test_config_loader_reads_count_and_resume_knobs(monkeypatch):
    """WI-A1/A3 AC: the three new knobs are read from the environment."""
    monkeypatch.setenv("FHIR_PAGE_COUNT", "250")
    monkeypatch.setenv("FHIR_RESUME", "false")
    monkeypatch.setenv("FHIR_CHECKPOINT_EVERY_PAGES", "7")
    cfg = ConfigLoader.build_fhir_config()
    assert cfg.page_count == 250
    assert cfg.resume is False
    assert cfg.checkpoint_every_pages == 7


def test_config_loader_count_and_resume_defaults(monkeypatch):
    """WI-A1/A3 AC: defaults are page_count=1000, resume on, every=25 pages."""
    for k in ("FHIR_PAGE_COUNT", "FHIR_RESUME", "FHIR_CHECKPOINT_EVERY_PAGES"):
        monkeypatch.delenv(k, raising=False)
    cfg = ConfigLoader.build_fhir_config()
    assert cfg.page_count == 1000
    assert cfg.resume is True
    assert cfg.checkpoint_every_pages == 25


# =========================================================================== #
# WI-A4 / WI-A5 / WI-A6: resumable harvest via the per-source checkpoint sidecar.
# A kill is simulated by a save-hook that persists the periodic state then raises,
# leaving the exact on-disk state an OS SIGKILL would. All offline (fake transport).
# =========================================================================== #
def _kill_after_n_saves(monkeypatch, n):
    """Patch _HarvestCheckpoint.save to persist normally but raise _Killed once it
    has been called `n` times -- simulating an OS kill right after a periodic flush."""
    real_save = _HarvestCheckpoint.save
    state = {"calls": 0}

    class _Killed(Exception):
        pass

    def _save_then_maybe_kill(self):
        state["calls"] += 1
        real_save(self)
        if state["calls"] >= n:
            raise _Killed()

    monkeypatch.setattr(_HarvestCheckpoint, "save", _save_then_maybe_kill)
    return _Killed


def test_checkpoint_fingerprint_includes_page_count():
    """WI-A4 AC: the fingerprint changes with page_count (a re-seed invalidates a
    resume) and with the endpoint set, but is stable otherwise."""
    eps = {"Practitioner": "https://h/api/Practitioner"}
    fp_a = _HarvestCheckpoint.compute_fingerprint(endpoints=eps, page_count=1000)
    fp_b = _HarvestCheckpoint.compute_fingerprint(endpoints=eps, page_count=500)
    fp_c = _HarvestCheckpoint.compute_fingerprint(endpoints=eps, page_count=1000)
    fp_d = _HarvestCheckpoint.compute_fingerprint(
        endpoints={"Location": "https://h/api/Location"}, page_count=1000)
    assert fp_a == fp_c and fp_a != fp_b and fp_a != fp_d


def test_checkpoint_load_corrupt_or_missing_returns_none(tmp_path):
    """WI-A4 AC: a missing/corrupt/schema-incomplete checkpoint loads as None (no
    resume -> a safe fresh restart), never raising."""
    assert _HarvestCheckpoint.load(path=tmp_path / "nope.json") is None
    bad = tmp_path / "bad.json"
    bad.write_text("{ not json")
    assert _HarvestCheckpoint.load(path=bad) is None
    incomplete = tmp_path / "inc.json"
    incomplete.write_text(json.dumps({"base_url": "https://h/api"}))  # no fingerprint
    assert _HarvestCheckpoint.load(path=incomplete) is None


def test_checkpoint_sidecar_excluded_from_mirror_walk(tmp_path):
    """WI-A4 AC: the `_harvest/_checkpoint/` sidecar is under the reserved `_harvest/`
    tree, so Steps 20/30's mirror walk never sees it as payer content."""
    root = tmp_path / "raw"
    (root / "host" / "api" / "Practitioner").mkdir(parents=True)
    (root / "host" / "api" / "Practitioner" / "0001.json").write_bytes(b"{}")
    (root / "_harvest" / "_checkpoint").mkdir(parents=True)
    (root / "_harvest" / "_checkpoint" / "host__api.json").write_bytes(b"{}")
    files = [str(p.relative_to(root)) for p in iter_mirror_files(raw_root=str(root))]
    assert files == ["host/api/Practitioner/0001.json"]


def _resume_run1_responses(ep):
    """Probe + 2 pages (page 2 fetched, then the kill fires on its periodic save)."""
    return [_resp(_plannet_cs(["Practitioner"])),
            _resp(searchset_page_bytes(next_url=ep + "?p=2", npi=VALID_NPI)),
            _resp(searchset_page_bytes(next_url=ep + "?p=3", npi=VALID_NPI))]


def test_resume_after_kill_continues_from_cursor(tmp_path, monkeypatch):
    """WI-A5/A6 AC: a killed harvest resumes at page K+1 from the recorded `next`
    cursor -- NOT restarting page 1, NOT re-seeding -- and completes."""
    out = str(tmp_path / "raw")
    ep = "https://fhir.example.org/api/Practitioner"
    cfg = FhirConfig(checkpoint_every_pages=1)

    # Run 1: kill right after page 2's periodic checkpoint save. Saves fire as:
    # #1 = the initial fresh-checkpoint save, #2 = page 1's, #3 = page 2's.
    killed = _kill_after_n_saves(monkeypatch, 3)
    h1, _, _, f1 = _harvester(tmp_path, _resume_run1_responses(ep),
                              out=out, config=cfg, freshness_days=1)
    with pytest.raises(killed):
        h1.harvest_row(urls=["https://fhir.example.org/api"])
    monkeypatch.undo()

    ckpt = Path(out) / "_harvest" / "_checkpoint" / "fhir.example.org__api.json"
    assert ckpt.exists()                                   # sidecar persisted by the kill
    manifest = Path(out) / "_harvest" / "fhir.example.org__api.json"
    assert not manifest.exists()                           # kill -> no completion manifest

    # Run 2 (resume): probe again + fetch ONLY page 3 from the ?p=3 cursor.
    r2 = [_resp(_plannet_cs(["Practitioner"])),
          _resp(searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI))]
    h2, _, _, f2 = _harvester(tmp_path, r2, out=out, config=cfg, freshness_days=1)
    deferred = h2.harvest_row(urls=["https://fhir.example.org/api"])
    assert deferred == []
    # Resume followed the cursor (un-seeded), did NOT restart at a seeded page 1.
    assert f2.connections[1].path == "/api/Practitioner?p=3"
    assert len(f2.connections) == 2                        # probe + page 3 only

    prac = Path(out) / "fhir.example.org" / "api" / "Practitioner"
    assert {p.name for p in prac.glob("*.json")} == {"0001.json", "0002.json", "0003.json"}
    assert manifest.exists() and not ckpt.exists()         # completed + sidecar cleaned
    m = json.loads(manifest.read_bytes())
    assert [f["page_index"] for f in m["files"]] == [1, 2, 3]


def test_resume_result_is_byte_identical_to_uninterrupted(tmp_path, monkeypatch):
    """WI-A5 AC: a resumed harvest yields a manifest byte-for-byte identical to one
    produced by an uninterrupted run (deterministic, no wall-clock, same request
    URLs/hashes/next-followed flags)."""
    ep = "https://fhir.example.org/api/Practitioner"
    cfg = FhirConfig(checkpoint_every_pages=1)

    # Uninterrupted baseline (3 pages in one run).
    out_a = str(tmp_path / "a")
    ra = _resume_run1_responses(ep) + [
        _resp(searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI))]
    ha, _, _, _ = _harvester(tmp_path, ra, out=out_a, config=cfg, freshness_days=1)
    ha.harvest_row(urls=["https://fhir.example.org/api"])
    man_a = (Path(out_a) / "_harvest" / "fhir.example.org__api.json").read_bytes()

    # Killed-then-resumed run (kill after page 2's save -> #3; see the note above).
    out_b = str(tmp_path / "b")
    killed = _kill_after_n_saves(monkeypatch, 3)
    hb1, _, _, _ = _harvester(tmp_path, _resume_run1_responses(ep),
                              out=out_b, config=cfg, freshness_days=1)
    with pytest.raises(killed):
        hb1.harvest_row(urls=["https://fhir.example.org/api"])
    monkeypatch.undo()
    r2 = [_resp(_plannet_cs(["Practitioner"])),
          _resp(searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI))]
    hb2, _, _, _ = _harvester(tmp_path, r2, out=out_b, config=cfg, freshness_days=1)
    hb2.harvest_row(urls=["https://fhir.example.org/api"])
    man_b = (Path(out_b) / "_harvest" / "fhir.example.org__api.json").read_bytes()

    assert man_a == man_b


def test_resume_disabled_restarts_fresh(tmp_path, monkeypatch):
    """WI-A6 AC: with FHIR_RESUME off, a fresh matching checkpoint is ignored -- the
    source restarts at a seeded page 1 (today's non-resumable behavior)."""
    out = str(tmp_path / "raw")
    ep = "https://fhir.example.org/api/Practitioner"

    killed = _kill_after_n_saves(monkeypatch, 2)
    h1, _, _, _ = _harvester(tmp_path, _resume_run1_responses(ep), out=out,
                             config=FhirConfig(checkpoint_every_pages=1), freshness_days=1)
    with pytest.raises(killed):
        h1.harvest_row(urls=["https://fhir.example.org/api"])
    monkeypatch.undo()

    # Run 2 with resume OFF: a full fresh 1-page harvest, starting at a seeded page 1.
    r2 = [_resp(_plannet_cs(["Practitioner"])),
          _resp(searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI))]
    h2, _, _, f2 = _harvester(
        tmp_path, r2, out=out,
        config=FhirConfig(resume=False, page_count=1000), freshness_days=1)
    h2.harvest_row(urls=["https://fhir.example.org/api"])
    assert f2.connections[1].path == "/api/Practitioner?_count=1000"   # fresh seeded p1
    prac = Path(out) / "fhir.example.org" / "api" / "Practitioner"
    assert {p.name for p in prac.glob("*.json")} == {"0001.json"}      # replaced, not resumed


def test_resume_fingerprint_mismatch_restarts_fresh(tmp_path, monkeypatch):
    """WI-A6 AC: a checkpoint whose fingerprint no longer matches (page_count changed
    -> the seed changed) is NOT resumed; the source restarts fresh."""
    out = str(tmp_path / "raw")
    ep = "https://fhir.example.org/api/Practitioner"

    killed = _kill_after_n_saves(monkeypatch, 2)
    h1, _, _, _ = _harvester(tmp_path, _resume_run1_responses(ep), out=out,
                             config=FhirConfig(checkpoint_every_pages=1, page_count=1000),
                             freshness_days=1)
    with pytest.raises(killed):
        h1.harvest_row(urls=["https://fhir.example.org/api"])
    monkeypatch.undo()

    # Run 2 with a DIFFERENT page_count -> fingerprint mismatch -> fresh restart.
    r2 = [_resp(_plannet_cs(["Practitioner"])),
          _resp(searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI))]
    h2, _, _, f2 = _harvester(
        tmp_path, r2, out=out,
        config=FhirConfig(page_count=500, checkpoint_every_pages=1), freshness_days=1)
    h2.harvest_row(urls=["https://fhir.example.org/api"])
    assert f2.connections[1].path == "/api/Practitioner?_count=500"   # fresh seeded p1
    prac = Path(out) / "fhir.example.org" / "api" / "Practitioner"
    assert {p.name for p in prac.glob("*.json")} == {"0001.json"}


def test_checkpoint_every_zero_completes_without_periodic_save(tmp_path):
    """WI-A5 AC: FHIR_CHECKPOINT_EVERY_PAGES<=0 disables periodic flushes (no
    ZeroDivisionError); the on-exit save + completion still write the manifest and
    clean the sidecar."""
    out = str(tmp_path / "raw")
    ep = "https://fhir.example.org/api/Practitioner"
    r = [_resp(_plannet_cs(["Practitioner"])),
         _resp(searchset_page_bytes(next_url=ep + "?p=2", npi=VALID_NPI)),
         _resp(searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI))]
    h, dq, _, _ = _harvester(tmp_path, r, out=out,
                             config=FhirConfig(checkpoint_every_pages=0), freshness_days=1)
    h.harvest_row(urls=["https://fhir.example.org/api"])
    prac = Path(out) / "fhir.example.org" / "api" / "Practitioner"
    assert {p.name for p in prac.glob("*.json")} == {"0001.json", "0002.json"}
    assert (Path(out) / "_harvest" / "fhir.example.org__api.json").exists()
    assert not (Path(out) / "_harvest" / "_checkpoint" / "fhir.example.org__api.json").exists()


def test_fresh_manifest_skip_unlinks_stray_checkpoint(tmp_path):
    """WI-A6 AC: when a source's manifest is still fresh (a prior harvest completed),
    the whole source is skipped AND any stray checkpoint sidecar is unlinked -- but
    the valid pages it once referenced are left intact (unlink FILE only)."""
    out = str(tmp_path / "raw")
    man = Path(out) / "_harvest" / "fhir.example.org__api.json"
    man.parent.mkdir(parents=True, exist_ok=True)
    man.write_text(json.dumps({"files": []}))
    ckpt = Path(out) / "_harvest" / "_checkpoint" / "fhir.example.org__api.json"
    ckpt.parent.mkdir(parents=True, exist_ok=True)
    ckpt.write_text(json.dumps({"base_url": "https://fhir.example.org/api",
                                "fingerprint": "x", "endpoints": {}, "progress": {}}))
    page = Path(out) / "fhir.example.org" / "api" / "Practitioner" / "0001.json"
    page.parent.mkdir(parents=True, exist_ok=True)
    page.write_bytes(b"{}")

    h, dq, _, factory = _harvester(tmp_path, [], out=out, freshness_days=1)
    assert h.harvest_row(urls=["https://fhir.example.org/api"]) == []
    assert len(factory.connections) == 0                  # source skipped, no fetch
    assert not ckpt.exists()                              # stray sidecar unlinked
    assert page.exists()                                  # valid pages untouched


def test_reclassified_source_cleans_stale_checkpoint_pages(tmp_path, monkeypatch):
    """WI-A6 AC: a source that was mid-harvest (killed) but now returns clinical
    metadata is flagged not-Plan-Net; its orphan partial pages + sidecar are cleaned
    with ZERO resource GETs."""
    out = str(tmp_path / "raw")
    ep = "https://fhir.example.org/api/Practitioner"

    # Kill after page 1's save (#2 = #1 initial + #1 page-1) -> one partial page left.
    killed = _kill_after_n_saves(monkeypatch, 2)
    h1, _, _, _ = _harvester(tmp_path, _resume_run1_responses(ep), out=out,
                             config=FhirConfig(checkpoint_every_pages=1), freshness_days=1)
    with pytest.raises(killed):
        h1.harvest_row(urls=["https://fhir.example.org/api"])
    monkeypatch.undo()

    prac = Path(out) / "fhir.example.org" / "api" / "Practitioner"
    ckpt = Path(out) / "_harvest" / "_checkpoint" / "fhir.example.org__api.json"
    assert list(prac.glob("*.json")) and ckpt.exists()    # partial pages + sidecar left

    # Run 2: the source now serves CLINICAL metadata -> not Plan-Net.
    h2, dq2, _, f2 = _harvester(
        tmp_path, [_resp(clinical_capability_bytes())], out=out, freshness_days=1)
    assert h2.harvest_row(urls=["https://fhir.example.org/api"]) == []
    assert len(f2.connections) == 1                       # probe ONLY, zero resource GETs
    assert dq2.rows[0]["reason_code"] == "clinical"
    assert not list(prac.glob("*.json"))                 # orphan pages scoped-deleted
    assert not ckpt.exists()                              # sidecar dropped


# =========================================================================== #
# BOUNCE fixes: the checkpoint must carry the full cross-invocation accounting
# state (per-resource DQ rows + cumulative source bytes) so a SIGKILL-then-resume
# run is INDISTINGUISHABLE from an uninterrupted one -- same DQ report, same page
# tree/manifest, same byte ceiling. A SIGKILL bypasses the run's `finally` DQ
# write, so state a done resource emitted (its DQ row) and bytes a killed run
# already spent must live in the sidecar, not only in memory.
# =========================================================================== #
def test_dq_report_identical_across_sigkill_resume(tmp_path, monkeypatch):
    """FIX 1 AC: resource A (Location) trips a terminal guard (off-host next) and is
    checkpointed done -> a SIGKILL lands during resource B (Practitioner) -> the
    resumed run's DQ report is BYTE-IDENTICAL to an uninterrupted run's. Without the
    checkpointed+replayed DQ rows, A's row vanishes on resume (the kill skipped the
    `finally` DQ write, and resume skips a done resource without re-emitting).

    FAILS against pre-fix code (resumed report is empty -> A's row lost); PASSES after.
    """
    base = "https://fhir.example.org/api"
    ep_prac = base + "/Practitioner"
    cs = _plannet_cs(["Location", "Practitioner"])          # sorted -> Location, Practitioner
    loc_p1 = searchset_page_bytes(                          # Location trips off-host guard
        entry_type="Location", next_url="https://evil.other/steal?p=2", npi=VALID_NPI)
    prac_p1 = searchset_page_bytes(next_url=ep_prac + "?p=2", npi=VALID_NPI)
    prac_p2 = searchset_page_bytes(next_url=ep_prac + "?p=3", npi=VALID_NPI)
    prac_p3 = searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI)  # no next -> clean end
    cfg = FhirConfig(checkpoint_every_pages=1)

    # --- Uninterrupted baseline (one run, all pages) ---
    out_a = str(tmp_path / "a")
    ra = [_resp(cs), _resp(loc_p1), _resp(prac_p1), _resp(prac_p2), _resp(prac_p3)]
    ha, dq_a, _, _ = _harvester(tmp_path, ra, out=out_a, config=cfg, freshness_days=1)
    ha.harvest_row(urls=[base])
    rep_a = dq_a.write(output_dir=out_a).read_bytes()

    # --- Kill-then-resume run ---
    # Saves fire: #1 initial, #2 Location p1, #3 Location terminal(done),
    # #4 Practitioner p1, #5 Practitioner p2 -> kill on #5 (mid resource B).
    out_b = str(tmp_path / "b")
    killed = _kill_after_n_saves(monkeypatch, 5)
    hb1, dq_b1, _, _ = _harvester(
        tmp_path, [_resp(cs), _resp(loc_p1), _resp(prac_p1), _resp(prac_p2)],
        out=out_b, config=cfg, freshness_days=1)
    with pytest.raises(killed):
        hb1.harvest_row(urls=[base])
    monkeypatch.undo()
    # The killed run's in-memory DQ row for Location is LOST (no `finally` write);
    # it survives only because it was checkpointed.
    assert not (Path(out_b) / "_harvest" / "data_quality_report.csv").exists()

    hb2, dq_b, _, _ = _harvester(
        tmp_path, [_resp(cs), _resp(prac_p3)], out=out_b, config=cfg, freshness_days=1)
    hb2.harvest_row(urls=[base])
    rep_b = dq_b.write(output_dir=out_b).read_bytes()

    # A's off-host row is present in BOTH, and the reports are byte-identical.
    assert [r["reason_code"] for r in dq_a.rows] == ["pagination-off-host"]
    assert dq_b.rows == dq_a.rows
    assert rep_b == rep_a


def test_byte_budget_respected_across_sigkill_resume(tmp_path, monkeypatch):
    """FIX 2 AC: under budget pressure (a small MAX_FHIR_SOURCE_BYTES that is crossed),
    a kill+resume run produces the SAME page tree + manifest as an uninterrupted run
    and never exceeds the ceiling. Pre-fix, resume reset the budget to full, so a
    resumed run paginated FURTHER (and could consume ~2x the ceiling).

    FAILS against pre-fix code (resumed manifest has an extra page); PASSES after.
    """
    base = "https://fhir.example.org/api"
    ep = base + "/Practitioner"
    # Equal-length page bodies (single-digit ?p=N); budget of exactly 3 pages so the
    # 3rd page crosses it and pagination stops before following the 4th `next`.
    s = len(searchset_page_bytes(next_url=ep + "?p=2", npi=VALID_NPI))
    cfg = FhirConfig(checkpoint_every_pages=1, max_source_bytes=3 * s)
    p1 = searchset_page_bytes(next_url=ep + "?p=2", npi=VALID_NPI)
    p2 = searchset_page_bytes(next_url=ep + "?p=3", npi=VALID_NPI)
    p3 = searchset_page_bytes(next_url=ep + "?p=4", npi=VALID_NPI)   # has a next, but budget stops
    p4 = searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI)  # only pre-fix over-reach fetches it
    cs = _plannet_cs(["Practitioner"])
    man_rel = Path("_harvest") / "fhir.example.org__api.json"

    # --- Uninterrupted baseline: budget crosses on page 3 ---
    out_a = str(tmp_path / "a")
    ha, dq_a, _, _ = _harvester(
        tmp_path, [_resp(cs), _resp(p1), _resp(p2), _resp(p3)],
        out=out_a, config=cfg, freshness_days=1)
    ha.harvest_row(urls=[base])
    man_a = (Path(out_a) / man_rel).read_bytes()
    m_a = json.loads(man_a)
    assert [f["page_index"] for f in m_a["files"]] == [1, 2, 3]
    assert sum(f["num_bytes"] for f in m_a["files"]) <= cfg.max_source_bytes
    assert any(r["reason_code"] == "source-byte-budget" for r in dq_a.rows)

    # --- Kill after page 2, then resume ---
    out_b = str(tmp_path / "b")
    killed = _kill_after_n_saves(monkeypatch, 3)            # #1 init, #2 p1, #3 p2 -> kill
    hb1, _, _, _ = _harvester(
        tmp_path, [_resp(cs), _resp(p1), _resp(p2)], out=out_b, config=cfg, freshness_days=1)
    with pytest.raises(killed):
        hb1.harvest_row(urls=[base])
    monkeypatch.undo()

    # Resume: p3 crosses the CARRIED-OVER budget and stops. p4 is offered but must
    # NOT be fetched -- a pre-fix full-budget reset would follow p3's next and take it.
    hb2, dq_b, _, f2 = _harvester(
        tmp_path, [_resp(cs), _resp(p3), _resp(p4)], out=out_b, config=cfg, freshness_days=1)
    hb2.harvest_row(urls=[base])
    man_b = (Path(out_b) / man_rel).read_bytes()

    prac = Path(out_b) / "fhir.example.org" / "api" / "Practitioner"
    assert {p.name for p in prac.glob("*.json")} == {"0001.json", "0002.json", "0003.json"}
    assert len(f2.connections) == 2                        # probe + p3 only; p4 NOT fetched
    assert man_b == man_a                                  # same page tree + manifest
    assert sum(f["num_bytes"] for f in json.loads(man_b)["files"]) <= cfg.max_source_bytes
    assert any(r["reason_code"] == "source-byte-budget" for r in dq_b.rows)


def test_byte_budget_fail_closed_when_resume_starts_over_budget(tmp_path, monkeypatch):
    """FIX 2 fail-closed AC: when the kill leaves the source ALREADY at/over budget,
    a resume must NOT paginate further -- it re-emits the source-byte-budget terminal
    row (the page that crossed it is already stored) and stops, so the resumed run is
    indistinguishable from an uninterrupted one and never fetches another page."""
    base = "https://fhir.example.org/api"
    ep = base + "/Practitioner"
    s = len(searchset_page_bytes(next_url=ep + "?p=2", npi=VALID_NPI))
    cfg = FhirConfig(checkpoint_every_pages=1, max_source_bytes=2 * s)   # budget = exactly 2 pages
    p1 = searchset_page_bytes(next_url=ep + "?p=2", npi=VALID_NPI)
    p2 = searchset_page_bytes(next_url=ep + "?p=3", npi=VALID_NPI)       # crosses budget; next NOT followed
    p3 = searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI)  # offered on resume; must NOT be fetched
    cs = _plannet_cs(["Practitioner"])
    man_rel = Path("_harvest") / "fhir.example.org__api.json"

    # Uninterrupted baseline: budget crosses on page 2.
    out_a = str(tmp_path / "a")
    ha, dq_a, _, _ = _harvester(
        tmp_path, [_resp(cs), _resp(p1), _resp(p2)], out=out_a, config=cfg, freshness_days=1)
    ha.harvest_row(urls=[base])
    man_a = (Path(out_a) / man_rel).read_bytes()

    # Kill right after page 2's save (#1 init, #2 p1, #3 p2) -> resume starts with
    # consumed == budget, i.e. budget_left == 0 (already exhausted).
    out_b = str(tmp_path / "b")
    killed = _kill_after_n_saves(monkeypatch, 3)
    hb1, _, _, _ = _harvester(
        tmp_path, [_resp(cs), _resp(p1), _resp(p2)], out=out_b, config=cfg, freshness_days=1)
    with pytest.raises(killed):
        hb1.harvest_row(urls=[base])
    monkeypatch.undo()

    hb2, dq_b, _, f2 = _harvester(
        tmp_path, [_resp(cs), _resp(p3)], out=out_b, config=cfg, freshness_days=1)
    hb2.harvest_row(urls=[base])
    man_b = (Path(out_b) / man_rel).read_bytes()

    prac = Path(out_b) / "fhir.example.org" / "api" / "Practitioner"
    assert {p.name for p in prac.glob("*.json")} == {"0001.json", "0002.json"}
    assert len(f2.connections) == 1                        # probe ONLY; fail-closed, no page fetched
    assert man_b == man_a
    assert dq_b.rows == dq_a.rows                           # same terminal budget row
    assert dq_b.rows and dq_b.rows[-1]["reason_code"] == "source-byte-budget"


# =========================================================================== #
# WI-A7: a `_count`-seeded INITIAL query that a server rejects with a permanent
# 4xx (e.g. hxprod 400s on ?_count=1000) automatically retries ONCE, un-seeded,
# then continues on the server's own `next` cursors -- closing the regression the
# seed introduced. 5xx/network stay on the fetcher's retry/backoff; a seed no-op
# (page_count<=0) or a resumed cursor never triggers the fallback. Offline only.
# =========================================================================== #
def test_initial_count_400_falls_back_unseeded_and_continues(tmp_path):
    """CORE PROOF (hxprod-shaped): the seeded initial query 400s, the harvester
    retries the SAME endpoint un-seeded, that page carries a `next`, and pagination
    continues on the server cursor. Both pages are stored, the manifest carries NO
    `_count`, and exactly one count-unsupported-fell-back row (zero pagination-error)
    is emitted. FAILS on the pre-fix tree (the 400 is terminal -> zero pages)."""
    ep = "https://fhir.example.org/api/Practitioner"
    cs = _plannet_cs(["Practitioner"])
    unseeded_p1 = searchset_page_bytes(next_url=ep + "?page=2", npi=VALID_NPI)
    p2 = searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI)
    h, dq, out, factory = _harvester(
        tmp_path, [_resp(cs), _resp(b"{}", status=400), _resp(unseeded_p1), _resp(p2)],
        config=FhirConfig(page_count=1000))
    h.harvest_row(urls=["https://fhir.example.org/api"])

    # [0]=metadata probe, [1]=seeded initial (400), [2]=un-seeded retry, [3]=next.
    assert factory.connections[1].path == "/api/Practitioner?_count=1000"
    assert factory.connections[2].path == "/api/Practitioner"          # un-seeded retry
    assert factory.connections[3].path == "/api/Practitioner?page=2"   # server cursor
    assert len(factory.connections) == 4

    prac = Path(out) / "fhir.example.org" / "api" / "Practitioner"
    assert (prac / "0001.json").exists() and (prac / "0002.json").exists()

    manifest = Path(out) / "_harvest" / "fhir.example.org__api.json"
    m = json.loads(manifest.read_bytes())
    assert len(m["files"]) == 2
    assert all("_count" not in f["request_url"] for f in m["files"])

    fb = [r for r in dq.rows if r["reason_code"] == "count-unsupported-fell-back"]
    assert len(fb) == 1
    assert fb[0]["url"] == ep + "?_count=1000"           # DQ url = the seeded url
    assert fb[0]["probe_url"] == ep                       # probe_url = the endpoint
    # Enriched schema: the structured HTTP status flows from the fetcher exception,
    # the host is auto-derived, and no seed row -> empty contract id.
    assert fb[0]["http_status"] == 400
    assert fb[0]["source_host"] == "fhir.example.org"
    assert fb[0]["contract_id"] == ""
    assert not any(r["reason_code"] == "pagination-error" for r in dq.rows)


def test_initial_count_400_then_unseeded_also_fails_flags_pagination_error(tmp_path):
    """The fallback fires at most ONCE: a seeded 400 followed by an un-seeded 400 is
    terminal -- both a count-unsupported-fell-back AND a pagination-error row, no page
    stored, and exactly one un-seeded retry (3 connections total)."""
    cs = _plannet_cs(["Practitioner"])
    h, dq, out, factory = _harvester(
        tmp_path, [_resp(cs), _resp(b"{}", status=400), _resp(b"{}", status=400)],
        config=FhirConfig(page_count=1000))
    h.harvest_row(urls=["https://fhir.example.org/api"])

    assert len(factory.connections) == 3                 # probe + seeded 400 + one un-seeded 400
    prac = Path(out) / "fhir.example.org" / "api" / "Practitioner"
    assert not list(prac.glob("*.json"))                 # nothing stored
    assert any(r["reason_code"] == "count-unsupported-fell-back" for r in dq.rows)
    assert any(r["reason_code"] == "pagination-error" for r in dq.rows)


def test_seed_noop_endpoint_400_does_not_falsely_fall_back(tmp_path):
    """With FHIR_PAGE_COUNT<=0 the initial query is un-seeded, so a 400 is NOT a
    count-rejection -- re-fetching the identical url would be pointless. The guard
    (url != endpoint_url) excludes it: pagination-error only, no fallback, no retry."""
    cs = _plannet_cs(["Practitioner"])
    h, dq, out, factory = _harvester(
        tmp_path, [_resp(cs), _resp(b"{}", status=400)],
        config=FhirConfig(page_count=0))
    h.harvest_row(urls=["https://fhir.example.org/api"])

    assert len(factory.connections) == 2                 # probe + one 400; no pointless retry
    assert any(r["reason_code"] == "pagination-error" for r in dq.rows)
    assert not any(r["reason_code"] == "count-unsupported-fell-back" for r in dq.rows)


def test_5xx_on_initial_seeded_is_not_count_fallback(tmp_path):
    """A 5xx on the seeded initial query is a TransientError (retryable by the
    fetcher's own backoff), NOT a permanent 4xx count-rejection -- the fallback guard
    excludes it. Built with max_retries=1 so the 500 raises immediately (no sleep)."""
    cs = _plannet_cs(["Practitioner"])
    h, dq, out, factory = _harvester(
        tmp_path, [_resp(cs), _resp(b"{}", status=500)],
        config=FhirConfig(page_count=1000), fetch_max_retries=1)
    h.harvest_row(urls=["https://fhir.example.org/api"])

    assert len(factory.connections) == 2                 # probe + one 500; no un-seeded retry
    assert any(r["reason_code"] == "pagination-error" for r in dq.rows)
    assert not any(r["reason_code"] == "count-unsupported-fell-back" for r in dq.rows)


def test_count_fallback_lineage_has_no_count(tmp_path):
    """End-to-end: a source harvested via the un-seeded fallback then split by Step 30
    yields a data_lineage.csv whose source_url column carries NO `_count` artifact."""
    ep = "https://fhir.example.org/api/Practitioner"
    cs = _plannet_cs(["Practitioner"])
    unseeded_p1 = searchset_page_bytes(next_url=ep + "?page=2", npi=VALID_NPI)
    p2 = searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI)
    h, dq, out, factory = _harvester(
        tmp_path, [_resp(cs), _resp(b"{}", status=400), _resp(unseeded_p1), _resp(p2)],
        config=FhirConfig(page_count=1000))
    h.harvest_row(urls=["https://fhir.example.org/api"])

    split = tmp_path / "split"
    SplitOrchestrator.run(raw_root=out, split_backend=LocalDirBackend(root=str(split)),
                          lineage_rel_path="data_lineage.csv", sample_every_n=500)
    rows = list(csv.DictReader((split / "data_lineage.csv").open()))
    assert rows                                           # both fallback pages split
    assert all("_count" not in r["source_url"] for r in rows)


def test_count_fallback_resume_idempotent(tmp_path, monkeypatch):
    """A harvest that fell back un-seeded and was then killed AFTER page 1's checkpoint
    but BEFORE completion resumes on the server cursor -- un-seeded, with NO `?_count=`
    on any resumed connection (the fallback is initial-page-only). Gary/QA parity: the
    resumed DQ report must carry EXACTLY ONE count-unsupported-fell-back row (replayed
    from the checkpoint), matching an uninterrupted run's single informational row --
    NOT re-emitted a second time, NOT dropped. FAILS pre-fix (the row is dropped: the
    SIGKILL skipped the `finally` DQ write and resume snapshots dq_start fresh)."""
    out = str(tmp_path / "raw")
    ep = "https://fhir.example.org/api/Practitioner"
    cfg = FhirConfig(checkpoint_every_pages=1, page_count=1000)

    # Run 1: seeded 400 -> un-seeded page 1 (has a next) -> kill on page 1's save.
    # Saves fire: #1 initial fresh checkpoint, #2 page 1's periodic flush -> kill.
    killed = _kill_after_n_saves(monkeypatch, 2)
    unseeded_p1 = searchset_page_bytes(next_url=ep + "?p=2", npi=VALID_NPI)
    h1, dq1, _, f1 = _harvester(
        tmp_path, [_resp(cs := _plannet_cs(["Practitioner"])),
                   _resp(b"{}", status=400), _resp(unseeded_p1)],
        out=out, config=cfg, freshness_days=1)
    with pytest.raises(killed):
        h1.harvest_row(urls=["https://fhir.example.org/api"])
    monkeypatch.undo()
    assert any(r["reason_code"] == "count-unsupported-fell-back" for r in dq1.rows)

    # Run 2 (resume): probe again + fetch ONLY page 2 from the ?p=2 cursor, un-seeded.
    r2 = [_resp(_plannet_cs(["Practitioner"])),
          _resp(searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI))]
    h2, dq2, _, f2 = _harvester(tmp_path, r2, out=out, config=cfg, freshness_days=1)
    h2.harvest_row(urls=["https://fhir.example.org/api"])

    assert f2.connections[1].path == "/api/Practitioner?p=2"       # resumed on cursor
    assert all("_count" not in c.path for c in f2.connections)     # never re-seeded
    # Parity: the recovered row is REPLAYED exactly once (uninterrupted runs emit one),
    # neither dropped nor re-emitted a second time.
    assert [r["reason_code"] for r in dq2.rows].count("count-unsupported-fell-back") == 1
    fb = next(r for r in dq2.rows if r["reason_code"] == "count-unsupported-fell-back")
    assert fb["url"] == ep + "?_count=1000" and fb["probe_url"] == ep
    prac = Path(out) / "fhir.example.org" / "api" / "Practitioner"
    assert {p.name for p in prac.glob("*.json")} == {"0001.json", "0002.json"}


# =========================================================================== #
# Fargate-retry resume: with RAW_BACKEND=s3 the checkpoint sidecar is MIRRORED to
# the raw bucket, so an attempt-2 container on FRESH ephemeral disk (a distinct
# output_dir, empty local tree, SAME bucket) rehydrates the in-flight checkpoint
# and resumes pagination at page K+1 instead of restarting page 1. All offline
# (fake FHIR transport) + moto for S3; ZERO live egress.
# =========================================================================== #
import boto3                                        # noqa: E402
from moto import mock_aws                           # noqa: E402
from storage import S3Backend                       # noqa: E402

_CKPT_REL = "_harvest/_checkpoint/fhir.example.org__api.json"


def _s3(client, bucket="payer-raw", prefix="raw"):
    return S3Backend(bucket=bucket, prefix=prefix, client=client)


def _s3_keys(client, bucket="payer-raw"):
    resp = client.list_objects_v2(Bucket=bucket)
    return {o["Key"] for o in resp.get("Contents", [])}


@mock_aws
def test_checkpoint_mirrored_to_s3_on_save_and_removed_on_completion(tmp_path):
    """A completed harvest with an S3 raw backend mirrors the checkpoint to the
    bucket during pagination, then DELETES the S3 sidecar on clean completion (so a
    later retry does not rehydrate a done source), while the pages stay in S3."""
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-raw")
    backend = _s3(client)
    out = str(tmp_path / "attempt1")
    ep = "https://fhir.example.org/api/Practitioner"
    r = [_resp(_plannet_cs(["Practitioner"])),
         _resp(searchset_page_bytes(next_url=ep + "?p=2", npi=VALID_NPI)),
         _resp(searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI))]
    h, _, _, _ = _harvester(tmp_path, r, out=out, raw_backend=backend,
                            config=FhirConfig(checkpoint_every_pages=1), freshness_days=1)
    h.harvest_row(urls=["https://fhir.example.org/api"])

    keys = _s3_keys(client)
    # Pages mirrored to S3, checkpoint sidecar cleaned on completion.
    assert "raw/fhir.example.org/api/Practitioner/0001.json" in keys
    assert "raw/fhir.example.org/api/Practitioner/0002.json" in keys
    assert f"raw/{_CKPT_REL}" not in keys
    assert backend.exists(rel_path=_CKPT_REL) is False


@mock_aws
def test_fargate_retry_resumes_from_s3_checkpoint_on_fresh_disk(tmp_path, monkeypatch):
    """THE fix: attempt-1 is killed mid-pagination (checkpoint mirrored to S3, pages
    1-2 mirrored to S3). Attempt-2 runs on a FRESH local dir (empty -- a new Fargate
    container) against the SAME bucket: it rehydrates the S3 checkpoint and fetches
    ONLY page 3 from the recorded cursor (no re-seed, no page-1 restart). The S3
    mirror ends with the COMPLETE page set 1-3 across the two attempts."""
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-raw")
    backend = _s3(client)
    ep = "https://fhir.example.org/api/Practitioner"
    cfg = FhirConfig(checkpoint_every_pages=1)

    # Attempt 1 on disk A: kill after page 2's periodic save (#1 fresh, #2 p1, #3 p2).
    out_a = str(tmp_path / "attempt1")
    killed = _kill_after_n_saves(monkeypatch, 3)
    h1, _, _, _ = _harvester(tmp_path, _resume_run1_responses(ep), out=out_a,
                             raw_backend=backend, config=cfg, freshness_days=1)
    with pytest.raises(killed):
        h1.harvest_row(urls=["https://fhir.example.org/api"])
    monkeypatch.undo()

    # The S3 mirror holds the in-flight checkpoint + pages 1-2, though disk A is
    # about to be discarded (Fargate ephemeral disk dies with the attempt).
    assert backend.exists(rel_path=_CKPT_REL) is True
    keys_after_1 = _s3_keys(client)
    assert "raw/fhir.example.org/api/Practitioner/0001.json" in keys_after_1
    assert "raw/fhir.example.org/api/Practitioner/0002.json" in keys_after_1

    # Attempt 2 on a FRESH, EMPTY disk B (new container) against the SAME bucket.
    out_b = str(tmp_path / "attempt2")
    assert not (Path(out_b) / "_harvest").exists()       # nothing local to resume from
    r2 = [_resp(_plannet_cs(["Practitioner"])),
          _resp(searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI))]
    h2, _, _, f2 = _harvester(tmp_path, r2, out=out_b, raw_backend=backend,
                              config=cfg, freshness_days=1)
    deferred = h2.harvest_row(urls=["https://fhir.example.org/api"])
    assert deferred == []

    # Resumed on the cursor from the REHYDRATED checkpoint: probe + page 3 only.
    assert f2.connections[1].path == "/api/Practitioner?p=3"
    assert len(f2.connections) == 2                       # NOT a page-1 restart
    assert all("_count" not in c.path for c in f2.connections)

    # S3 is the aggregate deliverable: the full page set survives across attempts,
    # and the checkpoint is cleaned on completion.
    keys_final = _s3_keys(client)
    assert "raw/fhir.example.org/api/Practitioner/0001.json" in keys_final
    assert "raw/fhir.example.org/api/Practitioner/0002.json" in keys_final
    assert "raw/fhir.example.org/api/Practitioner/0003.json" in keys_final
    assert backend.exists(rel_path=_CKPT_REL) is False


@mock_aws
def test_stale_s3_checkpoint_is_not_hydrated(tmp_path, monkeypatch):
    """A stale S3 checkpoint (older than the freshness window, judged by the backend
    mtime) is NOT rehydrated -> the source restarts fresh, matching local semantics.
    No local sidecar is created by the hydrate step."""
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-raw")
    backend = _s3(client)
    out = str(tmp_path / "attempt2")
    h, _, _, _ = _harvester(tmp_path, [], out=out, raw_backend=backend, freshness_days=1)

    # Seed an S3-only checkpoint, then make it look old to the freshness check.
    backend.write(rel_path=_CKPT_REL, data=json.dumps(
        {"base_url": "https://fhir.example.org/api", "fingerprint": "x",
         "endpoints": {}, "progress": {}}).encode())
    from datetime import datetime, timezone, timedelta
    old = datetime.now(timezone.utc) - timedelta(days=99)
    monkeypatch.setattr(type(backend), "mtime", lambda self, *, rel_path: old)

    h._hydrate_checkpoint(base_url="https://fhir.example.org/api")
    assert not (Path(out) / _CKPT_REL).exists()          # stale -> not pulled local


@mock_aws
def test_local_checkpoint_wins_over_s3_no_clobber(tmp_path):
    """When a local sidecar already exists, hydrate is a no-op (local wins) -- it does
    not overwrite in-flight local state with the S3 copy."""
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-raw")
    backend = _s3(client)
    out = str(tmp_path / "attempt1")
    h, _, _, _ = _harvester(tmp_path, [], out=out, raw_backend=backend, freshness_days=1)

    local_ckpt = Path(out) / _CKPT_REL
    local_ckpt.parent.mkdir(parents=True, exist_ok=True)
    local_ckpt.write_bytes(b'{"local":"newer"}')
    backend.write(rel_path=_CKPT_REL, data=b'{"s3":"older"}')

    h._hydrate_checkpoint(base_url="https://fhir.example.org/api")
    assert local_ckpt.read_bytes() == b'{"local":"newer"}'   # untouched


# =========================================================================== #
# A1: the errored-URL data-quality report + per-host manifests must SURVIVE a
# cloud (Fargate) run -- i.e. be mirrored to the raw S3 backend, not left only on
# the container's ephemeral disk. This is the core discard-bug fix.
# =========================================================================== #
@mock_aws
def test_dq_report_mirrored_to_s3_and_matches_local(tmp_path):
    """A harvest with ≥1 flagged row writes the report to BOTH local disk and the
    raw S3 backend, byte-identical, and mirrors the per-host manifest too."""
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-raw")
    backend = _s3(client)
    out = str(tmp_path / "attempt1")
    ep = "https://fhir.example.org/api/Practitioner"
    r = [_resp(_plannet_cs(["Practitioner"])),
         _resp(searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI))]
    h, dq, _, _ = _harvester(tmp_path, r, out=out, raw_backend=backend,
                             freshness_days=1)
    # A non-443 base flags a row without any fetch, guaranteeing a non-empty report.
    dq.add(url="https://data.example.org:8004/x/", probe_url="",
           reason_code="non-443-port", detail="port 8004")
    h.harvest_row(urls=["https://fhir.example.org/api"])
    local_report = dq.write(output_dir=out, raw_backend=backend)

    keys = _s3_keys(client)
    assert "raw/_harvest/data_quality_report.csv" in keys
    # S3 copy is byte-identical to the local copy.
    s3_bytes = client.get_object(
        Bucket="payer-raw", Key="raw/_harvest/data_quality_report.csv")["Body"].read()
    assert s3_bytes == local_report.read_bytes()
    # The per-host manifest is mirrored too.
    assert "raw/_harvest/fhir.example.org__api.json" in keys


@mock_aws
def test_clean_run_deletes_stale_dq_report_from_s3(tmp_path):
    """A clean re-run (zero flagged rows) must UNLINK a stale S3 report so a later
    reader never sees a now-false errored-URL file (delete is idempotent)."""
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-raw")
    backend = _s3(client)
    out = str(tmp_path / "attempt1")
    # Pre-seed a stale S3 report.
    backend.write(rel_path=DataQualityReport.REL_PATH,
                  data=b"url,probe_url,reason_code,detail,source_host,timestamp,"
                       b"http_status,contract_id\nhttps://old/,,clinical,old,old,,,\n")
    assert "raw/_harvest/data_quality_report.csv" in _s3_keys(client)

    dq = DataQualityReport(now=lambda: "2026-01-01T00:00:00+00:00")   # zero rows
    assert dq.write(output_dir=out, raw_backend=backend) is None
    assert "raw/_harvest/data_quality_report.csv" not in _s3_keys(client)


# =========================================================================== #
# Sharded array run: each child writes its OWN per-index DQ key so the 16
# children don't clobber the single canonical report (merged back post-run).
# =========================================================================== #
def test_dq_rel_path_unsharded_is_canonical(monkeypatch):
    monkeypatch.delenv("SHARD_PREFIX", raising=False)
    monkeypatch.delenv("AWS_BATCH_JOB_ARRAY_INDEX", raising=False)
    assert DataQualityReport.resolve_rel_path() == DataQualityReport.REL_PATH
    assert DataQualityReport()._rel_path == "_harvest/data_quality_report.csv"


def test_dq_rel_path_sharded_is_per_index(monkeypatch):
    monkeypatch.setenv("SHARD_PREFIX", "payer_shard_")
    monkeypatch.setenv("AWS_BATCH_JOB_ARRAY_INDEX", "3")
    assert (DataQualityReport.resolve_rel_path()
            == "_harvest/_dq_shards/data_quality_report.3.csv")
    # A missing/blank prefix (non-array run that happens to inherit an index) or a
    # non-integer index falls back to the canonical key -- never a malformed path.
    monkeypatch.delenv("SHARD_PREFIX", raising=False)
    assert DataQualityReport.resolve_rel_path() == DataQualityReport.REL_PATH
    monkeypatch.setenv("SHARD_PREFIX", "payer_shard_")
    monkeypatch.setenv("AWS_BATCH_JOB_ARRAY_INDEX", "notint")
    assert DataQualityReport.resolve_rel_path() == DataQualityReport.REL_PATH


@mock_aws
def test_sharded_dq_report_written_to_per_index_key(tmp_path, monkeypatch):
    """Under array mode the report lands at the per-index shard key (not the
    canonical one), so sibling shards writing concurrently cannot collide."""
    monkeypatch.setenv("SHARD_PREFIX", "payer_shard_")
    monkeypatch.setenv("AWS_BATCH_JOB_ARRAY_INDEX", "7")
    client = boto3.client("s3", region_name="us-east-1")
    client.create_bucket(Bucket="payer-raw")
    backend = _s3(client)
    out = str(tmp_path / "attempt1")
    dq = DataQualityReport(now=lambda: "2026-01-01T00:00:00+00:00")
    dq.add(url="https://data.example.org:8004/x/", probe_url="",
           reason_code="non-443-port", detail="port 8004")
    dq.write(output_dir=out, raw_backend=backend)
    keys = _s3_keys(client)
    assert "raw/_harvest/_dq_shards/data_quality_report.7.csv" in keys
    assert "raw/_harvest/data_quality_report.csv" not in keys


# =========================================================================== #
# A2: the seed's Contract ID threads onto every flagged row for that source, so
# the user can go back to the specific payer/contract about the errored URL.
# =========================================================================== #
def test_contract_id_threads_onto_flagged_rows(tmp_path):
    """A non-443 base is flagged; the contract id passed to harvest_row lands on
    that row's contract_id column."""
    h, dq, out, factory = _harvester(tmp_path, [])   # never fetched
    h.harvest_row(urls=["https://data.healthlx.com:8004/LEONHEALTH/"],
                  contract_id="H1234")
    assert dq.rows[0]["reason_code"] == "non-443-port"
    assert dq.rows[0]["contract_id"] == "H1234"


def test_contract_id_flows_end_to_end_through_run(tmp_path):
    """DownloadOrchestrator.run reads the seed CSV's Contract ID column and threads
    it to the harvester, so a flagged row from that seed carries its contract id."""
    csv_path = tmp_path / "urls.csv"
    csv_path.write_text(
        "Contract ID,URL,Response Format\n"
        "H9999,https://data.healthlx.com:8004/LEONHEALTH/,FHIR JSON\n")
    out = str(tmp_path / "raw")
    factory = FakeConnectionFactory([])
    fetcher = HardenedPayerFetcher(resolver=make_resolver(), connection_factory=factory)
    DownloadOrchestrator.run(
        csv_path=str(csv_path), output_dir=out, freshness_days=1, fetcher=fetcher)
    report = Path(out) / "_harvest" / "data_quality_report.csv"
    rows = list(csv.DictReader(report.open()))
    flagged = [r for r in rows if r["reason_code"] == "non-443-port"]
    assert flagged and flagged[0]["contract_id"] == "H9999"


def test_dq_report_timestamp_is_iso8601(tmp_path):
    """Each flagged row carries an ISO-8601 UTC timestamp (real clock in prod)."""
    from datetime import datetime
    dq = DataQualityReport()
    dq.add(url="https://fhir.example.org/api", probe_url="", reason_code="clinical")
    ts = dq.rows[0]["timestamp"]
    # Parses as ISO-8601 and is tz-aware (UTC).
    parsed = datetime.fromisoformat(ts)
    assert parsed.tzinfo is not None
