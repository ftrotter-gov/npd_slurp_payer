"""A9: classify() labels the four classes correctly."""

from step_20_classify import classify, _analyze, PLAN_NET_TYPES
from conftest import (
    plannet_bundle_bytes, single_plannet_resource_bytes, mrjson_bytes,
    index_bytes, other_bytes,
)


def test_seven_plan_net_types():
    assert PLAN_NET_TYPES == {
        "InsurancePlan", "Location", "Organization", "OrganizationAffiliation",
        "Practitioner", "PractitionerRole", "HealthcareService",
    }


def test_classify_plannet_bundle():
    assert classify(data=plannet_bundle_bytes()) == "fhir-plannet"


def test_classify_single_plannet_resource():
    assert classify(data=single_plannet_resource_bytes()) == "fhir-plannet"


def test_classify_mrjson():
    assert classify(data=mrjson_bytes()) == "machine-readable-json"


def test_classify_index():
    assert classify(data=index_bytes()) == "index"


def test_classify_other():
    assert classify(data=other_bytes()) == "other"


def test_classify_non_json_is_other():
    assert classify(data=b"this is not json at all") == "other"


def test_analyze_counts_bundle_entries():
    info = _analyze(data=plannet_bundle_bytes())
    assert info["classification"] == "fhir-plannet"
    assert info["resource_type"] == "Bundle"
    assert info["num_entries"] == 2


def test_analyze_counts_mrjson_entries():
    info = _analyze(data=mrjson_bytes())
    assert info["classification"] == "machine-readable-json"
    assert info["num_entries"] == 2


def test_classify_from_path(tmp_path):
    p = tmp_path / "b.json"
    p.write_bytes(plannet_bundle_bytes())
    assert classify(path=p) == "fhir-plannet"
