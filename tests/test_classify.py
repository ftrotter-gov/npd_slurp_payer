"""A9: classify() labels the four classes correctly."""

from step_20_classify import classify, _analyze, PLAN_NET_TYPES
from conftest import (
    plannet_bundle_bytes, single_plannet_resource_bytes, mrjson_bytes,
    index_bytes, other_bytes, ndjson_bytes, ndjson_idless_bytes,
    pretty_plannet_bundle_bytes,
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


# --- NDJSON ($export) lane ----------------------------------------------------
def test_classify_ndjson():
    """Newline-delimited FHIR Plan-Net resources -> fhir-ndjson."""
    assert classify(data=ndjson_bytes()) == "fhir-ndjson"


def test_classify_ndjson_idless():
    assert classify(data=ndjson_idless_bytes()) == "fhir-ndjson"


def test_classify_pretty_bundle_is_not_ndjson():
    """A single Bundle pretty-printed over many lines is ONE JSON document; the
    multi-line layout must NOT be misdetected as NDJSON."""
    assert classify(data=pretty_plannet_bundle_bytes()) == "fhir-plannet"


def test_classify_single_line_resource_is_not_ndjson():
    """One JSON value (no newline delimiting) is a plain resource, not NDJSON --
    the sniffer requires >=2 line-delimited records before it fires."""
    assert classify(data=single_plannet_resource_bytes()) == "fhir-plannet"


def test_classify_multiline_nonjson_is_other():
    """Genuinely non-JSON multi-line text is not NDJSON and stays 'other'."""
    assert classify(data=b"line one\nline two\nline three\n") == "other"


def test_classify_ndjson_of_nonfhir_is_other():
    """Line-delimited JSON that carries NO FHIR Plan-Net content is not our lane;
    without a FHIR hit it falls through to 'other'."""
    data = b'{"a": 1}\n{"b": 2}\n{"c": 3}\n'
    assert classify(data=data) == "other"


def test_analyze_ndjson_counts_records():
    info = _analyze(data=ndjson_bytes())
    assert info["classification"] == "fhir-ndjson"
    assert info["num_entries"] == 3  # three newline-delimited records
