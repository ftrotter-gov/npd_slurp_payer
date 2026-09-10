#!/usr/bin/env python3
"""
InLaw suite -- FHIR Plan-Net (Da Vinci PDex) entities.

Validates the FHIR `resource` payloads exposed as the `v_fhir` view (columns:
`resource` struct, `provenance` struct) and the per-payer type coverage derived
from `v_provenance`. Discovered + run by Step 40 like the MRJSON suite.
"""

# A3: shared fail-closed expectation runner (see inlaw_compat.validate_expectation).
from inlaw_compat import InLaw, validate_expectation as _validate

# The 7 Da Vinci PDex Plan-Net resource types (mirrors step_20_classify.PLAN_NET_TYPES).
PLAN_NET_TYPES = [
    "InsurancePlan", "Location", "Organization", "OrganizationAffiliation",
    "Practitioner", "PractitionerRole", "HealthcareService",
]
NPI_SYSTEM = "http://hl7.org/fhir/sid/us-npi"


class FhirResourceTypeInSet(InLaw):
    title = "FHIR: resourceType is one of the 7 Plan-Net types"

    @staticmethod
    def run(engine, config=None):
        if config and "v_fhir" not in config.get("available_views", set()):
            return True
        types_sql = ", ".join(f"'{t}'" for t in PLAN_NET_TYPES)
        return _validate(
            engine,
            sql="SELECT resource['resourceType'] AS rt FROM v_fhir",
            apply=lambda v: v.expect_column_values_to_be_in_set(
                "rt", PLAN_NET_TYPES),
        )


class FhirNpiSystemCorrect(InLaw):
    title = "FHIR: 10-digit NPI identifiers carry the us-npi system"

    @staticmethod
    def run(engine, config=None):
        if config and "v_fhir" not in config.get("available_views", set()):
            return True
        # Every identifier whose value is a bare 10-digit number MUST declare the
        # us-npi system. (unnest binds the alias directly to the struct element,
        # so access is u['system'] / u['value'].)
        return _validate(
            engine,
            sql="SELECT u['system'] AS sys FROM ("
                "  SELECT unnest(resource['identifier']) AS u FROM v_fhir"
                ") WHERE regexp_matches(CAST(u['value'] AS VARCHAR), '^\\d{10}$')",
            apply=lambda v: v.expect_column_values_to_be_in_set("sys", [NPI_SYSTEM]),
            # identifier is absent from some resource types (e.g. a Location-only
            # bundle) -> genuinely optional at the view level.
            required=False,
        )


class FhirInsurancePlanHasIdentifier(InLaw):
    title = "FHIR: InsurancePlan resources carry an identifier"

    @staticmethod
    def run(engine, config=None):
        if config and "v_fhir" not in config.get("available_views", set()):
            return True
        return _validate(
            engine,
            sql="SELECT (resource['identifier'] IS NOT NULL "
                "AND len(resource['identifier']) > 0) AS has_id "
                "FROM v_fhir WHERE resource['resourceType'] = 'InsurancePlan'",
            apply=lambda v: v.expect_column_values_to_be_in_set("has_id", [True]),
            # a split with no InsurancePlan at all never inferred `identifier`.
            required=False,
        )


class FhirAllSevenTypesPerPayer(InLaw):
    title = "FHIR: every payer claiming FHIR publishes all 7 Plan-Net types"

    @staticmethod
    def run(engine, config=None):
        if config and "v_provenance" not in config.get("available_views", set()):
            return True
        types_sql = ", ".join(f"'{t}'" for t in PLAN_NET_TYPES)
        # Per FHIR host, count how many of the 7 canonical types it published.
        return _validate(
            engine,
            sql=f"SELECT source_host, COUNT(DISTINCT CASE WHEN resource_type IN "
                f"({types_sql}) THEN resource_type END) AS n_types "
                f"FROM v_provenance WHERE format = 'fhir-plannet' "
                f"GROUP BY source_host",
            apply=lambda v: v.expect_column_values_to_be_between(
                "n_types", min_value=7, max_value=7),
        )
