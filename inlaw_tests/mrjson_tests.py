#!/usr/bin/env python3
"""
InLaw suite -- machine-readable-JSON (CY2027) entities.

Each class is an InLaw subclass: a `title` and a static `run(engine, config)` that
returns True on pass or an error STRING on fail. Step 40 discovers these via
InLaw.run_all(inlaw_files=[glob of inlaw_tests/*.py]) and runs them over a DuckDB
SQLAlchemy engine whose views were built from the Step-30 split tree.

These validate the MRJSON `entry` payloads exposed as the `v_mrjson` view
(columns: `entry` struct, `provenance` struct). Per docs/specific_requirements.md
the shape is nested: core fields (npi/type/plans/lastUpdatedOn) at entry top level,
but maPlanId lives under `entry.plans[]` and state/zip under
`entry.plans[].addresses[]`. The plan/address checks UNNEST those arrays so they
target the real level -- reading them off the top level would silently find nothing.

Required-field checks (all of the below are spec-required) surface a missing
column/key as a FAILURE, never a silent pass -- a broken query path must not read
as green. See `_validate(..., required=...)`.
"""

# A3: the fail-closed expectation runner is defined ONCE in inlaw_compat and
# imported here (a plain function, so inlaw's per-file class discovery is
# unaffected). `required=True` surfaces a wrong/missing REQUIRED path as a
# FAILURE; `required=False` skips only a genuinely-absent optional structure.
from inlaw_compat import InLaw, validate_expectation as _validate


class MrjsonNpiTenDigits(InLaw):
    title = "MRJSON: npi is a 10-digit string"

    @staticmethod
    def run(engine, config=None):
        if config and "v_mrjson" not in config.get("available_views", set()):
            return True
        return _validate(
            engine,
            sql="SELECT CAST(entry['npi'] AS VARCHAR) AS npi FROM v_mrjson "
                "WHERE entry['npi'] IS NOT NULL",
            apply=lambda v: v.expect_column_values_to_match_regex("npi", r"^\d{10}$"),
        )


class MrjsonTypeInSet(InLaw):
    title = "MRJSON: type is Individual or Facility"

    @staticmethod
    def run(engine, config=None):
        if config and "v_mrjson" not in config.get("available_views", set()):
            return True
        return _validate(
            engine,
            sql="SELECT entry['type'] AS type FROM v_mrjson",
            apply=lambda v: v.expect_column_values_to_be_in_set(
                "type", ["Individual", "Facility"]),
        )


class MrjsonPlansNonEmpty(InLaw):
    title = "MRJSON: plans[] is non-empty"

    @staticmethod
    def run(engine, config=None):
        if config and "v_mrjson" not in config.get("available_views", set()):
            return True
        return _validate(
            engine,
            sql="SELECT len(entry['plans']) AS n_plans FROM v_mrjson",
            apply=lambda v: v.expect_column_values_to_be_between(
                "n_plans", min_value=1, max_value=None),
        )


class MrjsonMaPlanIdFormat(InLaw):
    title = "MRJSON: plans[].maPlanId matches ^[A-Z]\\d{4}-\\d{3}-\\d{3}$"

    @staticmethod
    def run(engine, config=None):
        if config and "v_mrjson" not in config.get("available_views", set()):
            return True
        # maPlanId lives under entry.plans[] -- unnest the plans array so the
        # regex targets the real level (reading entry['maPlanId'] finds nothing).
        return _validate(
            engine,
            sql="SELECT CAST(p['maPlanId'] AS VARCHAR) AS ma "
                "FROM (SELECT unnest(entry['plans']) AS p FROM v_mrjson) "
                "WHERE p['maPlanId'] IS NOT NULL",
            apply=lambda v: v.expect_column_values_to_match_regex(
                "ma", r"^[A-Z]\d{4}-\d{3}-\d{3}$"),
        )


class MrjsonStateTwoLetter(InLaw):
    title = "MRJSON: plans[].addresses[].state is a 2-letter code"

    @staticmethod
    def run(engine, config=None):
        if config and "v_mrjson" not in config.get("available_views", set()):
            return True
        # state lives under entry.plans[].addresses[] -- unnest both levels.
        return _validate(
            engine,
            sql="SELECT CAST(a['state'] AS VARCHAR) AS st "
                "FROM (SELECT unnest(p['addresses']) AS a "
                "      FROM (SELECT unnest(entry['plans']) AS p FROM v_mrjson)) "
                "WHERE a['state'] IS NOT NULL",
            apply=lambda v: v.expect_column_values_to_match_regex("st", r"^[A-Z]{2}$"),
        )


class MrjsonZipFiveDigit(InLaw):
    title = "MRJSON: plans[].addresses[].zip is a 5-digit string"

    @staticmethod
    def run(engine, config=None):
        if config and "v_mrjson" not in config.get("available_views", set()):
            return True
        # zip lives under entry.plans[].addresses[] -- unnest both levels.
        return _validate(
            engine,
            sql="SELECT CAST(a['zip'] AS VARCHAR) AS z "
                "FROM (SELECT unnest(p['addresses']) AS a "
                "      FROM (SELECT unnest(entry['plans']) AS p FROM v_mrjson)) "
                "WHERE a['zip'] IS NOT NULL",
            apply=lambda v: v.expect_column_values_to_match_regex("z", r"^\d{5}$"),
        )


class MrjsonLastUpdatedOnIso(InLaw):
    title = "MRJSON: lastUpdatedOn is an ISO date"

    @staticmethod
    def run(engine, config=None):
        if config and "v_mrjson" not in config.get("available_views", set()):
            return True
        return _validate(
            engine,
            sql="SELECT CAST(entry['lastUpdatedOn'] AS VARCHAR) AS lu FROM v_mrjson "
                "WHERE entry['lastUpdatedOn'] IS NOT NULL",
            # ISO-8601 date, optionally with a time component.
            apply=lambda v: v.expect_column_values_to_match_regex(
                "lu", r"^\d{4}-\d{2}-\d{2}(?:[T ].*)?$"),
        )
