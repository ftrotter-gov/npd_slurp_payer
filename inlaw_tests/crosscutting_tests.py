#!/usr/bin/env python3
"""
InLaw suite -- cross-cutting provenance integrity (both formats).

Validates the provenance block that Step 30 stamps on EVERY split entity, over the
`v_provenance` view (the flattened provenance struct, one row per split file) plus
the `t_integrity` helper table that Step 40 pre-computes in Python: for each split
file it recomputes the canonical-JSON sha256 of the payload and compares it to the
stored provenance.sha256. Keeping the canonical-hash logic in Python (via
provenance.sha256_of) guarantees the recomputation matches how it was produced.
"""

from inlaw_compat import InLaw


class ProvenanceCoreFieldsPresent(InLaw):
    title = "Provenance: source_url/retrieved_at/sha256/uuid5 present & non-null"

    @staticmethod
    def run(engine, config=None):
        if config and "v_provenance" not in config.get("available_views", set()):
            return True
        try:
            v = InLaw.sql_to_gx_df(
                sql="SELECT source_url, retrieved_at, sha256, uuid5 FROM v_provenance",
                engine=engine)
        except Exception as exc:
            return f"could not read v_provenance: {exc}"
        failures = []
        for col in ("source_url", "retrieved_at", "sha256", "uuid5"):
            r = v.expect_column_values_to_not_be_null(col)
            if not r.success:
                res = getattr(r, "result", {}) or {}
                failures.append(f"{col} has {res.get('unexpected_count', '?')} null(s)")
        return True if not failures else "; ".join(failures)


class ProvenanceUuid5Unique(InLaw):
    title = "Provenance: no duplicate uuid5 across split entities"

    @staticmethod
    def run(engine, config=None):
        if config and "v_provenance" not in config.get("available_views", set()):
            return True
        try:
            v = InLaw.sql_to_gx_df(sql="SELECT uuid5 FROM v_provenance", engine=engine)
        except Exception as exc:
            return f"could not read v_provenance: {exc}"
        r = v.expect_column_values_to_be_unique("uuid5")
        if r.success:
            return True
        res = getattr(r, "result", {}) or {}
        dupes = res.get("partial_unexpected_list", res.get("unexpected_list"))
        return f"{res.get('unexpected_count', '?')} duplicate uuid5(s): {dupes}"


class ProvenanceSha256Matches(InLaw):
    title = "Provenance: stored sha256 matches recomputed canonical hash"

    @staticmethod
    def run(engine, config=None):
        if config and "t_integrity" not in config.get("available_views", set()):
            return True
        try:
            v = InLaw.sql_to_gx_df(
                sql="SELECT sha256_match FROM t_integrity", engine=engine)
        except Exception as exc:
            return f"could not read t_integrity: {exc}"
        r = v.expect_column_values_to_be_in_set("sha256_match", [True])
        if r.success:
            return True
        res = getattr(r, "result", {}) or {}
        return (f"{res.get('unexpected_count', '?')} entity(ies) with a sha256 that "
                f"does not match the recomputed canonical hash")
