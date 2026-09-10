#!/usr/bin/env python3
"""
Single import shim for the `inlaw` package -- isolates a packaging wart.

WHY THIS FILE EXISTS
--------------------
inlaw 0.1.0 ships its modules under a TOP-LEVEL `src` package (its wheel's
top_level.txt literally says `src`), so the classes import as `src.inlaw` /
`src.dbtable`, NOT `inlaw`. That is an upstream packaging bug. Rather than sprinkle
`from src.inlaw import ...` across the codebase, every module imports inlaw symbols
from HERE. If a future inlaw release fixes the packaging (so `import inlaw` works),
this file changes in ONE place and nothing else moves.

GX-0.18 PIN RATIONALE (kept next to the import it constrains)
------------------------------------------------------------
inlaw 0.1.0's `sql_to_gx_df` builds its validator via `context.sources.pandas_default`
-- the Great Expectations 0.18 *fluent* API. GX 1.x renamed `.sources` to
`.data_sources`, so inlaw 0.1.0 raises AttributeError on GX 1.x. The Phase-0
install-spike proved (inlaw 0.1.0 + GX 0.18.22) WORKS and (inlaw 0.1.0 + GX 1.22)
is BROKEN. requirements.txt therefore pins `great_expectations==0.18.22`, and it
MUST NOT be bumped to 1.x without replacing inlaw. numpy is held <2 for the same
0.18 line.

Exports:
  InLaw        -- the ABC to subclass (title + static run(engine, config)->True|str)
  InlawError   -- raised by InLaw.run_all when >=1 test FAILS (the exit-1 signal)
  DBTable      -- schema-declaration helper (from src.dbtable)
  sql_to_gx_df -- InLaw.sql_to_gx_df bound as a module function, for convenience
  run_all      -- InLaw.run_all bound as a module function
"""

# --- InLaw / InlawError: try the (broken-packaging) `src.inlaw`, then a future
#     fixed `inlaw`. ------------------------------------------------------------
try:
    from src.inlaw import InLaw, InlawError            # inlaw 0.1.0 (current wart)
except ImportError:                                    # pragma: no cover
    from inlaw import InLaw, InlawError                # future packaging fix

# --- DBTable lives in the sibling module. -----------------------------------
try:
    from src.dbtable import DBTable                    # inlaw 0.1.0 (current wart)
except ImportError:                                    # pragma: no cover
    try:
        from dbtable import DBTable                    # future packaging fix
    except ImportError:
        DBTable = None                                 # optional; not all callers need it

# Convenience aliases so callers can `from inlaw_compat import sql_to_gx_df`.
sql_to_gx_df = InLaw.sql_to_gx_df
run_all = InLaw.run_all


# --- Shared expectation runner (A3) -----------------------------------------
# ONE hardened helper, imported by every inlaw_tests/*.py module, so the
# fail-closed behaviour (surface query/binder errors instead of silently
# passing) lives in a single place. This is a plain function -- importing it
# does NOT create an InLaw subclass, so inlaw's per-file class discovery
# (get_classes_from_file) is unaffected.

# Substrings identifying a DuckDB "referenced column/key is not in the schema"
# error, distinct from any other query fault. Used ONLY so a check whose target
# is genuinely OPTIONAL (required=False) may skip when nothing of that shape
# exists; a REQUIRED check fails on the same error (never a silent pass).
_MISSING_STRUCTURE_MARKERS = (
    "could not find key",
    "does not have a column",
    "referenced column",
    "not found in from clause",
    "binder error",
)


def _looks_like_missing_structure(exc) -> bool:
    msg = str(exc).lower()
    return any(m in msg for m in _MISSING_STRUCTURE_MARKERS)


def validate_expectation(engine, *, sql, apply, required=True):
    """Run `sql` -> GX validator, apply the expectation, return True|error-string.

    On a query/binder error:
      * required=True  -> return an error STRING (surfaces as a test FAILURE). A
        wrong path or a missing required field must NOT be masked as a pass.
      * required=False -> if (and only if) the error is a missing-column/key, the
        optional structure is genuinely absent from this split, so SKIP (True);
        any other error still surfaces as a failure.
    """
    try:
        v = InLaw.sql_to_gx_df(sql=sql, engine=engine)
    except Exception as exc:
        if not required and _looks_like_missing_structure(exc):
            return True  # optional structure absent from this split -> advisory skip
        first = str(exc).splitlines()[0] if str(exc) else ""
        return f"query error ({type(exc).__name__}): {first}"
    result = apply(v)
    if result.success:
        return True
    res = getattr(result, "result", {}) or {}
    unexpected = res.get("partial_unexpected_list", res.get("unexpected_list", res))
    return f"{res.get('unexpected_count', '?')} unexpected value(s): {unexpected}"


__all__ = ["InLaw", "InlawError", "DBTable", "sql_to_gx_df", "run_all",
           "validate_expectation"]
