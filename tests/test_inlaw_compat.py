"""Phase 2 -- the inlaw import shim isolates the `src.inlaw` packaging wart."""

import glob
import os


def test_compat_exports_present():
    from inlaw_compat import InLaw, InlawError, DBTable, sql_to_gx_df, run_all
    assert callable(sql_to_gx_df)
    assert callable(run_all)
    assert issubclass(InlawError, Exception)
    # InLaw is the ABC to subclass; it defines the discovery + run entrypoints.
    assert hasattr(InLaw, "run_all") and hasattr(InLaw, "sql_to_gx_df")
    assert DBTable is not None


def test_inlaw_tests_dir_discovers_all_suites():
    """The inlaw_tests/ files each contribute >=1 InLaw subclass (this is how
    Step 40 discovers them via inlaw_files=)."""
    from inlaw_compat import InLaw
    files = sorted(f for f in glob.glob("inlaw_tests/*.py")
                   if not os.path.basename(f).startswith("_"))
    assert files, "expected inlaw_tests/*.py suite files"
    total = 0
    for f in files:
        classes = InLaw.get_classes_from_file(f)
        assert classes, f"{f} contributed no InLaw subclasses"
        total += len(classes)
    # 7 MRJSON + 4 FHIR + 3 cross-cutting = 14.
    assert total == 14
