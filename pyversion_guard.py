#!/usr/bin/env python3
"""
Python-version guard for the validation datapath (AC23).

Great Expectations and the inlaw wrapper support Python 3.10-3.13 only; on 3.14+
they fail to import/run (the Phase-0 install-spike confirmed this against the real
artifacts). The GX-dependent step (Step 40) and the sampler's GX calls MUST refuse
to run on an unsupported interpreter with a CLEAR, actionable message rather than
crash deep inside a third-party import. This tiny module is the single choke point
for that check so every GX entry point calls the same rule.

The core steps (10/20/30) do NOT require this -- they run on any modern Python; the
guard is scoped to the validation datapath only.
"""

import sys

# GX / inlaw supported band: >=3.10, <3.14.
MIN_SUPPORTED = (3, 10)
MAX_SUPPORTED_EXCLUSIVE = (3, 14)


class UnsupportedPythonError(RuntimeError):
    """Raised when the running interpreter is outside the GX/inlaw support band."""


def is_supported_python(*, version_info=None) -> bool:
    """True iff (major, minor) is in [3.10, 3.14). Accepts an injected
    version_info tuple for testing; defaults to the live interpreter."""
    v = version_info if version_info is not None else sys.version_info
    return MIN_SUPPORTED <= (v[0], v[1]) < MAX_SUPPORTED_EXCLUSIVE


def support_message(*, version_info=None) -> str:
    """The actionable remediation message naming the running version."""
    v = version_info if version_info is not None else sys.version_info
    return (
        f"Python {v[0]}.{v[1]}.{v[2]} is not supported for the validation datapath "
        f"(Step 40 / GX sampler). Great Expectations and inlaw require Python "
        f">=3.10,<3.14. Create a supported venv, e.g.:\n"
        f"    python3.12 -m venv .venv && . .venv/bin/activate && "
        f"pip install -r requirements.txt\n"
        f"Then re-run this step from that venv."
    )


def require_supported_python(*, version_info=None) -> None:
    """Raise UnsupportedPythonError (with the remediation message) unless the
    interpreter is in the supported band. Called at the top of every GX entry
    point (Step 40, and the sampler's GX calls once wired in Phase 2)."""
    if not is_supported_python(version_info=version_info):
        raise UnsupportedPythonError(support_message(version_info=version_info))
