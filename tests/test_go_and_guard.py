"""A17 + A23: go.py step dispatch/arg-mapping and the Python-version guard."""

import go
import pyversion_guard
from pyversion_guard import (
    is_supported_python, require_supported_python, UnsupportedPythonError,
)


# --- A17: go.py knows all four steps + maps positional args from .env ---------
def test_step_map_has_all_four_steps():
    assert set(go.StepRunner.STEP_MAP) == {10, 20, 30, 40}


def test_positional_args_per_step(monkeypatch):
    monkeypatch.setenv("STARTING_URLS_CSV", "urls.csv")
    monkeypatch.setenv("OUTPUT_DIRECTORY", "raw")
    monkeypatch.setenv("SPLIT_OUTPUT_DIRECTORY", "split")
    assert go.StepRunner._positional_args(step_number=10) == ["urls.csv", "raw"]
    assert go.StepRunner._positional_args(step_number=20) == ["raw", "split"]
    assert go.StepRunner._positional_args(step_number=30) == ["raw", "split"]
    assert go.StepRunner._positional_args(step_number=40) == ["split"]


def test_unknown_step_returns_error():
    assert go.StepRunner.run_step(step_number=99) == 1


# --- A23: version guard ------------------------------------------------------
def test_supported_versions():
    assert is_supported_python(version_info=(3, 10, 0)) is True
    assert is_supported_python(version_info=(3, 12, 13)) is True
    assert is_supported_python(version_info=(3, 13, 5)) is True


def test_unsupported_versions():
    assert is_supported_python(version_info=(3, 14, 6)) is False
    assert is_supported_python(version_info=(3, 9, 18)) is False
    assert is_supported_python(version_info=(4, 0, 0)) is False


def test_require_raises_on_314():
    try:
        require_supported_python(version_info=(3, 14, 6))
        assert False, "expected UnsupportedPythonError"
    except UnsupportedPythonError as e:
        assert "3.14.6" in str(e)
        assert "3.10" in str(e) and "3.14" in str(e)


def test_require_passes_on_supported():
    require_supported_python(version_info=(3, 12, 13))  # no raise


def test_go_step40_refused_on_unsupported(monkeypatch, caplog):
    """go.py aborts Step 40 with the guard message on an unsupported interpreter,
    without ever launching the subprocess."""
    monkeypatch.setattr(pyversion_guard, "is_supported_python",
                        lambda version_info=None: False)
    launched = []
    monkeypatch.setattr(go.subprocess, "run",
                        lambda *a, **k: launched.append(a) or (_ for _ in ()).throw(AssertionError))
    rc = go.StepRunner.run_step(step_number=40)
    assert rc == 1
    assert launched == []  # subprocess never launched
