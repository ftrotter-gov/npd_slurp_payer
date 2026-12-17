"""A17 + A23: go.py step dispatch/arg-mapping and the Python-version guard."""

import go
import pyversion_guard
from pyversion_guard import (
    is_supported_python, require_supported_python, UnsupportedPythonError,
)


# --- A17: go.py knows all four steps + maps positional args from .env ---------
def test_step_map_has_all_steps():
    # 10 download, 20 classify, 30 split, 40 validate, 50 merge-shards.
    assert set(go.StepRunner.STEP_MAP) == {10, 20, 30, 40, 50}


def test_positional_args_per_step(monkeypatch):
    monkeypatch.setenv("STARTING_URLS_CSV", "urls.csv")
    monkeypatch.setenv("OUTPUT_DIRECTORY", "raw")
    monkeypatch.setenv("SPLIT_OUTPUT_DIRECTORY", "split")
    assert go.StepRunner._positional_args(step_number=10) == ["urls.csv", "raw"]
    assert go.StepRunner._positional_args(step_number=20) == ["raw", "split"]
    assert go.StepRunner._positional_args(step_number=30) == ["raw", "split"]
    assert go.StepRunner._positional_args(step_number=40) == ["split"]
    assert go.StepRunner._positional_args(step_number=50) == ["split"]


def test_unknown_step_returns_error():
    assert go.StepRunner.run_step(step_number=99) == 1


# --- Sharded array-job seed resolution (_seed_csv) ---------------------------
def test_seed_csv_default_when_no_shard_prefix(monkeypatch):
    """No SHARD_PREFIX -> STARTING_URLS_CSV, defaulting to payer_url_list.csv."""
    monkeypatch.delenv("SHARD_PREFIX", raising=False)
    monkeypatch.delenv("STARTING_URLS_CSV", raising=False)
    monkeypatch.delenv("AWS_BATCH_JOB_ARRAY_INDEX", raising=False)
    assert go.StepRunner._seed_csv() == "payer_url_list.csv"


def test_seed_csv_honors_starting_urls_csv(monkeypatch):
    """No SHARD_PREFIX -> explicit STARTING_URLS_CSV wins (canary/serial path)."""
    monkeypatch.delenv("SHARD_PREFIX", raising=False)
    monkeypatch.setenv("STARTING_URLS_CSV", "smoke_seed.csv")
    monkeypatch.setenv("AWS_BATCH_JOB_ARRAY_INDEX", "0")  # ignored w/o prefix
    assert go.StepRunner._seed_csv() == "smoke_seed.csv"


def test_seed_csv_resolves_shard_from_array_index(monkeypatch):
    """SHARD_PREFIX + array index -> per-child shard filename."""
    monkeypatch.setenv("SHARD_PREFIX", "payer_shard_")
    monkeypatch.setenv("AWS_BATCH_JOB_ARRAY_INDEX", "3")
    assert go.StepRunner._seed_csv() == "payer_shard_3.csv"


def test_seed_csv_shard_index_zero(monkeypatch):
    """Array index 0 is valid (falsy-guard regression)."""
    monkeypatch.setenv("SHARD_PREFIX", "payer_shard_")
    monkeypatch.setenv("AWS_BATCH_JOB_ARRAY_INDEX", "0")
    assert go.StepRunner._seed_csv() == "payer_shard_0.csv"


def test_seed_csv_prefix_without_array_index_falls_back(monkeypatch):
    """SHARD_PREFIX set but no array index (not an array job) -> serial default."""
    monkeypatch.setenv("SHARD_PREFIX", "payer_shard_")
    monkeypatch.delenv("AWS_BATCH_JOB_ARRAY_INDEX", raising=False)
    monkeypatch.setenv("STARTING_URLS_CSV", "payer_url_list.csv")
    assert go.StepRunner._seed_csv() == "payer_url_list.csv"


def test_positional_args_step10_uses_shard(monkeypatch):
    """Step-10 positional args pick up the resolved shard seed."""
    monkeypatch.setenv("SHARD_PREFIX", "payer_shard_")
    monkeypatch.setenv("AWS_BATCH_JOB_ARRAY_INDEX", "7")
    monkeypatch.setenv("OUTPUT_DIRECTORY", "raw")
    assert go.StepRunner._positional_args(step_number=10) == ["payer_shard_7.csv", "raw"]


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
