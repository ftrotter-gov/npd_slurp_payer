"""Phase 2 -- in-flight validation sampler (AC F21).

The sampler runs a small FIXED GX subset every N observed items and emits ONE
[GX sample] summary line. These prove the line is emitted on cadence, that it
CATCHES bad values in the counts, and that it fires during real Steps 20/30.
"""

import json
import logging

from sampler import ValidationSampler
from storage import LocalDirBackend
from step_20_classify import ClassifyOrchestrator
from step_30_split import SplitOrchestrator
from conftest import rich_mrjson_bytes, complete_plannet_bundle_bytes, _spec_entry


def _wrap(entry, host="pay.example.org"):
    return json.dumps({"provenance": {"source_host": host}, "entry": entry}).encode()


def _gx_lines(records):
    return [r.message for r in records if r.message.startswith("[GX sample]")]


# --------------------------------------------------------------------------- #
# F21 -- a summary line is emitted every N items.
# --------------------------------------------------------------------------- #
def test_f21_emits_summary_line_every_n(caplog):
    s = ValidationSampler(sample_every_n=2, step="unit")
    good = {"npi": "1234567893", "type": "Individual", "plans": ["a"],
            "maPlanId": "H1234-001-002"}
    with caplog.at_level(logging.INFO):
        s.observe(data=_wrap(good), classification="machine-readable-json",
                  source="pay.example.org/a")
        s.observe(data=_wrap(good), classification="machine-readable-json",
                  source="pay.example.org/b")
    lines = _gx_lines(caplog.records)
    assert len(lines) == 1
    assert "step=unit" in lines[0]
    assert "n=2" in lines[0]
    assert "npi_10digit=" in lines[0]
    assert "type_valid=" in lines[0]
    assert "maPlanId=" in lines[0]


def test_f21_counts_catch_bad_values(caplog):
    s = ValidationSampler(sample_every_n=3, step="unit")
    recs = [
        {"npi": "1234567893", "type": "Individual", "plans": ["a"],
         "maPlanId": "H1234-001-002"},   # all good
        {"npi": "12ab", "type": "Individual", "plans": ["a"],
         "maPlanId": "H1234-001-002"},   # bad npi
        {"npi": "9999999999", "type": "Clinic", "plans": ["a"]},  # bad type, no maPlanId
    ]
    with caplog.at_level(logging.INFO):
        for i, e in enumerate(recs):
            s.observe(data=_wrap(e), classification="machine-readable-json",
                      source=f"pay.example.org/{i}")
    line = _gx_lines(caplog.records)[0]
    assert "npi_10digit=2/3" in line     # "12ab" caught
    assert "type_valid=2/3" in line      # "Clinic" caught
    assert "maPlanId=2/2" in line        # only 2 applicable; both valid


def test_f21_reflects_later_entries_of_a_raw_list(caplog):
    """Step-20 feeds RAW MRJSON list bytes to observe(). A single list with one
    good + two bad NPIs must yield npi_10digit=1/3 -- proving entries 2..N reach
    the signal, not just the first (the pre-fix behaviour would show 1/1). Also
    proves maPlanId is read from the nested plans[].maPlanId (3/3 here)."""
    s = ValidationSampler(sample_every_n=3, step="unit")
    raw_list = json.dumps([
        _spec_entry(npi="1234567893"),   # good npi
        _spec_entry(npi="badnpi1"),      # bad npi (2nd entry)
        _spec_entry(npi="XX"),           # bad npi (3rd entry)
    ]).encode()
    with caplog.at_level(logging.INFO):
        # ONE observe call with the whole raw list -> 3 records in one batch.
        s.observe(data=raw_list, classification="machine-readable-json",
                  source="pay.example.org/index.json")
    line = _gx_lines(caplog.records)[0]
    assert "n=3" in line                 # all three entries sampled, not just one
    assert "npi_10digit=1/3" in line     # later-entry bad NPIs are caught
    assert "maPlanId=3/3" in line        # nested plans[].maPlanId extracted


def test_flush_runs_trailing_partial_batch(caplog):
    s = ValidationSampler(sample_every_n=100, step="unit")
    good = {"npi": "1234567893", "type": "Individual", "plans": ["a"]}
    with caplog.at_level(logging.INFO):
        s.observe(data=_wrap(good), classification="machine-readable-json",
                  source="pay.example.org/a")
        s.flush()                         # forces the partial batch to run
    assert len(_gx_lines(caplog.records)) == 1


def test_host_label_multi_host(caplog):
    s = ValidationSampler(sample_every_n=2, step="unit")
    good = {"npi": "1234567893", "type": "Individual", "plans": ["a"]}
    with caplog.at_level(logging.INFO):
        s.observe(data=_wrap(good, host="a.example.org"),
                  classification="machine-readable-json", source="a.example.org/x")
        s.observe(data=_wrap(good, host="b.example.org"),
                  classification="machine-readable-json", source="b.example.org/y")
    assert "host=2hosts" in _gx_lines(caplog.records)[0]


def test_sampler_never_raises_on_garbage(caplog):
    s = ValidationSampler(sample_every_n=1, step="unit")
    with caplog.at_level(logging.INFO):
        s.observe(data=b"not json", classification="other", source="x/y")
    # Garbage yields a line (all fields not-applicable) and never raises.
    assert len(_gx_lines(caplog.records)) == 1


def test_sample_every_n_zero_disables_and_never_accumulates(caplog):
    """sample_every_n<=0 is a TRUE no-op: no [GX sample] line ever (not on cadence,
    not on flush), and crucially no unbounded accumulation -- observe() must not
    grow the internal batch. This is the switch used to turn the leaky per-batch GX
    context off on the very large split; regression guard for the OOM/thread-leak
    fix (2026-09-25)."""
    good = {"npi": "1234567893", "type": "Individual", "plans": ["a"],
            "maPlanId": "H1234-001-002"}
    for n in (0, -1):
        s = ValidationSampler(sample_every_n=n, step="unit")
        with caplog.at_level(logging.INFO):
            for i in range(1000):     # far exceeds any sane cadence
                s.observe(data=_wrap(good), classification="machine-readable-json",
                          source=f"pay.example.org/{i}")
            s.flush()
        assert _gx_lines(caplog.records) == [], f"disabled sampler emitted a line (n={n})"
        # No accumulation: the batch stays empty regardless of how many observed.
        assert s._batch == [], f"disabled sampler accumulated records (n={n})"
        assert s._count == 0, f"disabled sampler counted records (n={n})"
        caplog.clear()


# --------------------------------------------------------------------------- #
# F21 -- the sampler fires during the REAL Steps 20 and 30.
# --------------------------------------------------------------------------- #
def _raw_mirror(tmp_path, host="pay.example.org"):
    raw = tmp_path / "raw" / host
    raw.mkdir(parents=True)
    (raw / "bundle.json").write_bytes(complete_plannet_bundle_bytes())
    (raw / "mrjson.json").write_bytes(rich_mrjson_bytes())
    return tmp_path / "raw"


def test_f21_fires_during_step_20(tmp_path, caplog):
    raw_root = _raw_mirror(tmp_path)
    backend = LocalDirBackend(root=str(tmp_path / "split"))
    with caplog.at_level(logging.INFO):
        ClassifyOrchestrator.run(
            raw_root=str(raw_root), split_backend=backend,
            report_rel_path="classification.csv", sample_every_n=1)
    assert _gx_lines(caplog.records), "expected >=1 [GX sample] line in Step 20"


def test_f21_fires_during_step_30(tmp_path, caplog):
    raw_root = _raw_mirror(tmp_path)
    backend = LocalDirBackend(root=str(tmp_path / "split"))
    with caplog.at_level(logging.INFO):
        SplitOrchestrator.run(
            raw_root=str(raw_root), split_backend=backend,
            lineage_rel_path="data_lineage.csv", sample_every_n=1)
    assert _gx_lines(caplog.records), "expected >=1 [GX sample] line in Step 30"
