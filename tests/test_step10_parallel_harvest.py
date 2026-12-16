"""Step 10 host-parallel harvest (HARVEST_HOST_WORKERS) -- equivalence + safety.

The in-process host pool must be a pure speedup: harvesting DISTINCT hosts
concurrently produces a BYTE-IDENTICAL raw mirror + data-quality report to the
serial (default) path, and per-host politeness stays serial (one request at a
time to any single origin). Everything runs OFFLINE through a host-aware fake
transport -- zero live egress.
"""

import csv
import threading
from pathlib import Path

from step_10_download import (
    DownloadOrchestrator, PolitenessGate,
)
from hardened_fetch_payer import HardenedPayerFetcher
from mirror_paths import iter_mirror_files
from conftest import (
    FakeResponse, FakeConnection, make_resolver, plannet_capability_bytes,
    searchset_page_bytes, VALID_NPI,
)

_IG = ["http://hl7.org/fhir/us/davinci-pdex-plan-net/CapabilityStatement/plan-net"]


def _resp(body=b"{}", status=200, headers=None):
    return FakeResponse(status=status, headers=headers or {}, body=body)


def _single_page_for_host():
    """A clean one-Practitioner-page harvest: probe CapabilityStatement + 1 page."""
    return [
        _resp(plannet_capability_bytes(types=["Practitioner"], instantiates=_IG)),
        _resp(searchset_page_bytes(entry_type="Practitioner", npi=VALID_NPI)),
    ]


class _HostAwareFactory:
    """A connection factory that pops from a PER-HOST response queue, so parallel
    host groups stay deterministic (a positional queue would hand a host the wrong
    response once call order is nondeterministic across threads)."""

    def __init__(self, per_host):
        self._queues = {h: list(rs) for h, rs in per_host.items()}
        self._idx = {h: 0 for h in per_host}
        self.connections = []
        self._lock = threading.Lock()

    def __call__(self, *, host, pinned_ip):
        with self._lock:
            i = self._idx[host]
            resp = self._queues[host][i]
            self._idx[host] = i + 1
            conn = FakeConnection(response=resp, host=host, pinned_ip=pinned_ip)
            self.connections.append(conn)
            return conn


def _hosts(n):
    return [f"fhir.h{i:02d}.example.org" for i in range(n)]


def _run(tmp_path, *, hosts, workers, monkeypatch):
    monkeypatch.setenv("HARVEST_HOST_WORKERS", str(workers))
    Path(tmp_path).mkdir(parents=True, exist_ok=True)
    csv_path = tmp_path / "urls.csv"
    csv_path.write_text(
        "URL,Response Format\n"
        + "".join(f"https://{h}/api,FHIR JSON\n" for h in hosts))

    factory = _HostAwareFactory({h: _single_page_for_host() for h in hosts})
    fetcher = HardenedPayerFetcher(
        resolver=make_resolver({h: "93.184.216.34" for h in hosts}),
        connection_factory=factory)
    out = tmp_path / "raw"
    DownloadOrchestrator.run(csv_path=str(csv_path), output_dir=str(out),
                             freshness_days=0, fetcher=fetcher)
    return out


def _mirror_snapshot(root: Path) -> dict:
    """rel-path -> bytes for every mirrored entity file (order-independent)."""
    return {str(p.relative_to(root)): p.read_bytes()
            for p in iter_mirror_files(raw_root=str(root))}


def _dq_rows(root: Path) -> set:
    report = root / "_harvest" / "data_quality_report.csv"
    if not report.exists():
        return set()
    return {tuple(sorted(r.items())) for r in csv.DictReader(report.open())}


# --------------------------------------------------------------------------- #
# Equivalence: parallel host harvest == serial harvest, byte-for-byte.
# --------------------------------------------------------------------------- #
def test_harvest_host_workers_equals_serial(tmp_path, monkeypatch):
    hosts = _hosts(6)
    serial = _run(tmp_path / "s", hosts=hosts, workers=1, monkeypatch=monkeypatch)
    parallel = _run(tmp_path / "p", hosts=hosts, workers=8, monkeypatch=monkeypatch)

    assert _mirror_snapshot(serial) == _mirror_snapshot(parallel)
    assert _dq_rows(serial) == _dq_rows(parallel)
    # Every host actually harvested its one Practitioner page.
    snap = _mirror_snapshot(parallel)
    assert sum(1 for k in snap if k.endswith("Practitioner/0001.json")) == len(hosts)


def test_harvest_host_workers_all_hosts_present(tmp_path, monkeypatch):
    hosts = _hosts(5)
    out = _run(tmp_path, hosts=hosts, workers=4, monkeypatch=monkeypatch)
    snap = _mirror_snapshot(out)
    for h in hosts:
        assert any(k.startswith(f"{h}/api/Practitioner/") for k in snap), h


# --------------------------------------------------------------------------- #
# Per-host politeness stays serial under threads: two concurrent waits on the
# SAME host are serialized (the second sleeps), while DISTINCT hosts never block
# each other. Deterministic via an injected constant clock + recording sleep.
# --------------------------------------------------------------------------- #
def test_politeness_gate_serializes_same_host_under_threads():
    slept = []
    gate = PolitenessGate(delay_seconds=1.0, sleep=lambda s: slept.append(s),
                          clock=lambda: 100.0)
    barrier = threading.Barrier(2)

    def _hit(host):
        barrier.wait()
        gate.wait(host=host)

    t1 = threading.Thread(target=_hit, args=("same.example.org",))
    t2 = threading.Thread(target=_hit, args=("same.example.org",))
    t1.start(); t2.start(); t1.join(); t2.join()
    # First recorded no prior timestamp; the second saw it and slept ~the delay.
    assert slept == [1.0]


def test_politeness_gate_distinct_hosts_do_not_block():
    slept = []
    gate = PolitenessGate(delay_seconds=1.0, sleep=lambda s: slept.append(s),
                          clock=lambda: 100.0)
    barrier = threading.Barrier(2)

    def _hit(host):
        barrier.wait()
        gate.wait(host=host)

    t1 = threading.Thread(target=_hit, args=("a.example.org",))
    t2 = threading.Thread(target=_hit, args=("b.example.org",))
    t1.start(); t2.start(); t1.join(); t2.join()
    # Distinct hosts: each is a first-touch -> nobody sleeps.
    assert slept == []
