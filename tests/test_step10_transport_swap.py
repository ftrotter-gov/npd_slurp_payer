"""Step 10 transport-swap seams: https normalization, per-host politeness, and
the Downloader fail-closed behavior over the hardened fetcher."""

import pytest

from step_10_download import URLNormalizer, PolitenessGate, Downloader
from hardened_fetch_payer import UnsafeTargetError, OversizeError, FetchError


# --- URLNormalizer: http -> https upgrade, else refuse -----------------------
def test_https_passthrough():
    assert URLNormalizer.to_https(url="https://x.org/a") == "https://x.org/a"


def test_http_upgraded_to_https():
    assert URLNormalizer.to_https(url="http://x.org/a") == "https://x.org/a"


def test_other_scheme_refused():
    assert URLNormalizer.to_https(url="ftp://x.org/a") is None
    assert URLNormalizer.to_https(url="file:///etc/passwd") is None


# --- PolitenessGate: enforces per-host minimum spacing -----------------------
def test_politeness_sleeps_when_too_soon():
    slept = []
    now = [100.0]
    gate = PolitenessGate(delay_seconds=1.0, sleep=lambda s: slept.append(s),
                          clock=lambda: now[0])
    gate.wait(host="a.org")          # first hit: records timestamp, no sleep
    assert slept == []
    now[0] = 100.3                   # 0.3s later -> must sleep ~0.7s
    gate.wait(host="a.org")
    assert len(slept) == 1
    assert slept[0] == pytest.approx(0.7, abs=1e-6)


def test_politeness_independent_per_host():
    slept = []
    now = [0.0]
    gate = PolitenessGate(delay_seconds=1.0, sleep=lambda s: slept.append(s),
                          clock=lambda: now[0])
    gate.wait(host="a.org")
    gate.wait(host="b.org")          # different host -> no sleep
    assert slept == []


# --- Downloader.download_to_file: happy path + fail-closed refusals ----------
class _FakeFetcher:
    def __init__(self, *, exc=None):
        self._exc = exc
        self.calls = []

    def fetch_to_file(self, *, url, dest_path):
        self.calls.append((url, dest_path))
        if self._exc:
            raise self._exc
        return None


def test_download_success(tmp_path):
    f = _FakeFetcher()
    ok, err = Downloader.download_to_file(
        url="https://x.org/a.json", filepath=tmp_path / "a.json", fetcher=f)
    assert ok is True and err is None
    # It normalized/kept https and passed it to the fetcher.
    assert f.calls[0][0] == "https://x.org/a.json"


def test_download_upgrades_http(tmp_path):
    f = _FakeFetcher()
    Downloader.download_to_file(
        url="http://x.org/a.json", filepath=tmp_path / "a.json", fetcher=f)
    assert f.calls[0][0] == "https://x.org/a.json"


def test_download_refuses_non_http_scheme(tmp_path):
    f = _FakeFetcher()
    ok, err = Downloader.download_to_file(
        url="ftp://x.org/a", filepath=tmp_path / "a", fetcher=f)
    assert ok is False and "Refused" in err
    assert f.calls == []  # never handed to the fetcher


def test_download_unsafe_target_is_caught(tmp_path):
    f = _FakeFetcher(exc=UnsafeTargetError("private ip"))
    ok, err = Downloader.download_to_file(
        url="https://x.org/a", filepath=tmp_path / "a", fetcher=f)
    assert ok is False and "unsafe target" in err  # logged, run continues


def test_download_oversize_is_caught(tmp_path):
    f = _FakeFetcher(exc=OversizeError("too big"))
    ok, err = Downloader.download_to_file(
        url="https://x.org/a", filepath=tmp_path / "a", fetcher=f)
    assert ok is False and "oversize" in err


def test_download_generic_fetcherror_is_caught(tmp_path):
    f = _FakeFetcher(exc=FetchError("boom"))
    ok, err = Downloader.download_to_file(
        url="https://x.org/a", filepath=tmp_path / "a", fetcher=f)
    assert ok is False and err is not None


def test_download_malformed_port_url_is_skipped_run_continues(tmp_path):
    """M1 fail-closed, end-to-end over the REAL fetcher: a malformed-port URL
    fails target validation with UnsafeTargetError (no socket opened), which
    download_to_file CATCHES -> (False, msg). The caller loops on, the crawl is
    never halted by a ValueError."""
    from hardened_fetch_payer import HardenedPayerFetcher
    f = HardenedPayerFetcher()
    ok, err = Downloader.download_to_file(
        url="https://evil.com:999999/x", filepath=tmp_path / "x", fetcher=f)
    assert ok is False
    assert "unsafe target" in err  # refused + logged, not a crash


def test_politeness_invoked_before_fetch(tmp_path):
    f = _FakeFetcher()
    waited = []
    class _Gate:
        def wait(self, *, host):
            waited.append(host)
    Downloader.download_to_file(
        url="https://x.org/a.json", filepath=tmp_path / "a.json",
        fetcher=f, politeness=_Gate())
    assert waited == ["x.org"]
