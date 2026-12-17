"""A2/A5/A7/A8 + GAP b/c: redirect revalidation, streaming, byte cap, retry,
atomic publish, User-Agent -- all via the injected fake transport."""

import hashlib

import pytest

import hardened_fetch_payer as hf
from hardened_fetch_payer import (
    HardenedPayerFetcher, UnsafeTargetError, OversizeError, UnreachableError,
)
from conftest import FakeResponse, FakeConnectionFactory, make_resolver


def _fetcher(*, responses, resolver_map=None, **kw):
    return HardenedPayerFetcher(
        resolver=make_resolver(resolver_map or {}),
        connection_factory=FakeConnectionFactory(responses),
        **kw,
    )


# --- happy path: stream body, sha256, atomic publish, no .part left ----------
def test_fetch_streams_body_and_hashes(tmp_path):
    body = b'{"resourceType":"Bundle"}' * 100
    factory = FakeConnectionFactory([FakeResponse(status=200, body=body)])
    f = HardenedPayerFetcher(resolver=make_resolver(), connection_factory=factory)
    dest = tmp_path / "out" / "bundle.json"

    result = f.fetch_to_file(url="https://example.org/bundle.json", dest_path=dest)

    assert dest.exists()
    assert dest.read_bytes() == body
    assert result.sha256 == hashlib.sha256(body).hexdigest()
    assert result.num_bytes == len(body)
    assert result.status == 200
    # A5: no leftover .part tempfile.
    assert not (tmp_path / "out" / "bundle.json.part").exists()


# --- A7: identifying CMS/NPD User-Agent on the request ------------------------
def test_user_agent_header_sent(tmp_path):
    factory = FakeConnectionFactory([FakeResponse(status=200, body=b"{}")])
    f = HardenedPayerFetcher(resolver=make_resolver(), connection_factory=factory)
    f.fetch_to_file(url="https://example.org/x.json", dest_path=tmp_path / "x.json")
    ua = factory.connections[0].headers.get("User-Agent", "")
    assert "CMS-NPD" in ua


# --- GAP b: bounded redirect chain, followed to the final 200 ----------------
def test_redirect_followed_to_final(tmp_path):
    factory = FakeConnectionFactory([
        FakeResponse(status=302, headers={"Location": "https://cdn.example/final.json"}),
        FakeResponse(status=200, body=b'{"ok":true}'),
    ])
    f = HardenedPayerFetcher(resolver=make_resolver(), connection_factory=factory)
    dest = tmp_path / "final.json"
    result = f.fetch_to_file(url="https://example.org/start.json", dest_path=dest)
    assert dest.read_bytes() == b'{"ok":true}'
    assert result.final_url == "https://cdn.example/final.json"


# --- GAP b: a redirect onto a non-public host is REFUSED at that hop ----------
def test_redirect_to_private_host_refused(tmp_path):
    factory = FakeConnectionFactory([
        FakeResponse(status=302, headers={"Location": "https://internal.example/x"}),
        FakeResponse(status=200, body=b"should-not-reach"),
    ])
    f = HardenedPayerFetcher(
        resolver=make_resolver({"internal.example": "127.0.0.1"}),
        connection_factory=factory)
    with pytest.raises(UnsafeTargetError):
        f.fetch_to_file(url="https://example.org/start.json", dest_path=tmp_path / "x")
    assert not (tmp_path / "x").exists()


# --- GAP b: a redirect onto an http:// target is REFUSED at that hop ----------
def test_redirect_to_http_scheme_refused(tmp_path):
    factory = FakeConnectionFactory([
        FakeResponse(status=302, headers={"Location": "http://example.org/x"}),
        FakeResponse(status=200, body=b"nope"),
    ])
    f = HardenedPayerFetcher(resolver=make_resolver(), connection_factory=factory)
    with pytest.raises(UnsafeTargetError):
        f.fetch_to_file(url="https://example.org/start.json", dest_path=tmp_path / "x")


# --- GAP b: a redirect with no Location is a permanent failure ----------------
def test_redirect_without_location(tmp_path):
    factory = FakeConnectionFactory([FakeResponse(status=302, headers={})])
    f = HardenedPayerFetcher(resolver=make_resolver(), connection_factory=factory)
    with pytest.raises(UnreachableError):
        f.fetch_to_file(url="https://example.org/x", dest_path=tmp_path / "x")


# --- GAP b: redirect chain exhaustion refused --------------------------------
def test_redirect_chain_exhausted(tmp_path):
    loop = [FakeResponse(status=302, headers={"Location": "https://example.org/next"})
            for _ in range(10)]
    f = HardenedPayerFetcher(resolver=make_resolver(),
                             connection_factory=FakeConnectionFactory(loop),
                             max_redirects=3)
    with pytest.raises(UnreachableError):
        f.fetch_to_file(url="https://example.org/start", dest_path=tmp_path / "x")


# --- GAP c: body exceeding MAX_DOWNLOAD_BYTES -> OversizeError, .part deleted -
def test_oversize_body_refused_and_part_cleaned(tmp_path):
    body = b"x" * 5000
    factory = FakeConnectionFactory([FakeResponse(status=200, body=body)])
    f = HardenedPayerFetcher(resolver=make_resolver(), connection_factory=factory,
                             max_download_bytes=1024)
    dest = tmp_path / "big.json"
    with pytest.raises(OversizeError):
        f.fetch_to_file(url="https://example.org/big.json", dest_path=dest)
    # No partial mirror file and no .part left behind.
    assert not dest.exists()
    assert not (tmp_path / "big.json.part").exists()


# --- A8: transient 5xx is retried, then succeeds -----------------------------
def test_transient_5xx_retried_then_succeeds(tmp_path, monkeypatch):
    monkeypatch.setattr(hf.time, "sleep", lambda s: None)  # no real backoff
    factory = FakeConnectionFactory([
        FakeResponse(status=503),
        FakeResponse(status=200, body=b'{"ok":1}'),
    ])
    f = HardenedPayerFetcher(resolver=make_resolver(), connection_factory=factory,
                             max_retries=3)
    dest = tmp_path / "x.json"
    result = f.fetch_to_file(url="https://example.org/x.json", dest_path=dest)
    assert result.status == 200
    assert dest.read_bytes() == b'{"ok":1}'
    assert len(factory.connections) == 2  # one failed attempt + one success


# --- A8: a 4xx is permanent (not retried) ------------------------------------
def test_4xx_not_retried(tmp_path, monkeypatch):
    monkeypatch.setattr(hf.time, "sleep", lambda s: None)
    factory = FakeConnectionFactory([FakeResponse(status=404) for _ in range(5)])
    f = HardenedPayerFetcher(resolver=make_resolver(), connection_factory=factory,
                             max_retries=3)
    with pytest.raises(UnreachableError):
        f.fetch_to_file(url="https://example.org/missing", dest_path=tmp_path / "x")
    assert len(factory.connections) == 1  # permanent -> no retry


# --- errored-URL log: HTTP failures carry a structured .status ---------------
def test_4xx_error_carries_structured_status(tmp_path, monkeypatch):
    """A 4xx raises UnreachableError with .status set to the HTTP code, so the
    data-quality report can record http_status without string-parsing str(e)."""
    monkeypatch.setattr(hf.time, "sleep", lambda s: None)
    factory = FakeConnectionFactory([FakeResponse(status=403)])
    f = HardenedPayerFetcher(resolver=make_resolver(), connection_factory=factory,
                             max_retries=3)
    with pytest.raises(UnreachableError) as ei:
        f.fetch_to_file(url="https://example.org/forbidden", dest_path=tmp_path / "x")
    assert ei.value.status == 403


def test_5xx_exhausted_error_carries_structured_status(tmp_path, monkeypatch):
    """A retry-exhausted 5xx raises TransientError with .status == the HTTP code."""
    from hardened_fetch_payer import TransientError
    monkeypatch.setattr(hf.time, "sleep", lambda s: None)
    factory = FakeConnectionFactory([FakeResponse(status=502) for _ in range(5)])
    f = HardenedPayerFetcher(resolver=make_resolver(), connection_factory=factory,
                             max_retries=2)
    with pytest.raises(TransientError) as ei:
        f.fetch_to_file(url="https://example.org/bad-gateway", dest_path=tmp_path / "x")
    assert ei.value.status == 502


def test_non_http_failure_has_no_status(tmp_path):
    """A redirect-with-no-Location failure is not HTTP-status-bearing beyond the 3xx
    itself; SSRF/timeout/DNS failures carry .status is None (nothing to chase a
    payer about at the HTTP layer)."""
    factory = FakeConnectionFactory([
        FakeResponse(status=302, headers={"Location": "https://internal.example/x"}),
        FakeResponse(status=200, body=b"nope"),
    ])
    f = HardenedPayerFetcher(
        resolver=make_resolver({"internal.example": "127.0.0.1"}),
        connection_factory=factory)
    with pytest.raises(UnsafeTargetError) as ei:
        f.fetch_to_file(url="https://example.org/start.json", dest_path=tmp_path / "x")
    assert ei.value.status is None


# --- A5: TLS context is never weakened ---------------------------------------
def test_tls_context_is_verifying():
    import ssl
    f = HardenedPayerFetcher()
    assert f._context.check_hostname is True
    assert f._context.verify_mode == ssl.CERT_REQUIRED
