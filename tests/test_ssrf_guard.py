"""A1/A2/A3: SSRF guard + resolve-then-pin + scheme/port enforcement."""

import pytest

import hardened_fetch_payer as hf
from hardened_fetch_payer import (
    HardenedPayerFetcher, UnsafeTargetError, TransientError, is_public_ip,
)
from conftest import make_resolver


# --- A1: is_public_ip refuses everything an SSRF would target ----------------
@pytest.mark.parametrize("ip", [
    "127.0.0.1",            # loopback
    "10.0.0.1",             # RFC1918
    "172.16.5.4",           # RFC1918
    "192.168.1.1",          # RFC1918
    "169.254.169.254",      # link-local (cloud metadata)
    "100.64.1.1",           # CGNAT 100.64/10
    "0.0.0.0",              # unspecified
    "224.0.0.1",            # multicast
    "::1",                  # v6 loopback
    "fe80::1",              # v6 link-local
    "::ffff:127.0.0.1",     # v4-mapped loopback
    "::ffff:169.254.169.254",  # v4-mapped metadata
    "64:ff9b::7f00:1",      # NAT64-embedded 127.0.0.1
    "2002:7f00:1::",        # 6to4-embedded 127.0.0.1
])
def test_is_public_ip_refuses_nonpublic(ip):
    assert is_public_ip(ip_str=ip) is False


@pytest.mark.parametrize("ip", ["93.184.216.34", "8.8.8.8", "2606:2800:220:1::"])
def test_is_public_ip_allows_public(ip):
    assert is_public_ip(ip_str=ip) is True


# --- A3: scheme / port enforcement (https + :443 only) -----------------------
def test_validate_target_refuses_http():
    f = HardenedPayerFetcher()
    with pytest.raises(UnsafeTargetError):
        f._validate_target(url="http://example.org/x.json")


def test_validate_target_refuses_nonstandard_port():
    f = HardenedPayerFetcher()
    with pytest.raises(UnsafeTargetError):
        f._validate_target(url="https://example.org:8443/x.json")


def test_validate_target_refuses_non_http_scheme():
    f = HardenedPayerFetcher()
    with pytest.raises(UnsafeTargetError):
        f._validate_target(url="file:///etc/passwd")


# --- M1: a malformed authority raises UnsafeTargetError, NOT a bare ValueError.
@pytest.mark.parametrize("bad", [
    "https://evil.com:999999/x",   # out-of-range port -> .port raises ValueError
    "https://evil.com:notaport/x",
    "https://evil.com:-1/x",
])
def test_validate_target_malformed_port_is_unsafe_not_valueerror(bad):
    # Before M1 the ValueError from urlsplit().port escaped _validate_target and
    # propagated past download_to_file to halt the whole crawl. It must now be a
    # fail-closed UnsafeTargetError (never-retried, caught by download_to_file).
    f = HardenedPayerFetcher()
    with pytest.raises(UnsafeTargetError):
        f._validate_target(url=bad)


def test_validate_target_returns_host_and_path_with_query():
    f = HardenedPayerFetcher()
    host, path = f._validate_target(url="https://example.org/a/b?x=1&y=2")
    assert host == "example.org"
    assert path == "/a/b?x=1&y=2"


# --- A2: resolve-then-pin refuses a mixed answer (no cherry-picking) ---------
def test_resolve_refuses_when_any_answer_nonpublic():
    # example.org resolves to one public + one private IP -> refuse the WHOLE target.
    def resolver(host, port, proto=None):
        import socket as s
        return [
            (s.AF_INET, s.SOCK_STREAM, 0, "", ("93.184.216.34", port)),
            (s.AF_INET, s.SOCK_STREAM, 0, "", ("10.0.0.5", port)),
        ]
    f = HardenedPayerFetcher(resolver=resolver)
    with pytest.raises(UnsafeTargetError):
        f._resolve_and_validate(host="example.org")


def test_resolve_returns_pin_for_all_public():
    f = HardenedPayerFetcher(resolver=make_resolver({"example.org": "93.184.216.34"}))
    assert f._resolve_and_validate(host="example.org") == "93.184.216.34"


def test_resolve_dns_failure_is_transient():
    f = HardenedPayerFetcher(resolver=make_resolver({"nope.example": None}))
    with pytest.raises(TransientError):
        f._resolve_and_validate(host="nope.example")
