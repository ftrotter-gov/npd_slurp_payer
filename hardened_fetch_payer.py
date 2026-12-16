#!/usr/bin/env python3
"""
Hardened HTTPS fetcher for the payer-directory slurp (Step 10 transport).

VENDORED from fhir_directory_neo4j/scripts/hardened_fetch.py and generalized for
the payer crawl. It is self-contained on purpose (no cross-repo import) so this
public/CC0 repo carries its own SSRF hardening. The SSRF core is preserved
verbatim; three payer-specific gaps were closed relative to the /metadata probe:

  GAP a  fetch the EXACT requested path -- the probe hardcoded `path += "metadata"`;
         a general crawler must retrieve whatever URL it was handed.
  GAP b  follow redirects (the spec MANDATES it) as a BOUNDED chain
         (MAX_REDIRECTS, default 5) that re-runs resolve-then-pin + is_public_ip
         on EVERY hop's target, is https-only at each hop, and REFUSES (at that
         hop, logged, run continues) any hop that is non-https or resolves to a
         private / link-local / loopback / CGNAT address -- so a 302 cannot
         smuggle the crawler onto an internal host mid-chain.
  GAP c  stream the body to a `.part` tempfile enforcing a configurable
         MAX_DOWNLOAD_BYTES ceiling MID-STREAM (default 512 MiB) instead of the
         probe's 2 MiB in-RAM read; on exceed -> abort + delete `.part` + log +
         continue (no OOM, no partial-as-complete), then atomically os.replace
         the completed `.part` into the mirror path (no half-written mirror file).

Everything else from the probe is kept: is_public_ip / _embedded_ipv4 /
mapped-v6 unwrap (A1), pinned-HTTPS connection anti-rebinding (A2), the absolute
wall-clock deadline socket (F2/F3), default-CA TLS with check_hostname=True and
NEVER verify=False (A5), an identifying CMS/NPD User-Agent (A7), and separate
connect/read timeouts (A6). Retry/backoff for transient failures is added here so
the crawler self-heals on flaky hosts (permanent refusals are never retried).
"""

import hashlib
import http.client
import ipaddress
import logging
import os
import socket
import ssl
import time
from pathlib import Path
from typing import Optional
from urllib.parse import urlsplit, urljoin

# A3: the ONLY scheme/port this fetcher will ever touch.
ALLOWED_SCHEME = "https"
ALLOWED_PORT = 443

# A6: separate connect/read timeouts. These bound a single socket operation.
CONNECT_TIMEOUT_S = 5.0
READ_TIMEOUT_S = 15.0

# A6/F2: an ABSOLUTE wall-clock cap on a single fetch attempt (connect + headers +
# body). READ_TIMEOUT_S resets on every recv, so a slowloris trickling bytes under
# it could otherwise pin a worker; this wall clock aborts the attempt regardless.
# Generous enough for a large (up to MAX_DOWNLOAD_BYTES) body on a slow-but-real
# link; overridable per-call / from .env for the crawler.
TOTAL_DEADLINE_S = 300.0

# GAP c: hard streamed body ceiling, enforced mid-stream. 512 MiB default. A
# payer directory Bundle can be large; this bounds a hostile/broken unbounded
# response without OOM. Overridable per-call / from .env.
MAX_DOWNLOAD_BYTES = 512 * 1024 * 1024
_READ_CHUNK = 65536

# GAP b: bounded redirect chain. Overridable per-call / from .env.
MAX_REDIRECTS = 5

# Retry policy for TRANSIENT failures only (timeout / connection / 5xx). Permanent
# refusals (SSRF, oversize, 4xx, redirect-exhaustion) are never retried.
MAX_RETRIES = 3

# A7: an identifying User-Agent naming CMS/NPD, sent on every request.
USER_AGENT = ("CMS-NPD-payer-slurp/1.0 "
              "(+https://directory.cms.gov; National Provider Directory payer directory mirror)")


class FetchError(Exception):
    """Base class for every fetch failure the crawler catches per-URL.

    Carries an optional structured ``status`` -- the HTTP status code when the
    failure originated from an HTTP response (4xx/5xx). ``None`` when the failure
    has no status (timeout, DNS, TLS, SSRF refusal, oversize). Additive and
    behaviour-preserving: raise sites populate it, catchers read it via
    ``getattr(e, "status", None)`` for the data-quality report."""

    def __init__(self, *args, status: Optional[int] = None):
        super().__init__(*args)
        self.status = status


class UnsafeTargetError(FetchError):
    """SSRF / scheme / port refusal -- the target is not allowed to be contacted.
    PERMANENT: never retried."""


class UnreachableError(FetchError):
    """A non-retryable reachability failure: a 4xx, a malformed/absent redirect,
    or redirect-chain exhaustion. PERMANENT for this run: never retried."""


class TransientError(UnreachableError):
    """A transient reachability failure -- connect/read timeout, connection error,
    TLS error, or a 5xx status. RETRYABLE with backoff."""


class OversizeError(FetchError):
    """The response body exceeded MAX_DOWNLOAD_BYTES -> refuse (no unbounded read).
    PERMANENT: never retried."""


class FetchResult:
    """Outcome of a successful fetch_to_file()."""

    def __init__(self, *, requested_url: str, final_url: str, status: int,
                 sha256: str, num_bytes: int, dest_path: Path):
        self.requested_url = requested_url
        self.final_url = final_url
        self.status = status
        self.sha256 = sha256
        self.num_bytes = num_bytes
        self.dest_path = dest_path


def _embedded_ipv4(ip: "ipaddress.IPv6Address"):
    """
    Extract the embedded IPv4 for the IPv6 transition forms that carry a v4
    destination, so the SSRF checks run on the ACTUAL v4 -- not on stdlib
    is_reserved/is_private flags of the wrapper. Returns the embedded IPv4Address
    or None.

      * NAT64 well-known prefix   64:ff9b::/96  -> low 32 bits
      * 6to4                      2002::/16     -> the 32 bits after 2002
      * IPv4-compatible           ::/96 (::a.b.c.d, excluding :: and ::1) -> low 32 bits

    L1 (known gap, deliberately NOT decoded here): Teredo (2001:0000::/32),
    ISATAP (::0:5efe:a.b.c.d), and the RFC8215 NAT64 prefix 64:ff9b:1::/48 are
    NOT unwrapped to their embedded v4. Decoding them means fiddly, easy-to-get-
    wrong bit math (Teredo XOR-obfuscates the client v4; RFC8215 straddles the
    RFC6052 bit-gap), and the verified SSRF core is not worth destabilizing for
    it. They are currently STILL refused, one layer out: is_public_ip's final
    check denies each of these WRAPPER forms via the stdlib is_private/is_reserved
    /is_link_local flags (verified: all resolve to public=False). That refusal
    depends on stdlib range tables (a version caveat, same as the R1 note above);
    the residual risk requires an attacker who controls DNS to point at one of
    these exact prefixes. Revisit with explicit unwrap + tests if that changes.
    """
    packed = ip.packed  # 16 bytes, network order
    if ip in ipaddress.ip_network("64:ff9b::/96"):
        return ipaddress.IPv4Address(packed[12:16])
    if ip in ipaddress.ip_network("2002::/16"):
        return ipaddress.IPv4Address(packed[2:6])
    if (ip in ipaddress.ip_network("::/96")
            and ip not in (ipaddress.IPv6Address("::"), ipaddress.IPv6Address("::1"))):
        return ipaddress.IPv4Address(packed[12:16])
    return None


def is_public_ip(*, ip_str: str) -> bool:
    """
    A1: True only for a globally-routable public unicast address. Everything an
    SSRF would target -- loopback, RFC1918 private, link-local (169.254.169.254,
    fe80::/10), CGNAT (100.64/10), unspecified, multicast, reserved -- is False.
    IPv6 forms that embed a v4 (mapped / NAT64 / 6to4 / IPv4-compat) are unwrapped
    to that v4 and judged on it, so a transition-address SSRF cannot slip through.
    """
    try:
        ip = ipaddress.ip_address(ip_str)
    except ValueError:
        return False
    # R1: unwrap an IPv4-mapped IPv6 address (::ffff:a.b.c.d) to its embedded v4
    # BEFORE the checks. Python >=3.13 delegates is_private/is_loopback through to
    # the mapped v4, but older interpreters do NOT -- so `::ffff:127.0.0.1` or
    # `::ffff:169.254.169.254` could slip past as "public". Unwrapping explicitly
    # makes the SSRF guard correct independent of the interpreter version.
    mapped = getattr(ip, "ipv4_mapped", None)
    if mapped is not None:
        ip = mapped
    # For the other v4-in-v6 transition forms (NAT64 / 6to4 / IPv4-compat) extract
    # the embedded v4 explicitly and judge on it, rather than relying on the
    # wrapper's stdlib is_reserved/is_private flags.
    elif ip.version == 6:
        embedded = _embedded_ipv4(ip)
        if embedded is not None:
            ip = embedded
    # CGNAT 100.64.0.0/10 is not flagged is_private on every Python; check it
    # explicitly so the refusal never depends on the stdlib version.
    if ip.version == 4 and ip in ipaddress.ip_network("100.64.0.0/10"):
        return False
    return not (
        ip.is_loopback or ip.is_private or ip.is_link_local
        or ip.is_multicast or ip.is_reserved or ip.is_unspecified
    )


def _install_deadline_socket(sock, *, deadline, clock) -> None:
    """
    F3: bound EVERY recv on `sock` by the remaining wall-clock budget so a trickle
    in ANY phase -- not just the body loop -- cannot outlast the deadline.
    READ_TIMEOUT_S alone resets on every recv, so a host dribbling the status line
    / headers one byte at a time could otherwise hold a worker for days before
    LineTooLong fires, and the body-loop deadline check never runs because
    getresponse() has not returned. Every recv/recv_into re-clamps the socket
    timeout to min(READ_TIMEOUT_S, remaining) and raises TimeoutError once the
    budget is spent; that routes to the (socket.timeout, TimeoutError) handler ->
    TransientError -> retry/continue (never crashes the run).
    """
    orig_recv = sock.recv
    orig_recv_into = sock.recv_into

    def _clamp() -> None:
        remaining = deadline - clock()
        if remaining <= 0:
            raise TimeoutError("exceeded total fetch deadline")
        sock.settimeout(min(READ_TIMEOUT_S, remaining))

    def _recv(*args, **kwargs):
        _clamp()
        return orig_recv(*args, **kwargs)

    def _recv_into(*args, **kwargs):
        _clamp()
        return orig_recv_into(*args, **kwargs)

    sock.recv = _recv
    sock.recv_into = _recv_into


class _PinnedHTTPSConnection(http.client.HTTPSConnection):
    """
    HTTPSConnection that connects to a PRE-VALIDATED, pinned IP (A2) while
    presenting the original hostname for both SNI and certificate hostname
    verification -- so a DNS answer that changes between our validation and the
    connect (rebinding) cannot redirect us onto an internal address.
    """

    def __init__(self, *, host: str, pinned_ip: str, context: ssl.SSLContext,
                 connect_timeout: float, read_timeout: float):
        super().__init__(host, ALLOWED_PORT, timeout=connect_timeout, context=context)
        self._pinned_ip = pinned_ip
        self._connect_timeout = connect_timeout
        self._read_timeout = read_timeout

    def connect(self) -> None:
        # Connect to the validated IP with the CONNECT timeout...
        sock = socket.create_connection((self._pinned_ip, ALLOWED_PORT),
                                        timeout=self._connect_timeout)
        # ...then wrap with SNI + hostname check against the ORIGINAL host (A2/A5).
        self.sock = self._context.wrap_socket(sock, server_hostname=self.host)
        # Separate READ timeout for all subsequent I/O on the live socket (A6).
        self.sock.settimeout(self._read_timeout)
        # F3: install the absolute wall-clock deadline over ALL socket phases
        # (status line, headers, body). Set by fetch() before request().
        deadline = getattr(self, "_deadline", None)
        clock = getattr(self, "_clock", None)
        if deadline is not None and clock is not None:
            _install_deadline_socket(self.sock, deadline=deadline, clock=clock)


class HardenedPayerFetcher:
    """Fetch an arbitrary payer URL to a file under every SSRF/DoS control."""

    def __init__(self, *, resolver=socket.getaddrinfo, clock=time.monotonic,
                 connect_timeout: float = CONNECT_TIMEOUT_S,
                 read_timeout: float = READ_TIMEOUT_S,
                 total_deadline: float = TOTAL_DEADLINE_S,
                 max_download_bytes: int = MAX_DOWNLOAD_BYTES,
                 max_redirects: int = MAX_REDIRECTS,
                 max_retries: int = MAX_RETRIES,
                 user_agent: str = USER_AGENT,
                 connection_factory=None):
        # The resolver is injectable ONLY so a unit test can drive the SSRF and
        # rebinding refusals deterministically without real DNS. Production uses
        # socket.getaddrinfo.
        self._resolver = resolver
        # The clock is injectable ONLY so a unit test can drive the wall-clock
        # deadline deterministically. Production uses time.monotonic.
        self._clock = clock
        self._connect_timeout = connect_timeout
        self._read_timeout = read_timeout
        self._total_deadline = total_deadline
        self._max_download_bytes = max_download_bytes
        self._max_redirects = max_redirects
        self._max_retries = max_retries
        self._user_agent = user_agent
        # The connection factory is injectable ONLY so a unit test can exercise
        # the redirect / streaming / byte-cap paths without a real socket (the
        # SSRF guard forbids pointing the real transport at a loopback stub). It
        # receives (host, pinned_ip) and returns an http.client-like connection.
        # Production uses the pinned HTTPS connection below.
        self._connection_factory = connection_factory or self._default_connection
        # A5: default context == system CA bundle, check_hostname=True, and
        # verify_mode=CERT_REQUIRED. We never weaken any of these.
        self._context = ssl.create_default_context()

    def _default_connection(self, *, host: str, pinned_ip: str):
        return _PinnedHTTPSConnection(
            host=host, pinned_ip=pinned_ip, context=self._context,
            connect_timeout=self._connect_timeout, read_timeout=self._read_timeout)

    def _resolve_and_validate(self, *, host: str) -> str:
        """A1+A2: resolve host, refuse if ANY answer is non-public, return a pin."""
        try:
            infos = self._resolver(host, ALLOWED_PORT, proto=socket.IPPROTO_TCP)
        except socket.gaierror as e:
            raise TransientError(f"DNS resolution failed for {host}: {e}") from e
        ips = [info[4][0] for info in infos]
        if not ips:
            raise TransientError(f"no addresses for {host}")
        # Refuse the WHOLE target if any resolved address is non-public -- never
        # cherry-pick a good IP out of a mixed answer (that is the rebinding hole).
        for ip in ips:
            if not is_public_ip(ip_str=ip):
                raise UnsafeTargetError(
                    f"refusing {host}: resolves to non-public address {ip}")
        return ips[0]

    def _validate_target(self, *, url: str):
        """A3 + GAP b: enforce https-only + :443 for a (seed or redirect) hop.
        Returns (host, path). Raises UnsafeTargetError on any violation."""
        try:
            parts = urlsplit(url)
            raw_port = parts.port  # .port parses the authority; raises on bad port
        except ValueError as e:
            # M1: a malformed authority (e.g. an out-of-range port like :999999)
            # makes urlsplit/.port raise ValueError -- NOT a FetchError, so it
            # would otherwise propagate past download_to_file and halt the whole
            # crawl. Convert to a fail-closed, never-retry refusal instead.
            raise UnsafeTargetError(f"malformed target URL {url!r}: {e}") from e
        if parts.scheme != ALLOWED_SCHEME:
            raise UnsafeTargetError(f"scheme {parts.scheme!r} not allowed (https only): {url}")
        host = parts.hostname
        if not host:
            raise UnsafeTargetError(f"no host in {url!r}")
        port = raw_port or ALLOWED_PORT
        if port != ALLOWED_PORT:
            raise UnsafeTargetError(f"port {port} not allowed (:443 only): {url}")
        path = parts.path or "/"
        if parts.query:
            path = f"{path}?{parts.query}"
        return host, path

    def fetch_to_file(self, *, url: str, dest_path) -> FetchResult:
        """
        Fetch `url` (following a bounded, per-hop-revalidated redirect chain) and
        stream the final 200 body to `dest_path` via a `.part` tempfile + atomic
        os.replace. Retries transient failures with exponential backoff. Raises a
        FetchError subclass on a permanent refusal or after retries are exhausted;
        the caller logs it and continues to the next URL.
        """
        dest_path = Path(dest_path)
        last_exc = None
        for attempt in range(self._max_retries):
            try:
                return self._fetch_once(url=url, dest_path=dest_path)
            except TransientError as e:
                last_exc = e
                if attempt < self._max_retries - 1:
                    backoff = 2 ** attempt
                    logging.warning(f"Retrying: {url} (attempt {attempt + 1}/{self._max_retries}): {e}")
                    time.sleep(backoff)
                    continue
                raise
        # Unreachable, but keep the type-checker/analyzer happy.
        raise last_exc if last_exc else UnreachableError(f"failed to fetch {url}")

    def _fetch_once(self, *, url: str, dest_path: Path) -> FetchResult:
        """A single attempt: walk the redirect chain, then stream the body."""
        # F2/F3: absolute wall-clock deadline for the WHOLE attempt (all hops +
        # body), independent of the per-operation READ_TIMEOUT_S.
        deadline = self._clock() + self._total_deadline
        current_url = url

        for hop in range(self._max_redirects + 1):
            # GAP b: re-validate scheme/host/port AND resolve-then-pin on EVERY hop.
            host, path = self._validate_target(url=current_url)
            pinned_ip = self._resolve_and_validate(host=host)

            conn = self._connection_factory(host=host, pinned_ip=pinned_ip)
            conn._deadline = deadline
            conn._clock = self._clock
            try:
                conn.request("GET", path, headers={
                    "Host": host,
                    "User-Agent": self._user_agent,        # A7
                    "Accept": "*/*",
                    "Connection": "close",
                })
                resp = conn.getresponse()
                if self._clock() > deadline:
                    raise TransientError(
                        f"{host}: exceeded total fetch deadline (headers)")

                # GAP b: follow a bounded redirect chain; each next hop is
                # re-validated at the top of this loop. A redirect to a non-https
                # or non-public target is refused there (fail-closed).
                if 300 <= resp.status < 400:
                    location = resp.getheader("Location")
                    if not location:
                        raise UnreachableError(
                            f"{host}: {resp.status} redirect with no Location header",
                            status=resp.status)
                    # Resolve relative redirects against the current URL.
                    current_url = urljoin(current_url, location)
                    continue

                if resp.status >= 500:
                    raise TransientError(f"{host}: HTTP {resp.status}", status=resp.status)
                if resp.status != 200:
                    raise UnreachableError(f"{host}: HTTP {resp.status}", status=resp.status)

                # GAP c: stream the body to `dest_path`.part, enforcing the byte
                # ceiling mid-stream, hashing as we go, then atomic os.replace.
                return self._stream_to_file(
                    resp=resp, requested_url=url, final_url=current_url,
                    dest_path=dest_path, deadline=deadline, host=host)
            except (socket.timeout, TimeoutError) as e:
                raise TransientError(f"{host}: timeout ({e})") from e
            except ssl.SSLError as e:
                raise TransientError(f"{host}: TLS error ({e})") from e
            # BadStatusLine / LineTooLong / IncompleteRead / InvalidURL are
            # http.client.HTTPException, NOT OSError. Treat as transient so a flaky
            # host is retried rather than crashing the run.
            except http.client.HTTPException as e:
                raise TransientError(
                    f"{host}: HTTP protocol error ({type(e).__name__}: {e})") from e
            except ConnectionError as e:
                raise TransientError(f"{host}: connection error ({e})") from e
            except OSError as e:
                raise TransientError(f"{host}: connection error ({e})") from e
            finally:
                conn.close()

        raise UnreachableError(
            f"{url}: exceeded {self._max_redirects} redirects")

    def _stream_to_file(self, *, resp, requested_url: str, final_url: str,
                        dest_path: Path, deadline: float, host: str) -> FetchResult:
        """
        GAP c: stream the 200 body to `<dest_path>.part`, aborting mid-stream if it
        exceeds MAX_DOWNLOAD_BYTES (no OOM), then atomically os.replace into
        `dest_path`. On ANY failure the `.part` file is deleted, so a partial
        download is never mistaken for a complete mirror file and no `.part` is
        left behind.
        """
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        part_path = Path(str(dest_path) + ".part")
        hasher = hashlib.sha256()
        num_bytes = 0
        try:
            with open(part_path, "wb") as f:
                while True:
                    # F2: enforce the wall-clock deadline across the streamed read.
                    if self._clock() > deadline:
                        raise TransientError(
                            f"{host}: exceeded total fetch deadline (body)")
                    chunk = resp.read(_READ_CHUNK)
                    if not chunk:
                        break
                    num_bytes += len(chunk)
                    if num_bytes > self._max_download_bytes:      # GAP c: hard cap
                        raise OversizeError(
                            f"{host}: body exceeds {self._max_download_bytes} bytes "
                            f"(MAX_DOWNLOAD_BYTES)")
                    f.write(chunk)
                    hasher.update(chunk)
            # A5: atomic publish -- the mirror path only ever sees a complete file.
            os.replace(part_path, dest_path)
        except BaseException:
            # A3/GAP c: never leave a partial `.part` behind on abort of any kind.
            try:
                part_path.unlink()
            except FileNotFoundError:
                pass
            raise
        return FetchResult(
            requested_url=requested_url, final_url=final_url, status=200,
            sha256=hasher.hexdigest(), num_bytes=num_bytes, dest_path=dest_path)
