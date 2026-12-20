"""MOD-13: Fail-closed URL validation, domain allowlist, and SSRF / DNS-rebinding protection."""

from __future__ import annotations

import ipaddress
import socket
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from urllib.parse import urlparse

_ALLOWED_SCHEMES: frozenset[str] = frozenset({"http", "https"})

# Hostnames unconditionally rejected in production (loopback, metadata, internal DNS suffixes).
_BLOCKED_EXACT_HOSTS: frozenset[str] = frozenset(
    {
        "localhost",
        "localhost.localdomain",
        "ip6-localhost",
        "ip6-loopback",
        "broadcasthost",
        "metadata",
        "metadata.google.internal",
        "metadata.goog",
        "instance-data",
        "host.docker.internal",
        "gateway.docker.internal",
        "kubernetes.default",
        "kubernetes.default.svc",
    }
)

_BLOCKED_HOST_SUFFIXES: tuple[str, ...] = (
    ".localhost",
    ".local",
    ".internal",
    ".home.arpa",
    ".corp",
    ".lan",
)

# RFC 6598 Carrier-Grade NAT (100.64.0.0/10) and AWS/cloud metadata IPv6 (fd00:ec2::254).
_CGNAT_NET = ipaddress.ip_network("100.64.0.0/10")
_CLOUD_METADATA_IPV4 = ipaddress.ip_address("169.254.169.254")
_CLOUD_METADATA_IPV6 = ipaddress.ip_address("fd00:ec2::254")

# Internal Orbi infrastructure ports that must NEVER be targeted even in loopback test mode.
_INTERNAL_ORBI_INFRA_PORTS: frozenset[int] = frozenset(
    {
        5432,   # PostgreSQL default
        54329,  # Orbi local Docker PostgreSQL
        54330,  # Benchmark PostgreSQL
        8080,   # OpenFGA HTTP API
        8081,   # OpenFGA gRPC
        11434,  # Local Ollama server
        6379,   # Redis
    }
)

DnsResolver = Callable[[str, int], tuple[str, ...]]


class BrowserSecurityError(ValueError):
    """Raised when a URL, redirect, domain, or resolved IP fails MOD-13 security policy."""

    def __init__(self, message: str, *, error_code: str = "BROWSER_SECURITY_BLOCKED") -> None:
        super().__init__(message)
        self.error_code = error_code


@dataclass(frozen=True)
class ValidatedDestination:
    """Validated HTTP(S) target and its resolved IP set."""

    url: str
    scheme: str
    host: str
    port: int
    resolved_ips: tuple[str, ...]


def normalize_domain_allowlist(raw: str | Iterable[str] | None) -> tuple[str, ...]:
    """Parse and normalize a comma-separated string or iterable of allowed domains."""
    if raw is None:
        return ()
    items = raw.split(",") if isinstance(raw, str) else list(raw)
    normalized: list[str] = []
    seen: set[str] = set()
    for item in items:
        cleaned = str(item).strip().lower().rstrip(".")
        if not cleaned:
            continue
        if cleaned.startswith("*."):
            cleaned = cleaned[2:]
        if "://" in cleaned or "/" in cleaned or ":" in cleaned or " " in cleaned:
            raise ValueError(
                f"Invalid domain allowlist entry {item!r}: specify bare hostnames only (e.g. 'example.com')"
            )
        if cleaned not in seen:
            seen.add(cleaned)
            normalized.append(cleaned)
    return tuple(normalized)


def default_dns_resolver(host: str, port: int) -> tuple[str, ...]:
    """Resolve all A/AAAA addresses for ``host`` using the OS resolver."""
    infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    ips: list[str] = []
    seen: set[str] = set()
    for _family, _socktype, _proto, _canonname, sockaddr in infos:
        raw_ip = str(sockaddr[0]).split("%", 1)[0]
        if raw_ip not in seen:
            seen.add(raw_ip)
            ips.append(raw_ip)
    return tuple(ips)


def _unwrap_ip(raw_ip: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address:
    addr = ipaddress.ip_address(raw_ip.strip().split("%", 1)[0])
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        return addr.ipv4_mapped
    return addr


def is_ip_blocked(
    raw_ip: str,
    *,
    allow_loopback: bool = False,
) -> tuple[bool, str | None]:
    """Return ``(True, reason)`` if ``raw_ip`` is non-public, loopback, private, link-local, or metadata."""
    try:
        addr = _unwrap_ip(raw_ip)
    except ValueError:
        return True, f"Unparseable IP address {raw_ip!r}"

    if addr == _CLOUD_METADATA_IPV4 or addr == _CLOUD_METADATA_IPV6:
        return True, f"Cloud metadata endpoint {addr} is blocked"
    if addr.is_link_local:
        return True, f"Link-local address {addr} is blocked"
    if addr.is_loopback:
        if allow_loopback:
            return False, None
        return True, f"Loopback address {addr} is blocked"
    if addr.is_unspecified:
        return True, f"Unspecified address {addr} is blocked"
    if addr.is_multicast:
        return True, f"Multicast address {addr} is blocked"
    if addr.is_reserved:
        return True, f"Reserved address {addr} is blocked"
    if addr.is_private:
        return True, f"Private network address {addr} is blocked"
    if isinstance(addr, ipaddress.IPv4Address) and addr in _CGNAT_NET:
        return True, f"Shared CGNAT address {addr} is blocked"
    if not addr.is_global:
        return True, f"Non-global IP address {addr} is blocked"
    return False, None


class BrowserNetworkPolicy:
    """Fail-closed URL, domain allowlist, SSRF, redirect, and DNS-rebinding policy."""

    def __init__(
        self,
        *,
        allowed_domains: str | Iterable[str] | None = None,
        dns_resolver: DnsResolver | None = None,
        allow_loopback_origins_for_tests: Iterable[tuple[str, int]] = (),
        blocked_internal_ports: Iterable[int] = _INTERNAL_ORBI_INFRA_PORTS,
    ) -> None:
        self._allowed_domains: tuple[str, ...] = normalize_domain_allowlist(allowed_domains)
        self._dns_resolver: DnsResolver = dns_resolver or default_dns_resolver
        self._test_loopback_origins: frozenset[tuple[str, int]] = frozenset(
            (str(h).strip().lower(), int(p)) for h, p in allow_loopback_origins_for_tests
        )
        self._blocked_internal_ports: frozenset[int] = frozenset(int(p) for p in blocked_internal_ports)

    @property
    def allowed_domains(self) -> tuple[str, ...]:
        return self._allowed_domains

    def _is_explicit_test_loopback_origin(self, host: str, port: int) -> bool:
        if not self._test_loopback_origins:
            return False
        if port in self._blocked_internal_ports:
            return False
        return (host, port) in self._test_loopback_origins

    def _matches_domain_allowlist(self, host: str) -> bool:
        if not self._allowed_domains:
            return True
        for allowed in self._allowed_domains:
            if host == allowed or host.endswith("." + allowed):
                return True
        return False

    def validate_url(self, raw_url: str) -> ValidatedDestination:
        """Strictly validate URL scheme, domain allowlist, hostnames, and every resolved IP."""
        cleaned = str(raw_url or "").strip()
        if not cleaned:
            raise BrowserSecurityError("URL must not be empty", error_code="BROWSER_INVALID_URL")
        if any(ch in cleaned for ch in ("\r", "\n", "\x00", "\t")):
            raise BrowserSecurityError(
                "URL contains forbidden control characters",
                error_code="BROWSER_INVALID_URL",
            )

        parsed = urlparse(cleaned)
        scheme = (parsed.scheme or "").lower()
        if scheme not in _ALLOWED_SCHEMES:
            raise BrowserSecurityError(
                f"URL scheme {scheme!r} is forbidden; only http and https are allowed",
                error_code="BROWSER_INVALID_URL_SCHEME",
            )
        if parsed.username is not None or parsed.password is not None:
            raise BrowserSecurityError(
                "Embedded credentials in URLs are forbidden",
                error_code="BROWSER_INVALID_URL",
            )
        if not parsed.hostname:
            raise BrowserSecurityError("URL is missing a hostname", error_code="BROWSER_INVALID_URL")

        try:
            host = parsed.hostname.strip().lower().rstrip(".").encode("idna").decode("ascii")
        except UnicodeError as exc:
            raise BrowserSecurityError(
                f"Invalid internationalized hostname: {exc}",
                error_code="BROWSER_INVALID_URL",
            ) from exc

        try:
            port = parsed.port if parsed.port is not None else (443 if scheme == "https" else 80)
        except ValueError as exc:
            raise BrowserSecurityError(
                f"Invalid URL port: {exc}",
                error_code="BROWSER_INVALID_URL",
            ) from exc
        if not (1 <= port <= 65535):
            raise BrowserSecurityError(
                f"Port {port} is out of valid range",
                error_code="BROWSER_INVALID_URL",
            )

        test_loopback_ok = self._is_explicit_test_loopback_origin(host, port)

        # Enforce domain allowlist BEFORE DNS lookup so disallowed domains fail closed immediately.
        if not self._matches_domain_allowlist(host):
            raise BrowserSecurityError(
                f"Destination domain {host!r} is not in the configured browser domain allowlist",
                error_code="BROWSER_DOMAIN_BLOCKED",
            )

        if not test_loopback_ok:
            if host in _BLOCKED_EXACT_HOSTS or any(
                host.endswith(suffix) for suffix in _BLOCKED_HOST_SUFFIXES
            ):
                raise BrowserSecurityError(
                    f"Destination host {host!r} is blocked by SSRF policy",
                    error_code="BROWSER_SSRF_BLOCKED",
                )

        # Check literal IP host directly first (handles 127.0.0.1, ::1, [::ffff:127.0.0.1], 169.254.169.254).
        literal_ip: str | None = None
        try:
            _unwrap_ip(host)
            literal_ip = host
        except ValueError:
            literal_ip = None

        if literal_ip is not None:
            blocked, reason = is_ip_blocked(literal_ip, allow_loopback=test_loopback_ok)
            if blocked:
                raise BrowserSecurityError(
                    f"Destination IP {literal_ip!r} is blocked by SSRF policy: {reason}",
                    error_code="BROWSER_SSRF_BLOCKED",
                )
            resolved_ips = (literal_ip,)
        else:
            try:
                resolved_ips = self._dns_resolver(host, port)
            except Exception as exc:
                raise BrowserSecurityError(
                    f"DNS resolution failed for {host!r} (fail-closed): {type(exc).__name__}",
                    error_code="BROWSER_DNS_RESOLUTION_FAILED",
                ) from exc
            if not resolved_ips:
                raise BrowserSecurityError(
                    f"DNS resolution returned zero addresses for {host!r} (fail-closed)",
                    error_code="BROWSER_DNS_RESOLUTION_FAILED",
                )
            for ip_str in resolved_ips:
                blocked, reason = is_ip_blocked(ip_str, allow_loopback=test_loopback_ok)
                if blocked:
                    raise BrowserSecurityError(
                        f"Host {host!r} resolved to blocked address {ip_str!r}: {reason}",
                        error_code="BROWSER_SSRF_BLOCKED",
                    )

        return ValidatedDestination(
            url=cleaned,
            scheme=scheme,
            host=host,
            port=port,
            resolved_ips=resolved_ips,
        )

    def validate_connected_peer(
        self,
        *,
        url: str,
        remote_ip: str | None,
        remote_port: int | None,
    ) -> None:
        """Defense-in-depth DNS-rebinding check against Chromium's actual connected remote IP."""
        if not remote_ip:
            return
        parsed = urlparse(url)
        host = (parsed.hostname or "").strip().lower().rstrip(".")
        port = (
            remote_port
            if remote_port is not None
            else (parsed.port or (443 if parsed.scheme.lower() == "https" else 80))
        )
        test_loopback_ok = self._is_explicit_test_loopback_origin(host, int(port))
        blocked, reason = is_ip_blocked(remote_ip, allow_loopback=test_loopback_ok)
        if blocked:
            raise BrowserSecurityError(
                f"Connected peer IP {remote_ip!r} for {host!r} violates SSRF / DNS-rebinding policy: {reason}",
                error_code="BROWSER_DNS_REBINDING_BLOCKED",
            )
