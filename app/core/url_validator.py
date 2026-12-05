"""
URL validation with SSRF protection.

Rules enforced:
  1. Scheme must be http or https.
  2. Cloud metadata endpoints are always blocked.
  3. Private / link-local / loopback addresses are blocked unless
     ALLOW_LOCALHOST_TARGETS=true in settings (for local demo use only).
"""
import ipaddress
import socket
from urllib.parse import urlparse

from app.core.config import settings

# Always-blocked hostnames regardless of allow_localhost_targets
_BLOCKED_HOSTS: frozenset[str] = frozenset(settings.blocked_hosts)

# Private/loopback IP network ranges
_PRIVATE_NETWORKS = [
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.168.0.0/16"),
    ipaddress.ip_network("169.254.0.0/16"),   # link-local
    ipaddress.ip_network("fc00::/7"),          # IPv6 unique-local
    ipaddress.ip_network("fe80::/10"),         # IPv6 link-local
    ipaddress.ip_network("::1/128"),           # IPv6 loopback
]


class URLValidationError(ValueError):
    pass


def _is_loopback_host(host: str) -> bool:
    if host in ("localhost", "localhost."):
        return True
    try:
        addr = ipaddress.ip_address(host)
        return addr.is_loopback
    except ValueError:
        pass
    # DNS resolve and check
    try:
        infos = socket.getaddrinfo(host, None)
        for _, _, _, _, sockaddr in infos:
            ip = sockaddr[0]
            try:
                if ipaddress.ip_address(ip).is_loopback:
                    return True
            except ValueError:
                pass
    except (socket.gaierror, OSError):
        pass
    return False


def _is_private_host(host: str) -> bool:
    try:
        addr = ipaddress.ip_address(host)
        return addr.is_private or any(addr in net for net in _PRIVATE_NETWORKS)
    except ValueError:
        pass
    try:
        infos = socket.getaddrinfo(host, None)
        for _, _, _, _, sockaddr in infos:
            ip = sockaddr[0]
            try:
                addr = ipaddress.ip_address(ip)
                if addr.is_private or any(addr in net for net in _PRIVATE_NETWORKS):
                    return True
            except ValueError:
                pass
    except (socket.gaierror, OSError):
        pass
    return False


def validate_target_url(url: str) -> str:
    """
    Validate a monitoring target URL.

    Returns the normalised URL string on success.
    Raises URLValidationError describing why the URL was rejected.
    """
    parsed = urlparse(url)

    if parsed.scheme not in ("http", "https"):
        raise URLValidationError("URL must use http or https scheme.")

    host = parsed.hostname or ""
    if not host:
        raise URLValidationError("URL must have a valid host.")

    # Always-blocked hosts (cloud metadata etc.)
    if host in _BLOCKED_HOSTS:
        raise URLValidationError(f"Host '{host}' is not allowed as a monitoring target.")

    # Loopback / localhost
    if _is_loopback_host(host):
        if not settings.allow_localhost_targets:
            raise URLValidationError(
                "Localhost targets are not permitted. "
                "Set ALLOW_LOCALHOST_TARGETS=true to enable them for local development."
            )
        # Allowed for local demo – fall through

    # Private network ranges (not loopback)
    elif _is_private_host(host):
        raise URLValidationError(
            f"Host '{host}' resolves to a private network address and cannot be used as a monitoring target."
        )

    return url
