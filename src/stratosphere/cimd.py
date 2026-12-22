"""OAuth 2.0 Client ID Metadata Documents (CIMD) validation and SSRF-safe fetcher.

Implements draft-ietf-oauth-client-id-metadata-document (adopted by MCP 2025-11-25):
- URL-shaped client_id must be HTTPS, have a non-empty non-root path without '.'/'..'
  segments, no fragment, no userinfo, and no IP-literal or private/loopback/reserved host.
- Document is fetched directly (no HTTP redirects, strict 5s timeout, strict 16 KiB size cap).
- Strict UTF-8 and RFC 8259 JSON decoding (rejecting NaN/Infinity).
- Exact string match on document['client_id'] == client_id.
- Every redirect_uris entry must be an absolute, fragment-free HTTPS (or loopback HTTP) URI.
- Rejects symmetric client-secret auth methods per CIMD Section 4.1 (allows 'none').
- Bounded in-memory TTL cache respecting Cache-Control max-age (clamped 60s..3600s).
"""

from __future__ import annotations

import ipaddress
import json
import re
import socket
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Optional
from urllib.parse import urlsplit, urlunsplit

import httpx

from .security import validate_oauth_redirect_uri

MAX_CIMD_BYTES = 16384
CIMD_FETCH_TIMEOUT_SECONDS = 5.0
CIMD_DEFAULT_TTL_SECONDS = 300
CIMD_MIN_TTL_SECONDS = 60
CIMD_MAX_TTL_SECONDS = 3600
CIMD_MAX_CACHE_ENTRIES = 128

# Symmetric secret auth methods forbidden by draft-ietf-oauth-client-id-metadata-document
_FORBIDDEN_CIMD_AUTH_METHODS = frozenset({
    "client_secret_post",
    "client_secret_basic",
    "client_secret_jwt",
})

_MAX_AGE_RE = re.compile(r"(?:^|,)\s*max-age\s*=\s*(\d+)\b", re.IGNORECASE)


@dataclass(frozen=True)
class CIMDClientMetadata:
    client_id: str
    client_name: str
    redirect_uris: tuple[str, ...]
    token_endpoint_auth_method: str
    grant_types: tuple[str, ...]
    response_types: tuple[str, ...]
    fetched_at: float
    expires_at: float


class CIMDValidationError(ValueError):
    """Raised when a CIMD client_id or metadata document fails validation."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def _reject_json_constant(constant: str) -> None:
    raise ValueError(f"Invalid JSON constant: {constant}")


def _is_ip_literal(hostname: str) -> bool:
    try:
        ipaddress.ip_address(hostname.strip("[]"))
        return True
    except ValueError:
        return False


def _is_public_routable_ip(ip_str: str) -> bool:
    """Return True iff ip_str is a globally routable unicast IP address.

    Unwraps IPv4-mapped IPv6 addresses and requires ipaddress.is_global so
    CGNAT (100.64.0.0/10), RFC1918, loopback, link-local, ULA, documentation,
    multicast, reserved, and unspecified ranges are all rejected.
    """
    try:
        addr = ipaddress.ip_address(ip_str.strip("[]"))
    except ValueError:
        return False
    if isinstance(addr, ipaddress.IPv6Address):
        if addr.ipv4_mapped is not None:
            addr = addr.ipv4_mapped
        elif addr.sixtofour is not None and not addr.sixtofour.is_global:
            return False
    if not addr.is_global:
        return False
    if (
        addr.is_private
        or addr.is_loopback
        or addr.is_link_local
        or addr.is_multicast
        or addr.is_reserved
        or addr.is_unspecified
    ):
        return False
    return True


def is_valid_cimd_client_id(client_id: str) -> bool:
    """Return True iff client_id is a syntactically valid CIMD HTTPS URL."""
    if not isinstance(client_id, str) or not client_id or len(client_id) > 2048:
        return False
    if "#" in client_id or any(c.isspace() for c in client_id):
        return False
    try:
        parts = urlsplit(client_id)
        _ = parts.port
    except ValueError:
        return False
    if parts.scheme != "https":
        return False
    if not parts.hostname:
        return False
    if parts.username is not None or parts.password is not None:
        return False
    # Reject bare IP literals and localhost/internal names
    host_l = parts.hostname.lower().rstrip(".")
    if _is_ip_literal(host_l) or host_l in ("localhost", "localhost.localdomain") or host_l.endswith(".local"):
        return False
    # CIMD Section 3: MUST contain a non-empty path component (not empty or root '/')
    # and MUST NOT contain single-dot or double-dot path segments.
    if not parts.path or parts.path == "/":
        return False
    segments = parts.path.split("/")
    if any(seg in (".", "..") for seg in segments):
        return False
    return True


def is_valid_cimd_redirect_uri(uri: str) -> bool:
    """Validate a single redirect_uris entry in a CIMD document."""
    return validate_oauth_redirect_uri(uri)


def _resolve_and_verify_host_ssrf_safe(hostname: str, port: int) -> list[str]:
    """Resolve hostname and ensure EVERY returned IP is globally routable (SSRF defense).

    Returns a deduplicated list of validated globally routable IP strings for connection pinning.
    """
    try:
        infos = socket.getaddrinfo(hostname, port, type=socket.SOCK_STREAM)
    except OSError as exc:
        raise CIMDValidationError("cimd_dns_failed", f"DNS resolution failed for CIMD host: {exc}") from exc
    if not infos:
        raise CIMDValidationError("cimd_dns_empty", "DNS resolution returned no addresses for CIMD host")
    validated_ips: list[str] = []
    seen: set[str] = set()
    for info in infos:
        ip_str = str(info[4][0])
        if not _is_public_routable_ip(ip_str):
            raise CIMDValidationError("cimd_ssrf_blocked", "CIMD client_id host resolves to a non-public IP address")
        if ip_str not in seen:
            seen.add(ip_str)
            validated_ips.append(ip_str)
    return validated_ips


def _verify_host_ssrf_safe(hostname: str, port: int) -> None:
    """Backward-compatible wrapper that validates all resolved IPs for hostname."""
    _resolve_and_verify_host_ssrf_safe(hostname, port)


def _build_pinned_url(client_id: str, pinned_ip: str, port: int) -> str:
    """Rewrite a validated HTTPS CIMD URL to connect directly to pinned_ip."""
    parts = urlsplit(client_id)
    ip_host = f"[{pinned_ip}]" if ":" in pinned_ip else pinned_ip
    netloc = f"{ip_host}:{port}" if parts.port is not None or port != 443 else ip_host
    return urlunsplit((parts.scheme, netloc, parts.path, parts.query, ""))


def _verify_connected_peer_ssrf_safe(resp: httpx.Response) -> None:
    """Verify the actual connected peer IP if exposed by the underlying transport."""
    stream = resp.extensions.get("network_stream")
    if stream is None or not hasattr(stream, "get_extra_info"):
        return
    try:
        peer = stream.get_extra_info("peername")
    except Exception:
        return
    if isinstance(peer, tuple) and peer and isinstance(peer[0], str):
        if not _is_public_routable_ip(peer[0]):
            raise CIMDValidationError("cimd_ssrf_blocked", "CIMD connected peer resolved to a non-public IP address")


def _parse_cache_ttl(cache_control: Optional[str]) -> int:
    if not cache_control:
        return CIMD_DEFAULT_TTL_SECONDS
    lower = cache_control.lower()
    if "no-store" in lower or "no-cache" in lower:
        return CIMD_MIN_TTL_SECONDS
    m = _MAX_AGE_RE.search(cache_control)
    if not m:
        return CIMD_DEFAULT_TTL_SECONDS
    try:
        val = int(m.group(1))
    except ValueError:
        return CIMD_DEFAULT_TTL_SECONDS
    return max(CIMD_MIN_TTL_SECONDS, min(CIMD_MAX_TTL_SECONDS, val))


def parse_cimd_document(
    client_id: str,
    raw_body: bytes,
    *,
    status_code: int,
    redirected: bool,
    cache_control: Optional[str] = None,
    now: Optional[float] = None,
) -> CIMDClientMetadata:
    """Validate and parse a fetched CIMD HTTP response into CIMDClientMetadata."""
    if not is_valid_cimd_client_id(client_id):
        raise CIMDValidationError("invalid_client_id", "client_id is not a valid CIMD HTTPS URL")
    if redirected:
        raise CIMDValidationError("cimd_redirect_disallowed", "CIMD metadata endpoint must not redirect")
    if status_code != 200:
        raise CIMDValidationError("cimd_http_status", f"CIMD metadata fetch returned HTTP {status_code}")
    if not raw_body or len(raw_body) >= MAX_CIMD_BYTES:
        raise CIMDValidationError("cimd_size_invalid", "CIMD metadata document is empty or exceeds size limit")

    try:
        doc = json.loads(raw_body.decode("utf-8"), parse_constant=_reject_json_constant)
    except (UnicodeDecodeError, ValueError) as exc:
        raise CIMDValidationError("cimd_invalid_json", "CIMD metadata document is not valid UTF-8 JSON") from exc

    if not isinstance(doc, dict):
        raise CIMDValidationError("cimd_not_object", "CIMD metadata document must be a JSON object")

    if doc.get("client_id") != client_id:
        raise CIMDValidationError("cimd_client_id_mismatch", "CIMD document client_id does not exactly match URL")

    redirect_uris = doc.get("redirect_uris")
    if (
        not isinstance(redirect_uris, list)
        or not redirect_uris
        or not all(isinstance(u, str) and is_valid_cimd_redirect_uri(u) for u in redirect_uris)
    ):
        raise CIMDValidationError("cimd_invalid_redirect_uris", "CIMD document must contain valid fragment-free redirect_uris")

    auth_method = str(doc.get("token_endpoint_auth_method") or "none").strip()
    if auth_method in _FORBIDDEN_CIMD_AUTH_METHODS or auth_method != "none":
        raise CIMDValidationError(
            "cimd_unsupported_auth_method",
            f"Unsupported CIMD token_endpoint_auth_method: {auth_method}",
        )

    raw_grants = doc.get("grant_types")
    if raw_grants is not None:
        if not isinstance(raw_grants, list) or not all(isinstance(g, str) for g in raw_grants):
            raise CIMDValidationError("cimd_invalid_grant_types", "CIMD grant_types must be a list of strings")
        if "authorization_code" not in raw_grants:
            raise CIMDValidationError("cimd_missing_auth_code_grant", "CIMD grant_types must allow authorization_code")
        grant_types = tuple(raw_grants)
    else:
        grant_types = ("authorization_code", "refresh_token")

    raw_resp_types = doc.get("response_types")
    if raw_resp_types is not None:
        if not isinstance(raw_resp_types, list) or not all(isinstance(r, str) for r in raw_resp_types):
            raise CIMDValidationError("cimd_invalid_response_types", "CIMD response_types must be a list of strings")
        if "code" not in raw_resp_types:
            raise CIMDValidationError("cimd_missing_code_response", "CIMD response_types must allow code")
        response_types = tuple(raw_resp_types)
    else:
        response_types = ("code",)

    client_name = str(doc.get("client_name") or urlsplit(client_id).hostname or "cimd-client").strip()[:128]
    ts = time.time() if now is None else now
    ttl = _parse_cache_ttl(cache_control)
    return CIMDClientMetadata(
        client_id=client_id,
        client_name=client_name,
        redirect_uris=tuple(redirect_uris),
        token_endpoint_auth_method=auth_method,
        grant_types=grant_types,
        response_types=response_types,
        fetched_at=ts,
        expires_at=ts + ttl,
    )


class CIMDMetadataResolver:
    """Thread-safe, SSRF-protected CIMD metadata resolver with bounded TTL caching."""

    def __init__(
        self,
        *,
        transport: Optional[httpx.BaseTransport] = None,
        skip_dns_check: bool = False,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._transport = transport
        self._skip_dns_check = skip_dns_check
        self._clock = clock
        self._lock = threading.Lock()
        self._cache: dict[str, CIMDClientMetadata] = {}

    def clear_cache(self) -> None:
        with self._lock:
            self._cache.clear()

    def resolve(self, client_id: str) -> CIMDClientMetadata:
        if not is_valid_cimd_client_id(client_id):
            raise CIMDValidationError("invalid_client_id", "client_id is not a valid CIMD HTTPS URL")

        now = self._clock()
        with self._lock:
            cached = self._cache.get(client_id)
            if cached is not None and cached.expires_at > now:
                return cached

        parts = urlsplit(client_id)
        hostname = parts.hostname or ""
        port = parts.port or 443
        request_url = client_id
        request_headers = {
            "Accept": "application/json",
            "User-Agent": "Stratosphere-OAuth-CIMD/1.0",
        }
        request_extensions: dict[str, Any] = {}
        if not self._skip_dns_check:
            validated_ips = _resolve_and_verify_host_ssrf_safe(hostname, port)
            pinned_ip = validated_ips[0]
            request_url = _build_pinned_url(client_id, pinned_ip, port)
            request_headers["Host"] = f"{hostname}:{port}" if parts.port is not None else hostname
            request_extensions["sni_hostname"] = hostname

        raw = bytearray()
        status_code = 0
        redirected = False
        cache_control: Optional[str] = None
        try:
            with httpx.Client(
                transport=self._transport,
                follow_redirects=False,
                trust_env=False,
                timeout=CIMD_FETCH_TIMEOUT_SECONDS,
            ) as client:
                req = client.build_request(
                    "GET",
                    request_url,
                    headers=request_headers,
                    extensions=request_extensions or None,
                )
                resp = client.send(req, stream=True)
                try:
                    _verify_connected_peer_ssrf_safe(resp)
                    status_code = resp.status_code
                    redirected = bool(resp.history) or (300 <= status_code < 400)
                    cache_control = resp.headers.get("cache-control")
                    if status_code == 200 and not redirected:
                        for chunk in resp.iter_bytes(chunk_size=2048):
                            raw.extend(chunk)
                            if len(raw) >= MAX_CIMD_BYTES:
                                break
                finally:
                    resp.close()
        except CIMDValidationError:
            raise
        except httpx.HTTPError as exc:
            raise CIMDValidationError("cimd_fetch_failed", f"Failed to fetch CIMD metadata: {exc.__class__.__name__}") from exc

        meta = parse_cimd_document(
            client_id,
            bytes(raw),
            status_code=status_code,
            redirected=redirected,
            cache_control=cache_control,
            now=self._clock(),
        )

        with self._lock:
            if len(self._cache) >= CIMD_MAX_CACHE_ENTRIES:
                # Evict expired entries first, then oldest
                cur = self._clock()
                expired = [k for k, v in self._cache.items() if v.expires_at <= cur]
                for k in expired:
                    self._cache.pop(k, None)
                if len(self._cache) >= CIMD_MAX_CACHE_ENTRIES:
                    oldest_key = min(self._cache.items(), key=lambda kv: kv[1].fetched_at)[0]
                    self._cache.pop(oldest_key, None)
            self._cache[client_id] = meta
        return meta


_DEFAULT_CIMD_RESOLVER = CIMDMetadataResolver()


def get_default_cimd_resolver() -> CIMDMetadataResolver:
    return _DEFAULT_CIMD_RESOLVER
