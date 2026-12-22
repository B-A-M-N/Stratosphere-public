"""Fail-closed hostname-routed restricted public ingress proxy for Stratosphere & Dots Bridges.

Architecture (STS-R12-001, STS-R12-003, STS-R15-009, STS-R16-001, STS-R16-002):
- One restricted ingress service on 127.0.0.1:8798 routing by exact configured HTTPS hostname:
    * Stratosphere callback/OAuth host -> 127.0.0.1:8799 (Spark OAuth 2.1 + Spark/Poke MCP callbacks ONLY)
    * dot-personal host                -> 127.0.0.1:8771 (exact pinned Dots Bridge OAuth/MCP routes ONLY)
    * dot-business-1 host              -> 127.0.0.1:8772 (exact pinned Dots Bridge OAuth/MCP routes ONLY)
    * dot-business-2 host              -> 127.0.0.1:8773 (exact pinned Dots Bridge OAuth/MCP routes ONLY)
- Dedicated loopback Ocliv `upstream-oauth` publication listeners:
    * 127.0.0.1:8781..8783 -> dot-personal, dot-business-1, dot-business-2
    * 127.0.0.1:8784+      -> per-account Gemini Spark listeners driven by Ocliv's `--resource-file`
                              handoff (returning Ocliv's exact pre-handoff `503 resource not configured`
                              before binding, and dynamically activating the real account-bound OAuth/MCP
                              app as soon as Ocliv atomically writes the canonical `/r/<pub_id>/mcp` URL).
- No synthetic MCP `tools/list` fabrication: upstream Dots Bridge and finalized Spark apps must
  actually answer MCP protocol verification themselves (STS-R16-002).
- Rejects malformed publication inventory and duplicate ports explicitly, binds and supervises
  every listener socket, and publishes per-listener readiness evidence.
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import os
import re
import signal
import socket
import stat
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional
from urllib.parse import unquote, urlsplit

import httpx
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse, Response, StreamingResponse
from starlette.routing import Route

_SAFE_ID = r"[A-Za-z0-9_-]{3,80}"
MAX_INGRESS_REQUEST_BYTES = 512 * 1024

# Exact pre-handoff signal recognized by Ocliv's `publishInitialProbeOK()` (`UnboundHandoff`)
UNBOUND_HANDOFF_BODY = "resource not configured\n"


class IngressConfigError(RuntimeError):
    """Raised when publication inventory or listener configuration is malformed or conflicting."""


# Exact public routes allowed on the Stratosphere callback/OAuth hostname
_STRATOSPHERE_ALLOWLIST: list[tuple[set[str], re.Pattern[str]]] = [
    ({"GET", "HEAD"}, re.compile(r"^/\.well-known/oauth-protected-resource$")),
    ({"GET", "HEAD"}, re.compile(r"^/\.well-known/oauth-authorization-server$")),
    ({"POST"}, re.compile(r"^/v1/oauth/spark/register$")),
    ({"GET", "POST"}, re.compile(r"^/v1/oauth/spark/authorize$")),
    ({"POST"}, re.compile(r"^/v1/oauth/spark/token$")),
    ({"POST"}, re.compile(r"^/v1/oauth/spark/revoke$")),
    ({"POST"}, re.compile(rf"^/v1/callbacks/spark/{_SAFE_ID}/mcp$")),
    ({"POST"}, re.compile(rf"^/v1/callbacks/poke/{_SAFE_ID}/mcp$")),
]

# Exact public routes allowed on a dedicated Poke-only single-host callback hostname (UX-R4-001)
_POKE_ONLY_ALLOWLIST: list[tuple[set[str], re.Pattern[str]]] = [
    ({"POST"}, re.compile(rf"^/v1/callbacks/poke/{_SAFE_ID}/mcp$")),
]

# Exact public routes registered by pinned upstream dots-bridge (FastMCP PersonalOAuth + /mcp)
_DOTS_BRIDGE_ALLOWLIST: list[tuple[set[str], re.Pattern[str]]] = [
    ({"GET", "HEAD", "OPTIONS"}, re.compile(r"^/\.well-known/oauth-authorization-server$")),
    ({"GET", "HEAD", "OPTIONS"}, re.compile(r"^/\.well-known/oauth-protected-resource(?:/mcp)?$")),
    ({"GET", "HEAD", "POST"}, re.compile(r"^/authorize$")),
    ({"GET", "HEAD", "POST"}, re.compile(r"^/consent$")),
    ({"POST", "OPTIONS"}, re.compile(r"^/token$")),
    ({"POST", "OPTIONS"}, re.compile(r"^/revoke$")),
    ({"POST", "DELETE"}, re.compile(r"^/mcp$")),
]

# Exact public routes allowed on a dedicated loopback Ocliv `upstream-oauth` publication listener
# (bound by loopback port, independent of shared relay Host header).
_UPSTREAM_OAUTH_PUBLICATION_ALLOWLIST: list[tuple[set[str], re.Pattern[str]]] = [
    ({"GET", "HEAD", "OPTIONS"}, re.compile(r"^/\.well-known/oauth-authorization-server$")),
    ({"GET", "HEAD", "OPTIONS"}, re.compile(r"^/\.well-known/oauth-protected-resource(?:/mcp)?$")),
    ({"GET", "HEAD", "POST"}, re.compile(r"^/oauth/authorize$")),
    ({"GET", "HEAD", "POST"}, re.compile(r"^/oauth/consent$")),
    ({"POST", "OPTIONS"}, re.compile(r"^/oauth/token$")),
    ({"POST", "OPTIONS"}, re.compile(r"^/oauth/revoke$")),
    ({"POST", "OPTIONS"}, re.compile(r"^/oauth/register$")),
    ({"POST", "DELETE"}, re.compile(r"^/mcp$")),
]

DOTS_UPSTREAM_OAUTH_PROXY_PORTS: dict[str, int] = {
    "dot-personal": 8781,
    "dot-business-1": 8782,
    "dot-business-2": 8783,
}

_REQUEST_HOP_BY_HOP = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
    "content-length",
    "accept-encoding",
}

_RESPONSE_STRIP_HEADERS = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
    "content-encoding",
    "content-length",
}


def _normalize_host(raw_host: str) -> str:
    h = (raw_host or "").strip().lower()
    if not h:
        return ""
    if h.startswith("["):
        end = h.find("]")
        return h[: end + 1] if end != -1 else h
    return h.split(":", 1)[0]


def _host_from_env_or_url(val: Optional[str]) -> str:
    if not val or not val.strip():
        return ""
    s = val.strip()
    if "://" in s:
        return _normalize_host(urlsplit(s).netloc)
    return _normalize_host(s)


def _has_traversal(raw_path: str) -> bool:
    decoded = unquote(raw_path)
    if ".." in decoded or "\\" in decoded or "//" in decoded or "\x00" in decoded:
        return True
    return False


def resource_file_path_for_role(
    role: str,
    state_root: Optional[Path] = None,
    *,
    account_id: Optional[str] = None,
) -> Path:
    """Return a collision-free, owner-only 0600 Ocliv `--resource-file` handoff path (STS-R17-005).

    Uses stable account_id when provided, or a hash-disambiguated role slug so two accounts
    whose aliases sanitize to the same string can never share a binding path.
    """
    root = state_root or Path(os.environ.get("STRATOSPHERE_STATE_DIR") or (Path.home() / ".stratosphere"))
    if account_id and account_id.strip():
        safe_id = re.sub(r"[^A-Za-z0-9_.-]+", "-", account_id.strip())
        digest = hashlib.sha256(f"{role}\x00{account_id}".encode("utf-8")).hexdigest()[:10]
        return root / "ocliv-resources" / f"{safe_id}-{digest}.resource"
    safe_role = re.sub(r"[^A-Za-z0-9_.-]+", "-", role.strip()) or "unknown"
    if role in DOTS_UPSTREAM_OAUTH_PROXY_PORTS:
        return root / "ocliv-resources" / f"{safe_role}.resource"
    digest = hashlib.sha256(role.encode("utf-8")).hexdigest()[:10]
    return root / "ocliv-resources" / f"{safe_role}-{digest}.resource"


def _normalize_origin(raw_origin: Optional[str]) -> Optional[str]:
    if not raw_origin or not raw_origin.strip():
        return None
    p = urlsplit(raw_origin.strip())
    if p.scheme != "https" or not p.hostname:
        return None
    host = p.hostname.lower()
    port = f":{p.port}" if p.port and p.port != 443 else ""
    return f"https://{host}{port}"


def validate_bound_resource_url(
    raw_url: str,
    *,
    expected_relay_host: Optional[str] = None,
    expected_relay_origin: Optional[str] = None,
    expected_publication_id: Optional[str] = None,
) -> Optional[str]:
    """Validate an Ocliv resource-file URL and return its canonical `public_base_url` (without `/mcp`), or None (STS-R17-005)."""
    s = (raw_url or "").strip().rstrip("/")
    if not s or any(c.isspace() for c in s):
        return None
    parsed = urlsplit(s)
    if parsed.scheme != "https" or not parsed.hostname or parsed.query or parsed.fragment or parsed.username or parsed.password:
        return None
    actual_origin = _normalize_origin(f"{parsed.scheme}://{parsed.netloc}")
    if expected_relay_origin:
        want_origin = _normalize_origin(expected_relay_origin)
        if not want_origin or actual_origin != want_origin:
            return None
    if expected_relay_host and _normalize_host(parsed.hostname) != _normalize_host(expected_relay_host):
        return None
    base = s[:-4] if s.endswith("/mcp") else s
    base_path = urlsplit(base).path.rstrip("/")
    m = re.fullmatch(r"/r/([A-Za-z0-9_-]{3,80})", base_path)
    if not m:
        return None
    if expected_publication_id and m.group(1) != expected_publication_id.strip():
        return None
    return base


def _read_regular_owner_0600_file(path: Path, *, max_bytes: int = 4096) -> Optional[str]:
    """Open once with O_NOFOLLOW and validate fstat on the opened descriptor (STS-R17-006)."""
    try:
        fd = os.open(str(path), os.O_RDONLY | os.O_NOFOLLOW)
    except OSError:
        return None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            return None
        if st.st_uid != os.getuid():
            return None
        if (st.st_mode & 0o077) != 0:
            return None
        if st.st_size <= 0 or st.st_size > max_bytes:
            return None
        chunks: list[bytes] = []
        total = 0
        while True:
            buf = os.read(fd, max_bytes - total + 1)
            if not buf:
                break
            total += len(buf)
            if total > max_bytes:
                return None
            chunks.append(buf)
        return b"".join(chunks).decode("utf-8", errors="strict")
    except (OSError, UnicodeDecodeError):
        return None
    finally:
        os.close(fd)


def read_bound_resource_base_url(
    resource_file: Path,
    *,
    expected_relay_host: Optional[str] = None,
    expected_relay_origin: Optional[str] = None,
    expected_publication_id: Optional[str] = None,
) -> Optional[str]:
    """Atomically read and validate Ocliv's `--resource-file` binding via single-fd O_NOFOLLOW + fstat (STS-R17-006)."""
    raw = _read_regular_owner_0600_file(resource_file, max_bytes=4096)
    if raw is None:
        return None
    return validate_bound_resource_url(
        raw,
        expected_relay_host=expected_relay_host,
        expected_relay_origin=expected_relay_origin,
        expected_publication_id=expected_publication_id,
    )


def read_scoped_probe_token(probe_env_file: Path, *, now: Optional[float] = None) -> Optional[str]:
    """Read a non-expired, owner-only 0600 readiness probe token via single-fd O_NOFOLLOW + fstat (STS-R17-002, STS-R17-006)."""
    raw = _read_regular_owner_0600_file(probe_env_file, max_bytes=4096)
    if raw is None:
        return None
    token = ""
    expires_at: Optional[float] = None
    for line in raw.splitlines():
        line = line.strip()
        if line.startswith("OCLIV_UPSTREAM_MCP_TOKEN="):
            token = line.split("=", 1)[1].strip()
        elif line.startswith("STRATOSPHERE_PROBE_EXPIRES_AT="):
            try:
                expires_at = float(line.split("=", 1)[1].strip())
            except ValueError:
                return None
    if not token:
        return None
    cur = time.time() if now is None else now
    if expires_at is not None and cur > expires_at:
        return None
    return token


def probe_env_path_for_role(role: str, state_root: Optional[Path] = None) -> Path:
    """Return the canonical 0600 local probe env path for a publication role."""
    root = state_root or Path(os.environ.get("STRATOSPHERE_STATE_DIR") or (Path.home() / ".stratosphere"))
    safe_role = re.sub(r"[^A-Za-z0-9_.-]+", "-", role.strip()) or "unknown"
    return root / "ocliv-probes" / f"{safe_role}.env"


def resolve_restricted_target(
    host_header: str,
    method: str,
    raw_path: str,
    *,
    host_routes: dict[str, tuple[str, str]],
) -> Optional[tuple[str, str, str]]:
    """Return (role, upstream_base_url, validated_host) if hostname + route are strictly allowlisted."""
    if _has_traversal(raw_path):
        return None
    norm_host = _normalize_host(host_header)
    if not norm_host or norm_host not in host_routes:
        return None
    role, upstream_base = host_routes[norm_host]
    m = method.upper()
    if role == "stratosphere":
        allowlist = _STRATOSPHERE_ALLOWLIST
    elif role == "poke":
        allowlist = _POKE_ONLY_ALLOWLIST
    else:
        allowlist = _DOTS_BRIDGE_ALLOWLIST
    for methods, pat in allowlist:
        if m in methods and pat.match(raw_path):
            return role, upstream_base.rstrip("/"), norm_host
    return None


def _default_host_routes() -> dict[str, tuple[str, str]]:
    routes: dict[str, tuple[str, str]] = {}
    strato_url = os.environ.get("STRATOSPHERE_UPSTREAM_URL", "http://127.0.0.1:8799").rstrip("/")
    strato_host = _host_from_env_or_url(
        os.environ.get("STRATOSPHERE_INGRESS_HOST") or os.environ.get("STRATOSPHERE_PUBLIC_BASE_URL")
    )
    if strato_host:
        routes[strato_host] = ("stratosphere", strato_url)
    poke_host = _host_from_env_or_url(
        os.environ.get("STRATOSPHERE_POKE_CALLBACK_HOST") or os.environ.get("STRATOSPHERE_POKE_CALLBACK_BASE_URL")
    )
    if poke_host and poke_host not in routes:
        routes[poke_host] = ("poke", strato_url)

    routes.setdefault("127.0.0.1", ("stratosphere", strato_url))
    routes.setdefault("localhost", ("stratosphere", strato_url))

    dots_env = [
        ("dot-personal", "STRATOSPHERE_DOT_PERSONAL_HOST", "STRATOSPHERE_DOT_PERSONAL_URL", "http://127.0.0.1:8771"),
        ("dot-business-1", "STRATOSPHERE_DOT_BUSINESS_1_HOST", "STRATOSPHERE_DOT_BUSINESS_1_URL", "http://127.0.0.1:8772"),
        ("dot-business-2", "STRATOSPHERE_DOT_BUSINESS_2_HOST", "STRATOSPHERE_DOT_BUSINESS_2_URL", "http://127.0.0.1:8773"),
    ]
    for role, host_var, url_var, default_url in dots_env:
        h = _host_from_env_or_url(os.environ.get(host_var))
        if h:
            routes[h] = (role, os.environ.get(url_var, default_url).rstrip("/"))
    return routes


def create_restricted_ingress_app(
    *,
    host_routes: Optional[dict[str, tuple[str, str]]] = None,
    http_transport_factory: Optional[Callable[[str], httpx.AsyncBaseTransport]] = None,
    max_request_bytes: int = MAX_INGRESS_REQUEST_BYTES,
) -> Starlette:
    routes_map: dict[str, tuple[str, str]] = {}
    raw_routes = host_routes if host_routes is not None else _default_host_routes()
    for h, target in raw_routes.items():
        nh = _normalize_host(h)
        if nh:
            routes_map[nh] = target

    async def proxy_handler(request: Request) -> Response:
        raw_path = request.url.path
        host_hdr = request.headers.get("host", "")
        resolved = resolve_restricted_target(host_hdr, request.method, raw_path, host_routes=routes_map)
        if resolved is None:
            return JSONResponse(
                {"error": "route_or_host_not_allowed_on_public_ingress", "path": raw_path},
                status_code=403,
            )

        _role, base_url, validated_host = resolved

        cl_hdr = request.headers.get("content-length")
        if cl_hdr is not None:
            try:
                declared = int(cl_hdr)
            except ValueError:
                return JSONResponse({"error": "invalid_content_length"}, status_code=400)
            if declared < 0 or declared > max_request_bytes:
                return JSONResponse({"error": "request_body_too_large"}, status_code=413)

        body = bytearray()
        async for chunk in request.stream():
            body.extend(chunk)
            if len(body) > max_request_bytes:
                return JSONResponse({"error": "request_body_too_large"}, status_code=413)

        query = request.url.query
        fwd_url = f"{raw_path}?{query}" if query else raw_path
        fwd_headers: list[tuple[str, str]] = [
            (k, v) for k, v in request.headers.items() if k.lower() not in _REQUEST_HOP_BY_HOP
        ]
        fwd_headers = [(k, v) for k, v in fwd_headers if k.lower() != "host"]
        fwd_headers.append(("host", validated_host))
        fwd_headers.append(("accept-encoding", "identity"))

        client_kwargs: dict[str, Any] = {
            "base_url": base_url,
            "timeout": 30.0,
            "follow_redirects": False,
            "trust_env": False,
        }
        if http_transport_factory is not None:
            client_kwargs["transport"] = http_transport_factory(base_url)

        client = httpx.AsyncClient(**client_kwargs)
        try:
            req = client.build_request(
                request.method,
                fwd_url,
                headers=fwd_headers,
                content=bytes(body),
            )
            upstream_resp = await client.send(req, stream=True)
        except httpx.HTTPError:
            await client.aclose()
            return JSONResponse({"error": "upstream_unreachable"}, status_code=502)

        raw_resp_headers: list[tuple[str, str]] = [
            (k, v)
            for k, v in upstream_resp.headers.multi_items()
            if k.lower() not in _RESPONSE_STRIP_HEADERS
        ]

        async def _stream_body():
            try:
                async for chunk in upstream_resp.aiter_bytes():
                    yield chunk
            finally:
                await upstream_resp.aclose()
                await client.aclose()

        streaming = StreamingResponse(
            _stream_body(),
            status_code=upstream_resp.status_code,
        )
        for k, v in raw_resp_headers:
            streaming.headers.append(k, v)
        return streaming

    return Starlette(
        routes=[
            Route("/{path:path}", proxy_handler, methods=["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"]),
            Route("/", proxy_handler, methods=["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"]),
        ]
    )


def create_publication_ingress_app(
    upstream_base_url: str,
    *,
    upstream_host_header: Optional[str] = None,
    max_request_bytes: int = MAX_INGRESS_REQUEST_BYTES,
    http_transport_factory: Optional[Callable[[str], Optional[httpx.AsyncBaseTransport]]] = None,
    role: Optional[str] = None,
    state_root: Optional[Path] = None,
    resource_file: Optional[Path] = None,
    expected_relay_host: Optional[str] = None,
    expected_relay_origin: Optional[str] = None,
) -> Starlette:
    """Dedicated loopback ingress listener for one Ocliv `upstream-oauth` Dots publication.

    - Exposes ONLY exact Ocliv upstream-oauth MCP/OAuth/discovery routes and denies all
      private application APIs (/api/*, /health, /v1/accounts, etc.) with HTTP 403.
    - Never fabricates synthetic `tools/list` responses (STS-R16-002): every `/mcp` and OAuth
      request is forwarded to the real upstream Dots Bridge, and when a `resource_file` is
      configured but not yet bound (or invalidated), fails closed with Ocliv's exact pre-handoff
      `503 resource not configured` signal (`UnboundHandoff`) (STS-R17-004).
    - Dynamically derives the forwarded `Host` header from `resource_file` as soon as Ocliv writes it.
    """
    base_url = upstream_base_url.rstrip("/")

    async def pub_handler(request: Request) -> Response:
        raw_path = request.url.path
        if _has_traversal(raw_path):
            return JSONResponse({"error": "route_not_allowed_on_publication_ingress", "path": raw_path}, status_code=403)
        method = request.method.upper()
        allowed = any(method in methods and pat.match(raw_path) for methods, pat in _UPSTREAM_OAUTH_PUBLICATION_ALLOWLIST)
        if not allowed:
            return JSONResponse({"error": "route_not_allowed_on_publication_ingress", "path": raw_path}, status_code=403)

        # STS-R16-001, STS-R17-004, STS-R17-005: When resource_file mode is active, require a
        # valid descriptor-checked binding matching the expected relay origin; fail closed with 503 otherwise.
        bound_host: Optional[str] = None
        if resource_file is not None:
            bound_base = read_bound_resource_base_url(
                resource_file,
                expected_relay_host=expected_relay_host,
                expected_relay_origin=expected_relay_origin,
            )
            if bound_base is None:
                return PlainTextResponse(UNBOUND_HANDOFF_BODY, status_code=503)
            bound_host = _normalize_host(urlsplit(bound_base).netloc)

        cl_hdr = request.headers.get("content-length")
        if cl_hdr is not None:
            try:
                declared = int(cl_hdr)
            except ValueError:
                return JSONResponse({"error": "invalid_content_length"}, status_code=400)
            if declared < 0 or declared > max_request_bytes:
                return JSONResponse({"error": "request_body_too_large"}, status_code=413)

        body = bytearray()
        async for chunk in request.stream():
            body.extend(chunk)
            if len(body) > max_request_bytes:
                return JSONResponse({"error": "request_body_too_large"}, status_code=413)

        query = request.url.query
        fwd_url = f"{raw_path}?{query}" if query else raw_path
        fwd_headers: list[tuple[str, str]] = [
            (k, v) for k, v in request.headers.items() if k.lower() not in _REQUEST_HOP_BY_HOP
        ]
        eff_host = bound_host or upstream_host_header or _normalize_host(request.headers.get("host", "")) or "127.0.0.1"
        fwd_headers = [(k, v) for k, v in fwd_headers if k.lower() != "host"]
        fwd_headers.append(("host", eff_host))
        fwd_headers.append(("accept-encoding", "identity"))

        client_kwargs: dict[str, Any] = {
            "base_url": base_url,
            "timeout": 30.0,
            "follow_redirects": False,
            "trust_env": False,
        }
        if http_transport_factory is not None:
            client_kwargs["transport"] = http_transport_factory(base_url)

        client = httpx.AsyncClient(**client_kwargs)
        try:
            req = client.build_request(request.method, fwd_url, headers=fwd_headers, content=bytes(body))
            upstream_resp = await client.send(req, stream=True)
        except httpx.HTTPError:
            await client.aclose()
            return JSONResponse({"error": "upstream_unreachable"}, status_code=502)

        raw_resp_headers: list[tuple[str, str]] = [
            (k, v)
            for k, v in upstream_resp.headers.multi_items()
            if k.lower() not in _RESPONSE_STRIP_HEADERS
        ]

        async def _stream_body():
            try:
                async for chunk in upstream_resp.aiter_bytes():
                    yield chunk
            finally:
                await upstream_resp.aclose()
                await client.aclose()

        streaming = StreamingResponse(_stream_body(), status_code=upstream_resp.status_code)
        for k, v in raw_resp_headers:
            streaming.headers.append(k, v)
        return streaming

    return Starlette(
        routes=[
            Route("/{path:path}", pub_handler, methods=["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"]),
            Route("/", pub_handler, methods=["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"]),
        ]
    )


def create_dynamic_spark_publication_app(
    registry,
    credentials,
    account_id: str,
    *,
    resource_file: Path,
    fallback_public_base_url: Optional[str] = None,
    mandatory_resource_file: bool = True,
    expected_relay_host: Optional[str] = None,
    expected_relay_origin: Optional[str] = None,
    probe_token_file: Optional[Path] = None,
) -> Starlette:
    """Unified account-bound Spark ASGI app driven live by Ocliv's `--resource-file` handoff (STS-R16-001, STS-R17-004).

    Distinguishes mandatory resource-file-bound hosting (`mandatory_resource_file=True`, default)
    from legacy static-origin hosting (`mandatory_resource_file=False`):
    - In mandatory resource-file mode, a missing, deleted, or invalid binding file NEVER falls back
      to `fallback_public_base_url`; it fails closed with `503 resource not configured` (`UnboundHandoff`)
      and invalidates any cached inner app.
    - When `resource_file` contains a valid canonical URL matching `expected_relay_origin`, dynamically
      activates the real `create_spark_publication_app` bound strictly to `account_id` and that exact URL.
    """
    from .adapters.gemini_spark import create_spark_publication_app

    cache: dict[str, Any] = {"base_url": None, "app": None}

    def _resolve_active_app() -> Optional[Starlette]:
        bound_base = read_bound_resource_base_url(
            resource_file,
            expected_relay_host=expected_relay_host,
            expected_relay_origin=expected_relay_origin,
        )
        if mandatory_resource_file:
            eff_base = bound_base
        else:
            eff_base = bound_base or (
                validate_bound_resource_url(
                    fallback_public_base_url,
                    expected_relay_host=expected_relay_host,
                    expected_relay_origin=expected_relay_origin,
                )
                if fallback_public_base_url
                else None
            )
        if not eff_base:
            cache["base_url"] = None
            cache["app"] = None
            return None
        if cache["base_url"] != eff_base or cache["app"] is None:
            cache["base_url"] = eff_base
            cache["app"] = create_spark_publication_app(
                registry,
                credentials,
                account_id,
                public_base_url=eff_base,
                probe_token_file=probe_token_file,
            )
        return cache["app"]

    async def dynamic_dispatch(scope, receive, send):
        if scope["type"] != "http":
            return
        active = _resolve_active_app()
        if active is not None:
            await active(scope, receive, send)
            return
        raw_path = scope.get("path", "")
        method = str(scope.get("method", "GET")).upper()
        allowed = (not _has_traversal(raw_path)) and any(
            method in methods and pat.match(raw_path) for methods, pat in _UPSTREAM_OAUTH_PUBLICATION_ALLOWLIST
        )
        if allowed:
            resp = PlainTextResponse(UNBOUND_HANDOFF_BODY, status_code=503)
        else:
            resp = JSONResponse({"detail": "forbidden"}, status_code=403)
        await resp(scope, receive, send)

    # Wrap ASGI callable in Starlette-compatible object
    app_wrapper = Starlette()
    app_wrapper.router = dynamic_dispatch  # type: ignore[assignment]
    return app_wrapper


def create_provisional_spark_bootstrap_app(
    role: str,
    account_id: str,
    *,
    state_root: Optional[Path] = None,
) -> Starlette:
    """Fail-closed pre-handoff Spark bootstrap app emitting Ocliv's exact `UnboundHandoff` 503 signal (STS-R16-001, STS-R16-002)."""

    async def unbound_handoff(_request: Request) -> Response:
        return PlainTextResponse(UNBOUND_HANDOFF_BODY, status_code=503)

    async def deny_all(_request: Request) -> Response:
        return JSONResponse({"detail": "forbidden"}, status_code=403)

    return Starlette(
        routes=[
            Route("/.well-known/oauth-protected-resource/mcp", unbound_handoff, methods=["GET", "HEAD", "OPTIONS"]),
            Route("/.well-known/oauth-protected-resource", unbound_handoff, methods=["GET", "HEAD", "OPTIONS"]),
            Route("/.well-known/oauth-authorization-server", unbound_handoff, methods=["GET", "HEAD", "OPTIONS"]),
            Route("/oauth/{path:path}", unbound_handoff, methods=["GET", "POST", "OPTIONS"]),
            Route("/mcp", unbound_handoff, methods=["POST", "DELETE"]),
            Route("/{path:path}", deny_all, methods=["GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"]),
        ]
    )


def _load_json_dict_strict(path: Path, label: str) -> dict[str, Any]:
    if not path.exists():
        return {}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        raise IngressConfigError(f"Malformed {label} at {path}: {exc}") from exc
    if not isinstance(raw, dict):
        raise IngressConfigError(f"Invalid {label} at {path}: expected JSON object, got {type(raw).__name__}")
    return raw


def build_multi_listener_specs(state_root: Optional[Path] = None) -> list[tuple[int, Starlette, str]]:
    """Build all loopback ingress listeners served by the shared stratosphere-ingress-proxy process.

    - Fails explicitly on malformed `ocliv_publications.json` or `port_reservations.json` (STS-R15-009).
    - Fails explicitly on duplicate port assignments (STS-R15-009).
    - Uses consistent `state_root` for Spark `Registry` and `CredentialStore` (STS-R15-018).
    - Uses unified resource-file-driven Spark listeners (`create_dynamic_spark_publication_app`)
      so bootstrap and final activation share the exact same account-bound listener (STS-R16-001).
    """
    root = state_root or Path(os.environ.get("STRATOSPHERE_STATE_DIR") or (Path.home() / ".stratosphere"))
    pubs = _load_json_dict_strict(root / "ocliv_publications.json", "ocliv_publications.json")
    reservations = _load_json_dict_strict(root / "port_reservations.json", "port_reservations.json")
    provisioning = _load_json_dict_strict(root / "ocliv_provisioning.json", "ocliv_provisioning.json")

    specs: list[tuple[int, Starlette, str]] = [
        (8798, create_restricted_ingress_app(), "shared-hostname-proxy"),
    ]
    seen_ports: dict[int, str] = {8798: "shared-hostname-proxy"}

    def _register_port(port: int, app_obj: Starlette, label: str) -> None:
        if port in seen_ports:
            raise IngressConfigError(
                f"Duplicate ingress listener port {port}: already assigned to '{seen_ports[port]}', conflicting with '{label}'"
            )
        seen_ports[port] = label
        specs.append((port, app_obj, label))

    dot_upstreams = {
        "dot-personal": os.environ.get("STRATOSPHERE_DOT_PERSONAL_UPSTREAM", "http://127.0.0.1:8771"),
        "dot-business-1": os.environ.get("STRATOSPHERE_DOT_BUSINESS_1_UPSTREAM", "http://127.0.0.1:8772"),
        "dot-business-2": os.environ.get("STRATOSPHERE_DOT_BUSINESS_2_UPSTREAM", "http://127.0.0.1:8773"),
    }
    for inst, port in DOTS_UPSTREAM_OAUTH_PROXY_PORTS.items():
        pub_rec = pubs.get(inst)
        if pub_rec is not None and not isinstance(pub_rec, dict):
            raise IngressConfigError(f"Malformed publication entry for '{inst}' in ocliv_publications.json")
        prov_rec = provisioning.get(inst) if isinstance(provisioning.get(inst), dict) else {}
        host_hdr = str((pub_rec or {}).get("hostname") or "").strip() or "127.0.0.1"
        # STS-R17-001: Enable resource-file mode from durable provisioning intent BEFORE file exists!
        rf_str = (
            (prov_rec.get("resource_file") if isinstance(prov_rec, dict) else None)
            or ((pub_rec or {}).get("resource_file") if isinstance(pub_rec, dict) else None)
        )
        rf_path = Path(str(rf_str)) if rf_str else resource_file_path_for_role(inst, root)
        use_rf = rf_path if (rf_str or rf_path.exists()) else None
        exp_origin = (
            (prov_rec.get("expected_relay_origin") if isinstance(prov_rec, dict) else None)
            or ((pub_rec or {}).get("expected_relay_origin") if isinstance(pub_rec, dict) else None)
        )
        _register_port(
            port,
            create_publication_ingress_app(
                dot_upstreams[inst],
                upstream_host_header=host_hdr,
                role=inst,
                state_root=root,
                resource_file=use_rf,
                expected_relay_origin=exp_origin,
            ),
            inst,
        )

    # Validate and build Spark publication listeners (both finalized and reserved bootstrap)
    finalized_spark_roles: set[str] = set()
    spark_entries: list[tuple[str, dict[str, Any]]] = []
    for role, rec in pubs.items():
        if not (role == "spark" or role.startswith("spark:")):
            continue
        if not isinstance(rec, dict):
            raise IngressConfigError(f"Malformed Spark publication record for '{role}'")
        if rec.get("auth_profile") != "upstream-oauth":
            continue
        port_val = rec.get("port")
        if not isinstance(port_val, int) or port_val < 8784 or port_val > 65535:
            raise IngressConfigError(f"Invalid port {port_val!r} for Spark publication '{role}'")
        if not rec.get("account_id") or not rec.get("public_base_url"):
            raise IngressConfigError(f"Incomplete Spark publication record for '{role}': missing account_id or public_base_url")
        spark_entries.append((role, rec))
        finalized_spark_roles.add(role)

    pending_spark_reservations: list[tuple[str, dict[str, Any]]] = []
    for role, rrec in reservations.items():
        if role in finalized_spark_roles:
            continue
        if not (role == "spark" or role.startswith("spark:")):
            continue
        if not isinstance(rrec, dict):
            raise IngressConfigError(f"Malformed port reservation entry for '{role}'")
        rport = rrec.get("port")
        if not isinstance(rport, int) or rport < 8784 or rport > 65535:
            raise IngressConfigError(f"Invalid reserved port {rport!r} for '{role}'")
        pending_spark_reservations.append((role, rrec))

    if spark_entries or pending_spark_reservations:
        from .adapters.gemini_spark import validate_spark_publication_base_url
        from .credentials import CredentialStore
        from .registry import Registry

        reg = Registry(db_path=root / "stratosphere.db")
        creds = CredentialStore(store_dir=root / "secrets")
        for role, rec in spark_entries:
            # Validate persisted URL strictly at inventory build time
            pub_base = validate_spark_publication_base_url(str(rec["public_base_url"]))
            acc_id_s = str(rec["account_id"])
            prov_rec = provisioning.get(role) if isinstance(provisioning.get(role), dict) else {}
            rf_str = rec.get("resource_file") or prov_rec.get("resource_file")
            rf_p = Path(str(rf_str)) if rf_str else resource_file_path_for_role(role, root, account_id=acc_id_s)
            pt_str = rec.get("probe_token_file") or prov_rec.get("probe_token_file")
            pt_p = Path(str(pt_str)) if pt_str else probe_env_path_for_role(role, root)
            exp_origin = rec.get("expected_relay_origin") or prov_rec.get("expected_relay_origin")
            sp_app = create_dynamic_spark_publication_app(
                reg,
                creds,
                acc_id_s,
                resource_file=rf_p,
                fallback_public_base_url=pub_base,
                mandatory_resource_file=bool(rf_str),
                expected_relay_origin=exp_origin,
                probe_token_file=pt_p,
            )
            _register_port(int(rec["port"]), sp_app, role)

        for role, rrec in pending_spark_reservations:
            acc_id = str(rrec.get("account_id") or role)
            prov_rec = provisioning.get(role) if isinstance(provisioning.get(role), dict) else {}
            rf_str = prov_rec.get("resource_file")
            rf_p = Path(str(rf_str)) if rf_str else resource_file_path_for_role(role, root, account_id=acc_id)
            pt_str = prov_rec.get("probe_token_file")
            pt_p = Path(str(pt_str)) if pt_str else probe_env_path_for_role(role, root)
            exp_origin = prov_rec.get("expected_relay_origin")
            sp_app = create_dynamic_spark_publication_app(
                reg,
                creds,
                acc_id,
                resource_file=rf_p,
                fallback_public_base_url=None,
                mandatory_resource_file=True,
                expected_relay_origin=exp_origin,
                probe_token_file=pt_p,
            )
            _register_port(int(rrec["port"]), sp_app, f"{role}:bootstrap")

    return specs


def _write_listeners_health(root: Path, payload: dict[str, Any]) -> None:
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    hp = root / "ingress_listeners_health.json"
    tmp = hp.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, indent=2, sort_keys=True), encoding="utf-8")
    os.chmod(tmp, 0o600)
    os.replace(tmp, hp)


def inspect_ingress_listeners_health(state_root: Optional[Path] = None) -> dict[str, Any]:
    """Read the last persisted per-listener readiness snapshot and verify live loopback TCP reachability."""
    root = state_root or Path(os.environ.get("STRATOSPHERE_STATE_DIR") or (Path.home() / ".stratosphere"))
    hp = root / "ingress_listeners_health.json"
    if not hp.is_file():
        return {"ok": False, "error": "no_listener_health_file", "listeners": []}
    try:
        data = json.loads(hp.read_text(encoding="utf-8"))
    except Exception as exc:
        return {"ok": False, "error": f"malformed_listener_health: {exc}", "listeners": []}
    listeners = data.get("listeners") if isinstance(data, dict) else []
    checked: list[dict[str, Any]] = []
    all_ok = bool(listeners)
    for item in listeners if isinstance(listeners, list) else []:
        port = item.get("port")
        reachable = False
        if isinstance(port, int) and 1 <= port <= 65535:
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=1.0):
                    reachable = True
            except OSError:
                reachable = False
        entry = {**item, "socket_reachable": reachable}
        if not (entry.get("bound") and reachable):
            all_ok = False
        checked.append(entry)
    return {
        "ok": all_ok,
        "pid": data.get("pid"),
        "updated_at": data.get("updated_at"),
        "listeners": checked,
    }


def _bind_loopback_socket(port: int) -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.bind(("127.0.0.1", port))
        sock.listen(128)
        sock.setblocking(False)
        return sock
    except Exception:
        sock.close()
        raise


async def serve_multi_listener_ingress(state_root: Optional[Path] = None) -> None:
    """Run all loopback ingress listeners concurrently with explicit socket binding, readiness evidence, and fail-fast supervision."""
    import uvicorn

    root = state_root or Path(os.environ.get("STRATOSPHERE_STATE_DIR") or (Path.home() / ".stratosphere"))
    specs = build_multi_listener_specs(state_root=root)

    bound_sockets: list[tuple[int, Starlette, str, socket.socket]] = []
    listener_records: list[dict[str, Any]] = []
    try:
        for port, listener_app, label in specs:
            sock = _bind_loopback_socket(port)
            bound_sockets.append((port, listener_app, label, sock))
            listener_records.append(
                {
                    "label": label,
                    "host": "127.0.0.1",
                    "port": port,
                    "bound": True,
                    "started_at": datetime.now(timezone.utc).isoformat(),
                }
            )
    except Exception as exc:
        for _p, _a, _l, s in bound_sockets:
            try:
                s.close()
            except OSError:
                pass
        _write_listeners_health(
            root,
            {
                "ok": False,
                "pid": os.getpid(),
                "error": str(exc),
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "listeners": listener_records,
            },
        )
        raise

    servers: list[tuple[str, int, uvicorn.Server, socket.socket]] = []
    for port, listener_app, label, sock in bound_sockets:
        cfg = uvicorn.Config(listener_app, host="127.0.0.1", port=port, log_level="info")
        srv = uvicorn.Server(cfg)
        srv.install_signal_handlers = lambda: None  # type: ignore[method-assign]
        servers.append((label, port, srv, sock))

    _write_listeners_health(
        root,
        {
            "ok": True,
            "pid": os.getpid(),
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "listeners": listener_records,
        },
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _trigger_shutdown() -> None:
        stop_event.set()
        for _l, _p, srv, _s in servers:
            srv.should_exit = True

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _trigger_shutdown)
        except NotImplementedError:
            pass

    tasks = [
        asyncio.create_task(srv.serve(sockets=[sock]), name=f"ingress-{label}-{port}")
        for label, port, srv, sock in servers
    ]
    try:
        done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        unexpected_err: Optional[BaseException] = None
        for t in done:
            exc = t.exception()
            if exc is not None:
                unexpected_err = exc
            elif not stop_event.is_set():
                unexpected_err = RuntimeError(f"Ingress listener task '{t.get_name()}' exited unexpectedly")
        _trigger_shutdown()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        if unexpected_err is not None:
            raise unexpected_err
    finally:
        for _l, _p, _srv, sock in servers:
            try:
                sock.close()
            except OSError:
                pass
        _write_listeners_health(
            root,
            {
                "ok": False,
                "pid": os.getpid(),
                "stopped": True,
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "listeners": [
                    {**r, "bound": False} for r in listener_records
                ],
            },
        )


app = create_restricted_ingress_app()

if __name__ == "__main__":
    asyncio.run(serve_multi_listener_ingress())
