"""Gemini Spark adapter — OAuth 2.1 (RFC 9728/8414/7591/7636/8707) + browser consent + recoverable MCP polling."""

from __future__ import annotations

import asyncio
import base64
from collections import deque
from datetime import datetime, timezone
import hashlib
import html
import json
import logging
import os
import re
import secrets
import threading
import time
from pathlib import Path
from typing import Any, Callable, Optional
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from starlette.routing import Route

from ..models import (
    AccountIdentity,
    AgentHealth,
    AgentIdentity,
    AuthRequest,
    AuthResult,
    Capability,
    CapabilityManifest,
    NativeOperationRequest,
    NativeOperationResult,
    OperationResult,
    OperationStatus,
    Provider,
    QualificationStatus,
    SendReceipt,
    SendRequest,
    SupportLevel,
    VERIFIED_DISPATCH_STATES,
    VerificationState,
    VerifyResult,
)
from ..cimd import CIMDMetadataResolver, CIMDValidationError, get_default_cimd_resolver, is_valid_cimd_client_id
from ..registry import DuplicateBindingError
from ..security import sanitize_error, validate_oauth_redirect_uri

_spark_ingress_logger = logging.getLogger("uvicorn.error")
from .base import AgentAdapter

DEFAULT_SPARK_SCOPE = "stratosphere:spark"

SPARK_MCP_TOOLS = [
    {
        "name": "poll_stratosphere_tasks",
        "description": (
            "Transactionally lease pending Stratosphere instructions for this Gemini Spark agent. "
            "Returns lease_token for each task; call ack_stratosphere_task after receipt."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "limit": {"type": "integer", "minimum": 1, "maximum": 20, "default": 5},
                "lease_seconds": {"type": "number", "minimum": 0.1, "maximum": 3600, "default": 60},
            },
        },
    },
    {
        "name": "ack_stratosphere_task",
        "description": "Acknowledge receipt of a leased Stratosphere task while the lease is active.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "local_request_id": {"type": "string"},
                "lease_token": {"type": "string"},
            },
            "required": ["local_request_id", "lease_token"],
        },
    },
    {
        "name": "reply_to_stratosphere",
        "description": "Return the completed response for a specific Stratosphere local_request_id.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "local_request_id": {"type": "string", "description": "Exact local_request_id from poll_stratosphere_tasks"},
                "text": {"type": "string", "description": "Complete response text"},
            },
            "required": ["local_request_id", "text"],
        },
    },
    {
        "name": "report_spark_status",
        "description": "Confirm that this Gemini Spark Connected App session is live.",
        "inputSchema": {
            "type": "object",
            "properties": {"spark_session_label": {"type": "string"}},
        },
    },
]


def _spark_fingerprint(agent_id: str, content: str, correlation_id: Optional[str]) -> str:
    canonical = json.dumps(
        {"agent_id": agent_id, "content": content, "correlation_id": correlation_id},
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _pkce_s256(verifier: str) -> str:
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


def _valid_redirect_uri(uri: str) -> bool:
    return validate_oauth_redirect_uri(uri)


class DCRRateLimiter:
    """Thread-safe bounded sliding-window rate limiter for public OAuth DCR."""

    def __init__(
        self,
        *,
        max_requests: int = 20,
        window_seconds: float = 60.0,
        max_buckets: int = 1024,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.max_requests = max(1, int(max_requests))
        self.window_seconds = max(1.0, float(window_seconds))
        self.max_buckets = max(16, int(max_buckets))
        self._clock = clock
        self._lock = threading.Lock()
        self._buckets: dict[str, deque[float]] = {}

    def allow(self, key: str) -> bool:
        now = self._clock()
        cutoff = now - self.window_seconds
        with self._lock:
            dq = self._buckets.get(key)
            if dq is None:
                if len(self._buckets) >= self.max_buckets:
                    # Evict oldest-activity bucket
                    stale_keys = [k for k, v in self._buckets.items() if not v or v[-1] < cutoff]
                    for k in stale_keys:
                        self._buckets.pop(k, None)
                    if len(self._buckets) >= self.max_buckets:
                        oldest_key = min(self._buckets.items(), key=lambda kv: kv[1][-1] if kv[1] else 0.0)[0]
                        self._buckets.pop(oldest_key, None)
                dq = deque()
                self._buckets[key] = dq
            while dq and dq[0] <= cutoff:
                dq.popleft()
            if len(dq) >= self.max_requests:
                return False
            dq.append(now)
            return True

    def reset(self) -> None:
        with self._lock:
            self._buckets.clear()


_DEFAULT_DCR_RATE_LIMITER = DCRRateLimiter()


def validate_spark_publication_base_url(base_url: str) -> str:
    """Validate a Spark public base URL (either origin-only or Ocliv /r/<publication_id> path)."""
    raw = (base_url or "").strip().rstrip("/")
    parsed = urlsplit(raw)
    local_http = parsed.scheme == "http" and parsed.hostname in ("127.0.0.1", "localhost", "::1")
    if (
        not parsed.hostname
        or (parsed.scheme != "https" and not local_http)
        or parsed.query
        or parsed.fragment
        or parsed.username is not None
        or parsed.password is not None
        or any(c.isspace() for c in raw)
    ):
        raise ValueError("Spark public_base_url must be HTTPS (HTTP only on loopback) without query/fragment/userinfo")
    path = parsed.path.rstrip("/")
    if path and not re.fullmatch(r"/r/[A-Za-z0-9_-]{3,80}", path):
        raise ValueError("Spark publication path must be empty or a validated /r/<publication_id> route")
    return raw


def spark_publication_urls(base_url: str) -> dict[str, str]:
    """Derive RFC 8414 / RFC 9728 OAuth & MCP URLs for either a root-hosted or /r/<pub_id> Spark publication."""
    base = validate_spark_publication_base_url(base_url)
    parsed = urlsplit(base)
    origin = f"{parsed.scheme}://{parsed.netloc}"
    path = parsed.path.rstrip("/")
    if path:
        issuer = f"{base}/oauth"
        return {
            "base": base,
            "origin": origin,
            "path": path,
            "issuer": issuer,
            "resource": f"{base}/mcp",
            "authorization_endpoint": f"{issuer}/authorize",
            "token_endpoint": f"{issuer}/token",
            "registration_endpoint": f"{issuer}/register",
            "revocation_endpoint": f"{issuer}/revoke",
            "prm_url": f"{origin}/.well-known/oauth-protected-resource{path}/mcp",
            "as_metadata_url": f"{origin}/.well-known/oauth-authorization-server{path}/oauth",
            "authorize_form_action": f"{path}/oauth/authorize",
        }
    return {
        "base": base,
        "origin": origin,
        "path": "",
        "issuer": base,
        "resource": base,
        "authorization_endpoint": f"{base}/v1/oauth/spark/authorize",
        "token_endpoint": f"{base}/v1/oauth/spark/token",
        "registration_endpoint": f"{base}/v1/oauth/spark/register",
        "revocation_endpoint": f"{base}/v1/oauth/spark/revoke",
        "prm_url": f"{origin}/.well-known/oauth-protected-resource",
        "as_metadata_url": f"{origin}/.well-known/oauth-authorization-server",
        "authorize_form_action": "/v1/oauth/spark/authorize",
    }


def _canonical_public_origin(configured_origin: Optional[str] = None) -> str:
    raw = configured_origin or os.environ.get("STRATOSPHERE_PUBLIC_BASE_URL") or "http://127.0.0.1:8799"
    return raw.strip().rstrip("/")


def _extract_resource_account_id(expected_origin: str, resource: Optional[str]) -> Optional[str]:
    """If resource targets a specific account-scoped Spark MCP URL under expected_origin (preserving port), return account_id."""
    if not resource:
        return None
    norm = resource.strip().rstrip("/")
    prefix = f"{expected_origin.rstrip('/')}/v1/callbacks/spark/"
    suffix = "/mcp"
    if norm.startswith(prefix) and norm.endswith(suffix):
        candidate = norm[len(prefix) : -len(suffix)]
        if candidate and "/" not in candidate:
            return candidate
    return None


def _resource_matches(expected_origin: str, account_id: Optional[str], resource: Optional[str]) -> bool:
    if not resource:
        return True
    norm = resource.strip().rstrip("/")
    base = expected_origin.rstrip("/")
    allowed = {base, f"{base}/mcp"}
    if account_id:
        allowed.add(f"{base}/v1/callbacks/spark/{account_id}/mcp")
    return norm in allowed


def _append_query_params(uri: str, extra: dict[str, str]) -> str:
    parts = urlsplit(uri)
    existing = parse_qsl(parts.query, keep_blank_values=True)
    for k, v in extra.items():
        if v is not None:
            existing.append((k, v))
    return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(existing), parts.fragment))


def spark_oauth_protected_resource_metadata(base_url: str) -> dict[str, Any]:
    urls = spark_publication_urls(_canonical_public_origin(base_url))
    return {
        "resource": urls["resource"],
        "authorization_servers": [urls["issuer"]],
        "bearer_methods_supported": ["header"],
        "scopes_supported": [DEFAULT_SPARK_SCOPE],
    }


def spark_oauth_authorization_server_metadata(
    base_url: str,
    *,
    advertise_registration_endpoint: bool = True,
) -> dict[str, Any]:
    urls = spark_publication_urls(_canonical_public_origin(base_url))
    doc: dict[str, Any] = {
        "issuer": urls["issuer"],
        "authorization_endpoint": urls["authorization_endpoint"],
        "token_endpoint": urls["token_endpoint"],
        "revocation_endpoint": urls["revocation_endpoint"],
        "response_types_supported": ["code"],
        "grant_types_supported": ["authorization_code", "refresh_token"],
        "code_challenge_methods_supported": ["S256"],
        "token_endpoint_auth_methods_supported": ["none", "client_secret_post", "client_secret_basic"],
        "revocation_endpoint_auth_methods_supported": ["none", "client_secret_post", "client_secret_basic"],
        "authorization_response_iss_parameter_supported": True,
        "client_id_metadata_document_supported": True,
        "scopes_supported": [DEFAULT_SPARK_SCOPE],
    }
    if advertise_registration_endpoint:
        doc["registration_endpoint"] = urls["registration_endpoint"]
    return doc


def register_spark_oauth_client(
    registry,
    payload: dict[str, Any],
    *,
    publication_id: str = "default",
    source_key: Optional[str] = None,
    rate_limiter: Optional[DCRRateLimiter] = None,
    max_clients: int = 100,
) -> tuple[int, dict[str, Any]]:
    registry.prune_expired_oauth(time.time())
    pub_key = (publication_id or "default").strip() or "default"
    limiter = rate_limiter if rate_limiter is not None else (_DEFAULT_DCR_RATE_LIMITER if source_key else None)
    if limiter is not None:
        bucket_key = f"{pub_key}:{source_key or 'anonymous'}"
        if not limiter.allow(bucket_key):
            return 429, {"error": "too_many_requests", "error_description": "OAuth client registration rate limit exceeded"}
    redirect_uris = payload.get("redirect_uris")
    if not isinstance(redirect_uris, list) or not redirect_uris or not all(isinstance(u, str) and _valid_redirect_uri(u) for u in redirect_uris):
        return 400, {"error": "invalid_redirect_uri", "error_description": "redirect_uris must be non-empty HTTPS or loopback URIs without fragments or embedded credentials"}
    auth_method = str(payload.get("token_endpoint_auth_method") or "none").strip()
    if auth_method not in ("none", "client_secret_post", "client_secret_basic"):
        return 400, {"error": "invalid_client_metadata", "error_description": f"Unsupported token_endpoint_auth_method: {auth_method}"}
    client_id = f"spark-client-{secrets.token_urlsafe(12)}"
    client_name = str(payload.get("client_name") or "gemini-spark")[:128]
    uris = list(redirect_uris)
    client_secret: Optional[str] = None
    secret_hash: Optional[str] = None
    if auth_method in ("client_secret_post", "client_secret_basic"):
        client_secret = f"spark-cs-{secrets.token_urlsafe(32)}"
        secret_hash = hashlib.sha256(client_secret.encode("utf-8")).hexdigest()
    if not registry.register_oauth_client(
        client_id,
        client_name,
        uris,
        max_clients=max_clients,
        token_endpoint_auth_method=auth_method,
        client_secret_hash=secret_hash,
        publication_id=pub_key,
    ):
        return 429, {"error": "registration_limit_reached", "error_description": "Maximum registered OAuth clients reached for this publication"}
    resp: dict[str, Any] = {
        "client_id": client_id,
        "client_name": client_name,
        "redirect_uris": uris,
        "token_endpoint_auth_method": auth_method,
        "grant_types": ["authorization_code", "refresh_token"],
        "response_types": ["code"],
    }
    if client_secret is not None:
        resp["client_secret"] = client_secret
        resp["client_secret_expires_at"] = 0
    return 201, resp


def revoke_spark_oauth_client(
    registry,
    client_id: str,
    *,
    publication_id: Optional[str] = None,
) -> bool:
    """Explicitly revoke a registered OAuth client and invalidate all of its tokens and codes."""
    return registry.revoke_oauth_client(client_id, time.time(), publication_id=publication_id)


def cleanup_abandoned_spark_oauth_clients(
    registry,
    *,
    max_idle_seconds: float = 86400.0,
    publication_id: Optional[str] = None,
) -> int:
    """Administrative cleanup of abandoned OAuth DCR registrations with no active tokens or codes."""
    return registry.cleanup_abandoned_oauth_clients(
        now=time.time(),
        max_idle_seconds=max_idle_seconds,
        publication_id=publication_id,
    )


def render_spark_consent_page(
    registry,
    *,
    public_base_url: str,
    client_id: str,
    redirect_uri: str,
    response_type: str,
    code_challenge: str,
    code_challenge_method: str,
    state: str,
    resource: Optional[str] = None,
    scope: Optional[str] = None,
    locked_account_id: Optional[str] = None,
    form_action: Optional[str] = None,
    cimd_resolver: Optional[CIMDMetadataResolver] = None,
) -> tuple[int, str, Optional[str]]:
    """Validate standard OAuth 2.1 GET /authorize request and render owner consent HTML (STS-R9-001).

    Supports pre-registered / DCR clients AND OAuth Client ID Metadata Documents (CIMD,
    draft-ietf-oauth-client-id-metadata-document).
    Returns (status_code, body_html_or_json, consent_nonce).
    """
    registry.prune_expired_oauth(time.time())
    if response_type != "code":
        return 400, json.dumps({"error": "unsupported_response_type"}), None
    if code_challenge_method != "S256" or not code_challenge:
        return 400, json.dumps({"error": "invalid_request", "error_description": "PKCE S256 code_challenge required"}), None

    client = None
    if is_valid_cimd_client_id(client_id):
        try:
            meta = (cimd_resolver or get_default_cimd_resolver()).resolve(client_id)
        except CIMDValidationError as exc:
            return 400, json.dumps({"error": "invalid_client", "error_description": f"CIMD validation failed ({exc.code})"}), None
        client = {
            "client_id": meta.client_id,
            "client_name": meta.client_name,
            "redirect_uris": list(meta.redirect_uris),
            "token_endpoint_auth_method": meta.token_endpoint_auth_method,
        }
    else:
        client = registry.get_oauth_client(client_id)
        if client is not None and locked_account_id:
            pub = client.get("publication_id") or "default"
            if pub not in ("default", locked_account_id):
                client = None

    if not client or not _valid_redirect_uri(redirect_uri) or redirect_uri not in client.get("redirect_uris", []):
        return 400, json.dumps({"error": "invalid_client", "error_description": "Unknown client_id or unregistered redirect_uri"}), None

    origin = _canonical_public_origin(public_base_url)
    eff_scope = (scope or DEFAULT_SPARK_SCOPE).strip() or DEFAULT_SPARK_SCOPE
    if DEFAULT_SPARK_SCOPE not in eff_scope.split():
        return 400, json.dumps({"error": "invalid_scope", "error_description": f"Scope must include {DEFAULT_SPARK_SCOPE}"}), None

    accounts = registry.list_accounts(Provider.GEMINI_SPARK)
    if not accounts:
        return 400, json.dumps({"error": "invalid_request", "error_description": "No Gemini Spark accounts enrolled in Stratosphere"}), None

    # Validate resource against exact publication base URL (including :8443 or /r/<pub_id>)
    # or a specific enrolled Spark account MCP endpoint under that base URL.
    urls = spark_publication_urls(origin)
    constrained_account = None
    if locked_account_id:
        constrained_account = next((a for a in accounts if a.account_id == locked_account_id), None)
        if constrained_account is None:
            return 404, json.dumps({"error": "invalid_request", "error_description": "Locked Spark account not found"}), None
        if resource and not _resource_matches(origin, locked_account_id, resource):
            return 400, json.dumps({"error": "invalid_target", "error_description": "OAuth resource does not match this Spark publication"}), None
    elif resource:
        norm_r = resource.strip().rstrip("/")
        target_acct_id = _extract_resource_account_id(origin, norm_r)
        if target_acct_id is not None:
            constrained_account = next((a for a in accounts if a.account_id == target_acct_id), None)
            if constrained_account is None:
                return 400, json.dumps({"error": "invalid_target", "error_description": "OAuth resource references an unknown Spark account"}), None
        elif norm_r not in (origin, urls["resource"]):
            return 400, json.dumps({"error": "invalid_target", "error_description": "OAuth resource does not match this Stratosphere server"}), None

    eff_resource = resource.strip().rstrip("/") if resource else urls["resource"]
    nonce = f"nonce-{secrets.token_urlsafe(24)}"
    registry.create_oauth_consent_nonce(
        nonce,
        client_id,
        redirect_uri,
        code_challenge,
        state,
        eff_resource,
        eff_scope,
        time.time() + 300,
    )

    if constrained_account is not None:
        acct_label = f"{constrained_account.alias or constrained_account.account_id} ({constrained_account.account_id})"
        account_field_html = (
            f'<input type="hidden" name="account_id" value="{html.escape(constrained_account.account_id)}" />'
            f"<p>Locked Spark Account: <strong>{html.escape(acct_label)}</strong></p>"
        )
    else:
        options_html = '<option value="">-- Select Spark account --</option>' + "".join(
            f'<option value="{html.escape(a.account_id)}">{html.escape(a.alias or a.account_id)} ({html.escape(a.account_id)})</option>'
            for a in accounts
        )
        account_field_html = f'<label>Spark Account: <select name="account_id" required>{options_html}</select></label><br/>'

    eff_action = form_action or urls["authorize_form_action"]
    page = (
        "<!doctype html><html><head><title>Authorize Gemini Spark — Stratosphere</title></head><body>"
        f"<h1>Authorize {html.escape(client['client_name'])}</h1>"
        f"<p>Resource: <code>{html.escape(eff_resource)}</code> | Scope: <code>{html.escape(eff_scope)}</code></p>"
        f'<form method="POST" action="{html.escape(eff_action)}">'
        f'<input type="hidden" name="consent_nonce" value="{html.escape(nonce)}" />'
        f"{account_field_html}"
        '<label>Owner Approval Code: <input type="password" name="approval_code" required /></label><br/>'
        '<button type="submit" name="decision" value="approve">Approve</button>'
        '<button type="submit" name="decision" value="deny">Deny</button>'
        "</form></body></html>"
    )
    return 200, page, nonce


def submit_spark_consent(
    registry,
    credentials,
    *,
    public_base_url: str,
    consent_nonce: str,
    account_id: str,
    approval_code: str,
    decision: str = "approve",
    locked_account_id: Optional[str] = None,
) -> tuple[int, dict[str, Any]]:
    """Process owner POST consent form, mint single-use OAuth code, and build redirect URI."""
    now = time.time()
    entry = registry.consume_oauth_consent_nonce_atomic(consent_nonce, now)
    if not entry:
        return 400, {"error": "invalid_request", "error_description": "Invalid, expired, or already-used consent session"}

    origin = _canonical_public_origin(public_base_url)
    issuer_url = spark_publication_urls(origin)["issuer"]

    if decision.lower() != "approve":
        loc = _append_query_params(entry["redirect_uri"], {"error": "access_denied", "state": entry["state"], "iss": issuer_url})
        return 302, {"location": loc}

    if not account_id or not account_id.strip():
        return 400, {"error": "invalid_request", "error_description": "Explicit Spark account_id selection is required"}
    if locked_account_id and account_id != locked_account_id:
        return 400, {"error": "invalid_target", "error_description": "This Ocliv publication is locked to a different Spark account"}

    acc = registry.get_account(account_id)
    if not acc or acc.provider != Provider.GEMINI_SPARK or not acc.credential_ref:
        return 404, {"error": "invalid_request", "error_description": "Unknown Spark account_id"}
    acc_cred = credentials.get(acc.credential_ref) or {}

    resource = entry.get("resource") or origin
    locked_acct = _extract_resource_account_id(origin, resource)
    if locked_acct is not None and locked_acct != account_id:
        return 400, {"error": "invalid_target", "error_description": "OAuth resource is locked to a different Spark account"}
    if not _resource_matches(origin, account_id, resource):
        return 400, {"error": "invalid_target", "error_description": "OAuth resource does not match selected Spark account"}

    # STS-R10-002: Transactionally verify and rotate the owner approval code in SQLite
    # so two concurrent consent sessions cannot consume the same approval code.
    next_approval = secrets.token_urlsafe(24)
    consumed = registry.consume_and_rotate_oauth_approval_code_atomic(
        account_id,
        approval_code,
        next_approval,
        fallback_expected_code=acc_cred.get("oauth_approval_code"),
    )
    if not consumed:
        return 403, {"error": "access_denied", "error_description": "Invalid or already-used owner approval code"}
    credentials.put(acc.credential_ref, {**acc_cred, "oauth_approval_code": next_approval})

    code = f"spark-code-{secrets.token_urlsafe(24)}"
    registry.save_oauth_code(
        code,
        entry["client_id"],
        account_id,
        entry["redirect_uri"],
        entry["code_challenge"],
        resource,
        entry.get("scope") or DEFAULT_SPARK_SCOPE,
        now + 300,
    )
    loc = _append_query_params(entry["redirect_uri"], {"code": code, "state": entry["state"], "iss": issuer_url})
    return 302, {"location": loc, "code": code, "state": entry["state"]}


def _extract_basic_client_auth(auth_header: str) -> tuple[Optional[str], Optional[str], bool]:
    """Decode RFC 6749 Section 2.3.1 HTTP Basic client_id:client_secret credentials.

    Returns (client_id, client_secret, is_basic_header).
    If the header starts with 'Basic' but is malformed, returns (None, None, True).
    """
    from urllib.parse import unquote

    raw = (auth_header or "").strip()
    if not raw:
        return None, None, False
    scheme, sep, encoded = raw.partition(" ")
    if scheme.lower() != "basic":
        return None, None, False
    if not sep or not encoded.strip():
        return None, None, True
    try:
        decoded = base64.b64decode(encoded.strip(), validate=True).decode("utf-8")
        cid, colon, csec = decoded.partition(":")
        if not colon or not cid:
            return None, None, True
        return unquote(cid), unquote(csec), True
    except Exception:
        return None, None, True


def _resolve_oauth_client_auth(
    form: dict[str, str],
    authorization_header: Optional[str] = None,
) -> tuple[Optional[str], Optional[str], str, Optional[tuple[int, dict[str, Any]]]]:
    """Resolve OAuth client credentials from HTTP Basic OR request body, rejecting conflicts."""
    b_cid, b_csec, has_basic = _extract_basic_client_auth(authorization_header or "")
    body_cid = (form.get("client_id") or "").strip() or None
    body_has_secret = "client_secret" in form and (form.get("client_secret") or "") != ""
    body_csec = form.get("client_secret") if body_has_secret else None

    if has_basic:
        if not b_cid or b_csec is None:
            return None, None, "invalid", (401, {"error": "invalid_client", "error_description": "Malformed HTTP Basic client credentials"})
        if body_has_secret:
            return None, None, "invalid", (400, {"error": "invalid_request", "error_description": "Multiple client authentication methods provided"})
        if body_cid and body_cid != b_cid:
            return None, None, "invalid", (400, {"error": "invalid_request", "error_description": "Conflicting client_id between HTTP Basic and request body"})
        return b_cid, b_csec, "client_secret_basic", None

    if body_has_secret:
        return body_cid, body_csec, "client_secret_post", None
    return body_cid, None, "none", None


def _verify_oauth_client_authentication(
    registry,
    client_id: Optional[str],
    client_secret: Optional[str],
    auth_method_used: str,
    *,
    expected_account_id: Optional[str] = None,
) -> Optional[tuple[int, dict[str, Any]]]:
    """Strictly verify OAuth client identity and authentication method."""
    if not client_id:
        return 400, {"error": "invalid_request", "error_description": "client_id is required"}

    if is_valid_cimd_client_id(client_id):
        if auth_method_used != "none" or client_secret is not None:
            return 401, {"error": "invalid_client", "error_description": "Public CIMD clients must use token_endpoint_auth_method=none"}
        return None

    cli = registry.get_oauth_client(client_id)
    if not cli:
        return 401, {"error": "invalid_client", "error_description": "Unknown or revoked OAuth client"}
    if expected_account_id:
        pub = cli.get("publication_id") or "default"
        if pub not in ("default", expected_account_id):
            return 401, {"error": "invalid_client", "error_description": "OAuth client is not registered for this publication"}

    expected_hash = cli.get("client_secret_hash")
    registered_method = (cli.get("token_endpoint_auth_method") or "none").strip()
    if expected_hash or registered_method in ("client_secret_basic", "client_secret_post"):
        if not expected_hash or not client_secret:
            return 401, {"error": "invalid_client", "error_description": "Missing client_secret for confidential OAuth client"}
        actual_hash = hashlib.sha256(client_secret.encode("utf-8")).hexdigest()
        if not secrets.compare_digest(actual_hash.encode("utf-8"), str(expected_hash).encode("utf-8")):
            return 401, {"error": "invalid_client", "error_description": "Invalid client_secret"}
        return None

    if auth_method_used != "none" or client_secret is not None:
        return 401, {"error": "invalid_client", "error_description": "Public OAuth client must not present client_secret authentication"}
    return None


def exchange_spark_oauth_token(
    registry,
    form: dict[str, str],
    *,
    public_base_url: str,
    expected_account_id: Optional[str] = None,
    expected_resource: Optional[str] = None,
    authorization_header: Optional[str] = None,
) -> tuple[int, dict[str, Any]]:
    """Atomically exchange PKCE auth code or rotate refresh_token in SQLite (STS-R9-002, STS-R15-005).

    Enforces mandatory client_id binding and client authentication on both authorization_code
    and refresh_token grants. Cross-publication attempts are rejected atomically WITHOUT
    consuming or rotating the legitimate account's authorization code or refresh token.
    """
    now = time.time()
    grant_type = form.get("grant_type")
    if grant_type not in ("authorization_code", "refresh_token"):
        return 400, {"error": "unsupported_grant_type"}

    client_id, client_secret, auth_method_used, resolve_err = _resolve_oauth_client_auth(form, authorization_header)
    if resolve_err is not None:
        return resolve_err
    auth_err = _verify_oauth_client_authentication(
        registry,
        client_id,
        client_secret,
        auth_method_used,
        expected_account_id=expected_account_id,
    )
    if auth_err is not None:
        return auth_err
    assert client_id is not None

    if grant_type == "authorization_code":
        code = form.get("code", "")
        redirect_uri = form.get("redirect_uri", "")
        code_verifier = form.get("code_verifier", "")
        req_resource = form.get("resource")

        if expected_resource and req_resource and req_resource.strip().rstrip("/") != expected_resource.strip().rstrip("/"):
            return 400, {"error": "invalid_target", "error_description": "Token resource does not match publication resource"}

        entry = registry.consume_oauth_code_atomic(
            code,
            now,
            expected_account_id=expected_account_id,
            expected_client_id=client_id,
            expected_redirect_uri=redirect_uri,
            expected_resource=expected_resource,
            require_active_account=True,
        )
        if not entry:
            return 400, {"error": "invalid_grant", "error_description": "Invalid, expired, mismatched, or already-consumed authorization code"}
        if not code_verifier or not secrets.compare_digest(_pkce_s256(code_verifier).encode(), entry["code_challenge"].encode()):
            return 400, {"error": "invalid_grant", "error_description": "PKCE code_verifier mismatch"}
        if req_resource and entry.get("resource") and req_resource.strip().rstrip("/") != entry["resource"]:
            return 400, {"error": "invalid_target", "error_description": "Token resource does not match authorized resource"}

        access_tok = f"spark-at-{secrets.token_urlsafe(32)}"
        refresh_tok = f"spark-rt-{secrets.token_urlsafe(32)}"
        registry.issue_oauth_tokens(
            access_tok,
            refresh_tok,
            entry["account_id"],
            client_id,
            entry.get("resource") or expected_resource or _canonical_public_origin(public_base_url),
            entry.get("scope") or DEFAULT_SPARK_SCOPE,
            now + 3600,
            now + 86400 * 30,
        )
        return 200, {
            "access_token": access_tok,
            "token_type": "Bearer",
            "expires_in": 3600,
            "refresh_token": refresh_tok,
            "scope": entry.get("scope") or DEFAULT_SPARK_SCOPE,
        }

    rt = form.get("refresh_token", "")
    req_resource = form.get("resource")
    req_scope = form.get("scope")
    new_at = f"spark-at-{secrets.token_urlsafe(32)}"
    new_rt = f"spark-rt-{secrets.token_urlsafe(32)}"
    status_code_key, old = registry.rotate_oauth_refresh_token_atomic(
        rt,
        client_id,
        new_at,
        new_rt,
        now,
        now + 3600,
        now + 86400 * 30,
        requested_resource=req_resource,
        requested_scope=req_scope,
        expected_account_id=expected_account_id,
        expected_resource=expected_resource,
        require_active_account=True,
    )
    if status_code_key == "invalid_target":
        return 400, {"error": "invalid_target", "error_description": "Refresh resource does not match granted resource"}
    if status_code_key == "invalid_scope":
        return 400, {"error": "invalid_scope", "error_description": "Requested refresh scope exceeds granted scope"}
    if status_code_key != "ok" or not old:
        return 400, {"error": "invalid_grant", "error_description": "Invalid, expired, mismatched, or already-rotated refresh_token"}
    return 200, {
        "access_token": new_at,
        "token_type": "Bearer",
        "expires_in": 3600,
        "refresh_token": new_rt,
        "scope": old.get("scope") or DEFAULT_SPARK_SCOPE,
    }


def _is_authorized_spark_bearer(
    registry,
    acc_cred: dict[str, Any],
    account_id: str,
    bearer_token: str,
    *,
    public_base_url: str,
) -> bool:
    if not bearer_token:
        return False
    tok = registry.get_active_oauth_access_token(bearer_token, time.time())
    if tok is not None:
        if tok["account_id"] != account_id:
            return False
        if DEFAULT_SPARK_SCOPE not in (tok.get("scope") or "").split():
            return False
        if not _resource_matches(_canonical_public_origin(public_base_url), account_id, tok.get("resource")):
            return False
        return True
    cb_tok = acc_cred.get("callback_token")
    if isinstance(cb_tok, str) and cb_tok and secrets.compare_digest(bearer_token.encode(), cb_tok.encode()):
        return True
    return False


def handle_spark_mcp_jsonrpc(
    registry,
    credentials,
    account_id: str,
    bearer_token: str,
    payload: dict[str, Any],
    *,
    public_base_url: Optional[str] = None,
    probe_token_file: Optional[Path] = None,
) -> tuple[int, Optional[dict[str, Any]]]:
    """Handle StreamableHTTP JSON-RPC 2.0 MCP calls from a connected Gemini Spark Custom App.

    Supports narrowly scoped readiness-probe authorization via `probe_token_file` (STS-R17-002):
    - Executes real `initialize`, `notifications/initialized`, and `tools/list` on this account's app.
    - Rejects `tools/call` and all other methods with HTTP 403.
    - Missing or invalid bearers always return HTTP 401.
    """
    from ..ingress_proxy import read_scoped_probe_token

    acc = registry.get_account(account_id)
    if not acc or acc.provider != Provider.GEMINI_SPARK or not acc.credential_ref:
        return 404, {"jsonrpc": "2.0", "id": payload.get("id"), "error": {"code": -32004, "message": "unknown account"}}
    if acc.verification_status == VerificationState.REVOKED.value:
        return 401, {"jsonrpc": "2.0", "id": payload.get("id"), "error": {"code": -32001, "message": "account revoked"}}

    cred = credentials.get(acc.credential_ref)
    if not isinstance(cred, dict) or not cred.get("callback_enabled", False):
        return 403, {"jsonrpc": "2.0", "id": payload.get("id"), "error": {"code": -32003, "message": "connected app disabled"}}

    origin = _canonical_public_origin(public_base_url)
    is_full_auth = _is_authorized_spark_bearer(registry, cred, account_id, bearer_token, public_base_url=origin)
    is_probe_auth = False
    if not is_full_auth and probe_token_file is not None and bearer_token:
        expected_probe = read_scoped_probe_token(probe_token_file)
        if expected_probe and secrets.compare_digest(bearer_token.encode("utf-8"), expected_probe.encode("utf-8")):
            is_probe_auth = True
    if not is_full_auth and not is_probe_auth:
        return 401, {"jsonrpc": "2.0", "id": payload.get("id"), "error": {"code": -32001, "message": "unauthorized"}}

    req_id = payload.get("id")
    method = payload.get("method")
    params = payload.get("params") or {}

    if is_probe_auth and method not in ("initialize", "notifications/initialized", "tools/list"):
        return 403, {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32003, "message": "probe_token_scope_restricted: only initialize and tools/list are permitted"},
        }

    if method == "initialize":
        return 200, {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": params.get("protocolVersion") or "2024-11-05",
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": "stratosphere-spark-app", "version": "0.1.0"},
                "instructions": "Call poll_stratosphere_tasks, ack_stratosphere_task, and reply_to_stratosphere.",
            },
        }
    if method == "notifications/initialized":
        return 204, None
    if method == "ping":
        return 200, {"jsonrpc": "2.0", "id": req_id, "result": {}}
    if method == "tools/list":
        return 200, {"jsonrpc": "2.0", "id": req_id, "result": {"tools": SPARK_MCP_TOOLS}}

    if method == "tools/call":
        tool_name = params.get("name")
        args = params.get("arguments") or {}

        if tool_name == "report_spark_status":
            now = datetime.now(timezone.utc)
            label = args.get("spark_session_label")
            ev = {
                "connected_app_heartbeat_at": now.isoformat(),
                "spark_session_label": label,
                "spark_session_label_self_reported": True,
                "google_identity_verified": False,
            }
            if acc.verification_status not in VERIFIED_DISPATCH_STATES:
                registry.update_account_verification(account_id, VerificationState.SUBSCRIPTION_VERIFIED.value, verified_at=now, evidence=ev)
            else:
                registry.update_account_verification(account_id, acc.verification_status, verified_at=now, evidence=ev)
            return 200, {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"content": [{"type": "text", "text": json.dumps({"status": "connected", "account_id": account_id})}]},
            }

        if tool_name == "poll_stratosphere_tasks":
            limit = int(args.get("limit", 5))
            lease_seconds = float(args.get("lease_seconds", 60.0))
            tasks = registry.claim_spark_tasks_atomic(account_id, limit=limit, lease_seconds=lease_seconds)
            return 200, {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"content": [{"type": "text", "text": json.dumps({"tasks": tasks})}]},
            }

        if tool_name == "ack_stratosphere_task":
            local_rid = args.get("local_request_id")
            lease_token = args.get("lease_token")
            attempt_id = args.get("attempt_id")
            if not isinstance(local_rid, str) or not isinstance(lease_token, str):
                return 200, {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": "local_request_id and lease_token are required"}], "isError": True},
                }
            if attempt_id is not None and (not isinstance(attempt_id, str) or not attempt_id.strip()):
                return 200, {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": "attempt_id must be a non-empty string when provided"}], "isError": True},
                }
            acked = registry.ack_spark_task_atomic(
                account_id,
                local_rid.strip(),
                lease_token.strip(),
                attempt_id=attempt_id.strip() if isinstance(attempt_id, str) else None,
            )
            if not acked:
                return 200, {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": "invalid_or_expired_lease"}], "isError": True},
                }
            return 200, {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"content": [{"type": "text", "text": json.dumps({"acknowledged": True, "local_request_id": local_rid.strip()})}]},
            }

        if tool_name == "reply_to_stratosphere":
            local_rid = args.get("local_request_id")
            text = args.get("text")
            attempt_id = args.get("attempt_id")
            if not isinstance(local_rid, str) or not local_rid.strip() or not isinstance(text, str) or not text.strip():
                return 200, {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": "local_request_id and non-empty text are required"}], "isError": True},
                }
            local_rid = local_rid.strip()
            op = registry.get_operation(local_rid)
            if not op or op["account_id"] != account_id:
                return 200, {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": "unknown or unauthorized local_request_id"}], "isError": True},
                }
            # Require delivery provenance (task must have been leased/delivered to Spark) (STS-R9-006)
            if op["status"] == OperationStatus.QUEUED_BY_BRIDGE.value:
                return 200, {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": "task_not_delivered: task must be polled before replying"}], "isError": True},
                }
            # STS-R10-003: Bind responses to delivery attempt so delayed responses from
            # prior attempts cannot complete subsequent authorized retries.
            current_attempt = op.get("attempt_id")
            has_prior_attempts = bool(op.get("prior_attempts_json"))
            if attempt_id is not None:
                if not isinstance(attempt_id, str) or not current_attempt or attempt_id.strip() != current_attempt:
                    return 200, {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {"content": [{"type": "text", "text": f"stale_attempt_id: expected current delivery attempt for {local_rid}"}], "isError": True},
                    }
            elif has_prior_attempts:
                return 200, {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": f"attempt_id_required_after_retry: provide current attempt_id for {local_rid}"}], "isError": True},
                }
            outcome = registry.complete_operation_response_detailed(
                local_rid,
                account_id,
                text,
                expected_statuses=(OperationStatus.DELIVERY_OBSERVED.value,),
            )
            if outcome == "completed":
                return 200, {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": f"Recorded Spark reply for {local_rid}."}]},
                }
            if outcome == "idempotent_retry":
                return 200, {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": f"Already recorded Spark reply for {local_rid} (idempotent retry)."}]},
                }
            return 200, {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"content": [{"type": "text", "text": f"duplicate_or_conflicting_reply: {local_rid}"}], "isError": True},
            }

        return 200, {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {"content": [{"type": "text", "text": f"Unknown tool: {tool_name}"}], "isError": True},
        }

    if req_id is None:
        return 204, None
    return 200, {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Method not found: {method}"}}


def create_spark_mcp_app(registry, credentials, *, public_base_url: str = "http://127.0.0.1:8799") -> Starlette:
    """Standalone ASGI StreamableHTTP MCP + OAuth 2.1 app with browser consent for Gemini Spark."""
    origin = _canonical_public_origin(public_base_url)

    async def well_known_pr(_request: Request):
        return JSONResponse(spark_oauth_protected_resource_metadata(origin))

    async def well_known_as(_request: Request):
        return JSONResponse(spark_oauth_authorization_server_metadata(origin))

    async def oauth_register(request: Request):
        try:
            body = await request.json()
        except Exception:
            return JSONResponse({"error": "invalid_request"}, status_code=400)
        source_ip = request.client.host if request.client else "unknown"
        st, resp = register_spark_oauth_client(
            registry,
            body if isinstance(body, dict) else {},
            publication_id="default",
            source_key=source_ip,
        )
        return JSONResponse(resp, status_code=st)

    async def oauth_authorize_get(request: Request):
        q = dict(request.query_params)
        st, body, _nonce = render_spark_consent_page(
            registry,
            public_base_url=origin,
            client_id=q.get("client_id", ""),
            redirect_uri=q.get("redirect_uri", ""),
            response_type=q.get("response_type", ""),
            code_challenge=q.get("code_challenge", ""),
            code_challenge_method=q.get("code_challenge_method", ""),
            state=q.get("state", ""),
            resource=q.get("resource"),
            scope=q.get("scope"),
        )
        if st == 200:
            return HTMLResponse(body, status_code=200)
        return JSONResponse(json.loads(body), status_code=st)

    async def oauth_authorize_post(request: Request):
        raw_form = await request.form()
        form = {k: str(v) for k, v in raw_form.items()}
        st, resp = submit_spark_consent(
            registry,
            credentials,
            public_base_url=origin,
            consent_nonce=form.get("consent_nonce", ""),
            account_id=form.get("account_id", ""),
            approval_code=form.get("approval_code", ""),
            decision=form.get("decision", "approve"),
        )
        if st == 302:
            return RedirectResponse(url=resp["location"], status_code=302)
        return JSONResponse(resp, status_code=st)

    async def oauth_token(request: Request):
        ct = request.headers.get("content-type", "")
        if "application/json" in ct:
            data = await request.json()
            form = {k: str(v) for k, v in (data.items() if isinstance(data, dict) else [])}
        else:
            raw_form = await request.form()
            form = {k: str(v) for k, v in raw_form.items()}
        st, resp = exchange_spark_oauth_token(
            registry,
            form,
            public_base_url=origin,
            authorization_header=request.headers.get("authorization"),
        )
        return JSONResponse(resp, status_code=st)

    async def oauth_revoke(request: Request):
        ct = request.headers.get("content-type", "")
        if "application/json" in ct:
            data = await request.json()
            tok = str(data.get("token", "")) if isinstance(data, dict) else ""
        else:
            raw_form = await request.form()
            tok = str(raw_form.get("token", ""))
        registry.revoke_oauth_token(tok, time.time())
        return JSONResponse({"revoked": True}, status_code=200)

    async def mcp_endpoint(request: Request):
        account_id = request.path_params["account_id"]
        auth = request.headers.get("authorization", "")
        scheme, _, token = auth.partition(" ")
        bearer = token.strip() if scheme.lower() == "bearer" else ""
        try:
            body = await request.json()
        except Exception:
            return JSONResponse({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}}, status_code=400)
        if not isinstance(body, dict):
            return JSONResponse({"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Invalid request"}}, status_code=400)
        status_code, resp = handle_spark_mcp_jsonrpc(registry, credentials, account_id, bearer, body, public_base_url=origin)
        headers = (
            {"WWW-Authenticate": f'Bearer resource_metadata="{origin}/.well-known/oauth-protected-resource"'}
            if status_code == 401
            else None
        )
        if status_code == 204 or resp is None:
            return JSONResponse({}, status_code=204)
        return JSONResponse(resp, status_code=status_code, headers=headers)

    return Starlette(
        routes=[
            Route("/.well-known/oauth-protected-resource", well_known_pr, methods=["GET"]),
            Route("/.well-known/oauth-authorization-server", well_known_as, methods=["GET"]),
            Route("/v1/oauth/spark/register", oauth_register, methods=["POST"]),
            Route("/v1/oauth/spark/authorize", oauth_authorize_get, methods=["GET"]),
            Route("/v1/oauth/spark/authorize", oauth_authorize_post, methods=["POST"]),
            Route("/v1/oauth/spark/token", oauth_token, methods=["POST"]),
            Route("/v1/oauth/spark/revoke", oauth_revoke, methods=["POST"]),
            Route("/v1/callbacks/spark/{account_id}/mcp", mcp_endpoint, methods=["POST"]),
        ]
    )


def create_spark_publication_app(
    registry,
    credentials,
    account_id: str,
    *,
    public_base_url: str,
    role: Optional[str] = None,
    state_root: Optional[Path] = None,
    probe_token: Optional[str] = None,
    probe_token_file: Optional[Path] = None,
    cimd_resolver: Optional[CIMDMetadataResolver] = None,
    dcr_rate_limiter: Optional[DCRRateLimiter] = None,
    dcr_max_clients: int = 100,
) -> Starlette:
    """Dedicated per-publication ASGI app for one Gemini Spark account behind Ocliv `upstream-oauth`.

    All routes (/mcp, /oauth/*, /.well-known/*) are locked strictly to `account_id` and its
    publication-specific issuer/resource URLs (e.g. https://RELAY/r/PUB_ID/oauth and .../mcp).
    Unrelated paths return HTTP 403 fail-closed.
    """
    urls = spark_publication_urls(public_base_url)
    base = urls["base"]
    prm_url = urls["prm_url"]
    expected_resource = urls["resource"]

    def _log_sanitized(request: Request, status_code: int, *, rpc_method: Optional[str] = None) -> None:
        ua = (request.headers.get("user-agent") or "")[:120]
        if ua.startswith("ocliv") or ua.startswith("Go-http-client"):
            return
        _spark_ingress_logger.info(
            "spark_ingress account=%s method=%s path=%s status=%d has_auth=%s rpc=%s ua=%r accept=%r proto=%r",
            account_id,
            request.method.upper(),
            request.url.path,
            status_code,
            bool(request.headers.get("authorization")),
            rpc_method or "-",
            ua,
            (request.headers.get("accept") or "")[:120],
            (request.headers.get("mcp-protocol-version") or "")[:40],
        )

    async def well_known_pr(request: Request):
        _log_sanitized(request, 200)
        return JSONResponse(spark_oauth_protected_resource_metadata(base))

    async def well_known_as(request: Request):
        _log_sanitized(request, 200)
        return JSONResponse(spark_oauth_authorization_server_metadata(base))

    async def oauth_register(request: Request):
        try:
            body = await request.json()
        except Exception:
            _log_sanitized(request, 400)
            return JSONResponse({"error": "invalid_request"}, status_code=400)
        if not isinstance(body, dict):
            _log_sanitized(request, 400)
            return JSONResponse({"error": "invalid_request"}, status_code=400)
        source_ip = request.client.host if request.client else "unknown"
        code, data = register_spark_oauth_client(
            registry,
            body,
            publication_id=account_id,
            source_key=source_ip,
            rate_limiter=dcr_rate_limiter,
            max_clients=dcr_max_clients,
        )
        _log_sanitized(request, code)
        return JSONResponse(data, status_code=code)

    async def oauth_authorize_get(request: Request):
        q = request.query_params
        cid = q.get("client_id", "")
        code, body, _nonce = await asyncio.to_thread(
            render_spark_consent_page,
            registry,
            public_base_url=base,
            client_id=cid,
            redirect_uri=q.get("redirect_uri", ""),
            response_type=q.get("response_type", ""),
            code_challenge=q.get("code_challenge", ""),
            code_challenge_method=q.get("code_challenge_method", ""),
            state=q.get("state", ""),
            resource=q.get("resource"),
            scope=q.get("scope"),
            locked_account_id=account_id,
            form_action=urls["authorize_form_action"],
            cimd_resolver=cimd_resolver,
        )
        _log_sanitized(request, code, rpc_method="cimd_authz" if is_valid_cimd_client_id(cid) else "authz")
        if code != 200:
            return JSONResponse(json.loads(body), status_code=code, headers={"Cache-Control": "no-store"})
        return HTMLResponse(body, status_code=200, headers={"Cache-Control": "no-store"})

    async def oauth_authorize_post(request: Request):
        raw = await request.body()
        form = dict(parse_qsl(raw.decode("utf-8"), keep_blank_values=True))
        code, data = submit_spark_consent(
            registry,
            credentials,
            public_base_url=base,
            consent_nonce=form.get("consent_nonce", ""),
            account_id=form.get("account_id", ""),
            approval_code=form.get("approval_code", ""),
            decision=form.get("decision", "approve"),
            locked_account_id=account_id,
        )
        _log_sanitized(request, code, rpc_method="consent_post")
        if code == 302:
            return RedirectResponse(data["location"], status_code=302)
        return JSONResponse(data, status_code=code, headers={"Cache-Control": "no-store"})

    async def oauth_token(request: Request):
        raw = await request.body()
        form = dict(parse_qsl(raw.decode("utf-8"), keep_blank_values=True))
        code, data = exchange_spark_oauth_token(
            registry,
            form,
            public_base_url=base,
            expected_account_id=account_id,
            expected_resource=expected_resource,
            authorization_header=request.headers.get("authorization"),
        )
        gt = str(form.get("grant_type") or "")[:32]
        _log_sanitized(request, code, rpc_method=f"token:{gt}")
        return JSONResponse(data, status_code=code, headers={"Cache-Control": "no-store", "Pragma": "no-cache"})

    async def oauth_revoke(request: Request):
        raw = await request.body()
        form = dict(parse_qsl(raw.decode("utf-8"), keep_blank_values=True))
        tok = form.get("token", "").strip()
        if tok:
            # STS-R15-005: Resolve ownership across BOTH access and refresh tokens atomically.
            # Cross-publication revocation attempts are silently ignored without revoking another account's token.
            registry.revoke_oauth_token_for_account(
                tok,
                account_id,
                time.time(),
                expected_resource=expected_resource,
            )
        return JSONResponse({"revoked": True}, status_code=200)

    async def mcp_endpoint(request: Request):
        from ..ingress_proxy import read_scoped_probe_token

        raw_body = await request.body()
        auth = request.headers.get("authorization", "")
        scheme, _, token = auth.partition(" ")
        bearer = token.strip() if scheme.lower() == "bearer" else ""

        if request.method.upper() == "OPTIONS":
            return Response(status_code=204)

        if request.method.upper() in ("GET", "HEAD"):
            acc = registry.get_account(account_id)
            acc_cred = (credentials.get(acc.credential_ref) if acc and acc.credential_ref else None) or {}
            if bearer and _is_authorized_spark_bearer(registry, acc_cred, account_id, bearer, public_base_url=base):
                _log_sanitized(request, 405)
                return Response(status_code=405, headers={"Allow": "POST, DELETE"})
            _log_sanitized(request, 401)
            return Response(
                status_code=401,
                headers={"WWW-Authenticate": f'Bearer resource_metadata="{prm_url}"'},
            )

        if request.method.upper() == "DELETE":
            expected_probe = read_scoped_probe_token(probe_token_file) if probe_token_file else None
            if expected_probe and bearer and secrets.compare_digest(bearer.encode("utf-8"), expected_probe.encode("utf-8")):
                _log_sanitized(request, 204)
                return JSONResponse({}, status_code=204)
            _log_sanitized(request, 401)
            return JSONResponse({"error": "unauthorized"}, status_code=401, headers={"WWW-Authenticate": f'Bearer resource_metadata="{prm_url}", scope="{DEFAULT_SPARK_SCOPE}"'})

        try:
            body = json.loads(raw_body.decode("utf-8"))
        except Exception:
            _log_sanitized(request, 400)
            return JSONResponse({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}}, status_code=400)
        if not isinstance(body, dict):
            _log_sanitized(request, 400)
            return JSONResponse({"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Invalid request"}}, status_code=400)
        rpc_method = str(body.get("method") or "")[:64]
        status_code, resp = handle_spark_mcp_jsonrpc(
            registry,
            credentials,
            account_id,
            bearer,
            body,
            public_base_url=base,
            probe_token_file=probe_token_file,
        )
        _log_sanitized(request, status_code, rpc_method=rpc_method)
        if status_code == 401:
            return Response(
                status_code=401,
                headers={"WWW-Authenticate": f'Bearer resource_metadata="{prm_url}"'},
            )
        if status_code == 204 or resp is None:
            return JSONResponse({}, status_code=204)
        return JSONResponse(resp, status_code=status_code)

    async def deny_all(request: Request):
        _log_sanitized(request, 403)
        return JSONResponse({"detail": "forbidden"}, status_code=403)

    return Starlette(
        routes=[
            Route("/.well-known/oauth-protected-resource/mcp", well_known_pr, methods=["GET", "HEAD", "OPTIONS"]),
            Route("/.well-known/oauth-authorization-server", well_known_as, methods=["GET", "HEAD", "OPTIONS"]),
            Route("/oauth/register", oauth_register, methods=["POST", "OPTIONS"]),
            Route("/oauth/authorize", oauth_authorize_get, methods=["GET"]),
            Route("/oauth/authorize", oauth_authorize_post, methods=["POST"]),
            Route("/oauth/token", oauth_token, methods=["POST", "OPTIONS"]),
            Route("/oauth/revoke", oauth_revoke, methods=["POST", "OPTIONS"]),
            Route("/mcp", mcp_endpoint, methods=["GET", "HEAD", "POST", "DELETE", "OPTIONS"]),
            Route("/{path:path}", deny_all, methods=["GET", "POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"]),
        ]
    )


class GeminiSparkAdapter(AgentAdapter):
    provider = "gemini-spark"

    def __init__(self, registry, credentials):
        self.registry = registry
        self.credentials = credentials

    async def discover_accounts(self):
        return self.registry.list_accounts(Provider.GEMINI_SPARK)

    async def authenticate(self, request: AuthRequest) -> AuthResult:
        creds_in = dict(request.credentials or {})
        alias_norm = (request.alias or "").strip()
        app_label = str(creds_in.get("connected_app_label") or alias_norm).strip()
        if not app_label:
            return AuthResult(
                success=False,
                provider=Provider.GEMINI_SPARK,
                error_code="missing_label",
                error="Provide alias or connected_app_label for Gemini Spark Custom Connected App.",
                requires_interaction=True,
            )

        binding_key = (alias_norm or app_label).lower()
        binding_id = f"gemini-spark:{binding_key}"
        if self.registry.get_account_by_binding(binding_id) is not None:
            return AuthResult(
                success=False,
                provider=Provider.GEMINI_SPARK,
                error_code="duplicate_binding",
                error=f"A Gemini Spark account with alias/binding '{binding_key}' already exists.",
            )

        account_id = self.registry.new_id("spark-")
        cred_ref = f"gemini-spark:{account_id}"
        cb_token = creds_in.get("callback_token") or secrets.token_urlsafe(32)
        approval_code = creds_in.get("oauth_approval_code") or secrets.token_urlsafe(24)
        operator_confirmed = bool(creds_in.get("operator_confirmed_account", False))
        self.credentials.put(
            cred_ref,
            {
                "alias": alias_norm or app_label,
                "connected_app_label": app_label,
                "callback_enabled": True,
                "callback_token": cb_token,
                "oauth_approval_code": approval_code,
                "google_identity_verified": False,
                "identity_source": "operator_declared_alias",
                "operator_confirmed_account": operator_confirmed,
                "verification_status": VerificationState.CONFIGURED.value,
            },
        )
        identity = AccountIdentity(
            account_id=account_id,
            provider=Provider.GEMINI_SPARK,
            alias=alias_norm or app_label,
            display_name=alias_norm or app_label,
            credential_ref=cred_ref,
            verification_status=VerificationState.CONFIGURED.value,
            binding_id=binding_id,
        )
        try:
            self.registry.upsert_account(identity)
            self.registry.set_oauth_approval_code(account_id, approval_code)
            self.registry.update_account_verification(
                account_id,
                VerificationState.CONFIGURED.value,
                evidence={
                    "google_identity_verified": False,
                    "identity_source": "operator_declared_alias",
                    "operator_confirmed_account": operator_confirmed,
                },
            )
        except DuplicateBindingError as exc:
            self.credentials.delete(cred_ref)
            return AuthResult(success=False, provider=Provider.GEMINI_SPARK, error_code="duplicate_binding", error=str(exc))

        agent_id = self.registry.new_id("spark-")
        self.registry.upsert_agent(
            AgentIdentity(agent_id=agent_id, provider=Provider.GEMINI_SPARK, account_id=account_id, display_name=alias_norm or app_label)
        )
        return AuthResult(
            success=True,
            account_id=account_id,
            provider=Provider.GEMINI_SPARK,
            identity=identity,
            verified=False,
            requires_interaction=True,
            interaction_hint=(
                f"Add https://<authorized-origin>/v1/callbacks/spark/{account_id}/mcp as a Custom Connected App in Gemini "
                "and approve via the Stratosphere OAuth 2.1 browser consent page."
            ),
        )

    async def verify_account(
        self,
        account_id: str,
        *,
        run_challenge: bool = False,
        challenge_timeout_s: int = 30,
    ) -> VerifyResult:
        acc = self.registry.get_account(account_id)
        if not acc or not acc.credential_ref:
            return VerifyResult(
                account_id=account_id,
                provider=Provider.GEMINI_SPARK,
                verified=False,
                verification_status=VerificationState.REVOKED.value,
                error_code="account_not_found",
                error_message="Account not found",
            )
        ev = self.registry.get_verification_evidence(account_id) or {}
        if not ev.get("connected_app_heartbeat_at"):
            return VerifyResult(
                account_id=account_id,
                provider=Provider.GEMINI_SPARK,
                verified=False,
                verification_status=acc.verification_status,
                binding_id=acc.binding_id,
                error_code="awaiting_spark_connection",
                error_message="Spark Custom Connected App has not reported a live heartbeat yet.",
            )
        if not run_challenge:
            return VerifyResult(
                account_id=account_id,
                provider=Provider.GEMINI_SPARK,
                verified=acc.verification_status in VERIFIED_DISPATCH_STATES,
                verification_status=acc.verification_status,
                binding_id=acc.binding_id,
                details=ev,
            )

        agents = await self.discover_agents(account_id)
        agent_id = agents[0].agent_id
        token = self.registry.new_id("squal-")
        receipt = await self.send(
            SendRequest(
                agent_id=agent_id,
                content=f"Stratosphere qualification ping [{token}]: reply with {token}",
                correlation_id=token,
                wait=True,
                timeout_s=challenge_timeout_s,
                qualification_mode=True,
            )
        )
        got_reply = receipt.status == OperationStatus.RESPONSE_RECEIVED.value and isinstance(receipt.reply, str) and bool(receipt.reply.strip())
        if got_reply and token in receipt.reply:
            ev.update({"challenge_token": token, "challenge_request_id": receipt.local_request_id, "challenge_verified": True})
            self.registry.update_account_verification(
                account_id,
                VerificationState.AGENT_RESPONSE_VERIFIED.value,
                verified_at=datetime.now(timezone.utc),
                evidence=ev,
            )
            return VerifyResult(
                account_id=account_id,
                provider=Provider.GEMINI_SPARK,
                verified=True,
                verification_status=VerificationState.AGENT_RESPONSE_VERIFIED.value,
                binding_id=acc.binding_id,
                challenge_request_id=receipt.local_request_id,
                challenge_reply=receipt.reply,
                details=ev,
            )

        err_code = "challenge_token_mismatch" if got_reply else (receipt.error_code or "challenge_no_reply")
        err_msg = (
            "Spark replied, but response did not contain the expected qualification token"
            if got_reply
            else (receipt.error_message or "Connected App verified, but Spark did not pull and reply within timeout")
        )
        return VerifyResult(
            account_id=account_id,
            provider=Provider.GEMINI_SPARK,
            verified=False,
            verification_status=VerificationState.SUBSCRIPTION_VERIFIED.value,
            binding_id=acc.binding_id,
            challenge_request_id=receipt.local_request_id,
            challenge_reply=receipt.reply if got_reply else None,
            error_code=err_code,
            error_message=err_msg,
            details={**ev, "challenge_token": token, "challenge_verified": False},
        )

    async def discover_agents(self, account_id: str):
        ags = self.registry.list_agents(account_id)
        if not ags:
            aid = self.registry.new_id("spark-")
            ag = AgentIdentity(agent_id=aid, provider=Provider.GEMINI_SPARK, account_id=account_id, display_name="Gemini Spark")
            self.registry.upsert_agent(ag)
            return [ag]
        return ags

    async def capabilities(self, agent_id: str) -> CapabilityManifest:
        ag = self.registry.get_agent(agent_id)
        acc = self.registry.get_account(ag.account_id) if ag else None
        verified = bool(acc and acc.verification_status in VERIFIED_DISPATCH_STATES)
        s = SupportLevel.EMULATED if verified else SupportLevel.UNKNOWN
        q = QualificationStatus.IMPLEMENTED_NOT_LIVE if verified else QualificationStatus.UNVERIFIED
        return CapabilityManifest(
            provider=Provider.GEMINI_SPARK,
            agent_id=agent_id,
            capabilities=[
                Capability(name="outbound_mcp_connectors", support=SupportLevel.NATIVE, qualification=QualificationStatus.DOCUMENTED_BY_PROVIDER, notes="Consumer Gemini Spark supports adding OAuth 2.1 StreamableHTTP Custom Connected Apps."),
                Capability(name="send_message", support=s, qualification=q, notes="Transactionally leased pull-queue via poll_stratosphere_tasks + ack_stratosphere_task."),
                Capability(name="response_retrieval", support=s, qualification=q, notes="Correlated MCP callback via reply_to_stratosphere."),
                Capability(name="instant_inbound_push", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.DOCUMENTED_BY_PROVIDER, notes="Google does not publish an inbound webhook push API for consumer Gemini Spark."),
                Capability(name="conversation_history", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.UNVERIFIED),
                Capability(name="attachments", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.UNVERIFIED),
            ],
        )

    async def health(self, agent_id: str) -> AgentHealth:
        ag = self.registry.get_agent(agent_id)
        if not ag:
            return AgentHealth(agent_id=agent_id, provider=Provider.GEMINI_SPARK, account_id="", connected=False, status="not_found")
        acc = self.registry.get_account(ag.account_id)
        if not acc:
            return AgentHealth(agent_id=agent_id, provider=Provider.GEMINI_SPARK, account_id=ag.account_id, connected=False, status="not_enrolled")
        ev = self.registry.get_verification_evidence(ag.account_id) or {}
        connected = acc.verification_status in VERIFIED_DISPATCH_STATES and bool(ev.get("connected_app_heartbeat_at"))
        return AgentHealth(
            agent_id=agent_id,
            provider=Provider.GEMINI_SPARK,
            account_id=ag.account_id,
            connected=connected,
            status=acc.verification_status,
            last_seen=acc.verified_at,
            details={"callback_path": f"/v1/callbacks/spark/{ag.account_id}/mcp", "oauth_discovery": "/.well-known/oauth-protected-resource", "heartbeat_observed": bool(ev.get("connected_app_heartbeat_at"))},
        )

    async def send(self, request: SendRequest) -> SendReceipt:
        ag = self.registry.get_agent(request.agent_id)
        if not ag:
            raise ValueError(f"unknown agent {request.agent_id}")
        acc = self.registry.get_account(ag.account_id)
        if not acc:
            raise ValueError(f"unknown account {ag.account_id}")

        fp = _spark_fingerprint(request.agent_id, request.content, request.correlation_id)
        existing_op = None
        if request.idempotency_key:
            existing_op = self.registry.get_operation_by_idempotency(ag.account_id, request.idempotency_key)
            if existing_op is not None:
                if existing_op.get("request_fingerprint") and existing_op["request_fingerprint"] != fp:
                    code, msg = sanitize_error("idempotency_conflict", "idempotency_key already used for a different request")
                    return SendReceipt(
                        local_request_id=existing_op["local_request_id"],
                        provider=Provider.GEMINI_SPARK,
                        account_id=ag.account_id,
                        agent_id=request.agent_id,
                        idempotency_key=request.idempotency_key,
                        accepted=False,
                        status=OperationStatus.REJECTED_BEFORE_DISPATCH.value,
                        error_code=code,
                        error_message=msg,
                    )
                if existing_op["status"] in (
                    OperationStatus.QUEUED_BY_BRIDGE.value,
                    OperationStatus.DELIVERY_OBSERVED.value,
                    OperationStatus.RESPONSE_RECEIVED.value,
                ):
                    return SendReceipt(
                        local_request_id=existing_op["local_request_id"],
                        provider=Provider.GEMINI_SPARK,
                        account_id=ag.account_id,
                        agent_id=request.agent_id,
                        idempotency_key=request.idempotency_key,
                        accepted=True,
                        queued=existing_op["status"] == OperationStatus.QUEUED_BY_BRIDGE.value,
                        status=existing_op["status"],
                        reply=existing_op.get("reply_text"),
                    )

        local_id = existing_op["local_request_id"] if existing_op else self.registry.new_id("req-")
        effective_idem = request.idempotency_key or f"{ag.account_id}:{local_id}"
        if existing_op is None:
            self.registry.record_operation(
                local_id,
                Provider.GEMINI_SPARK.value,
                ag.account_id,
                request.agent_id,
                None,
                request.conversation_id,
                OperationStatus.PENDING_DISPATCH.value,
                idempotency_key=effective_idem,
                request_fingerprint=fp,
                correlation_id=request.correlation_id,
                prompt_payload=request.content,
            )

        if request.attachments:
            code, msg = sanitize_error("attachments_unsupported", "Attachments are not supported by Gemini Spark MCP pull queue")
            self.registry.update_operation_status(local_id, OperationStatus.UNSUPPORTED.value, error_code=code, error_message=msg)
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.GEMINI_SPARK,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.UNSUPPORTED.value,
                error_code=code,
                error_message=msg,
            )

        if acc.verification_status not in VERIFIED_DISPATCH_STATES and not request.qualification_mode:
            code, msg = sanitize_error("account_unverified", f"Spark Connected App is in '{acc.verification_status}' state; connect app first.")
            self.registry.update_operation_status(local_id, OperationStatus.REJECTED_BEFORE_DISPATCH.value, error_code=code, error_message=msg)
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.GEMINI_SPARK,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.REJECTED_BEFORE_DISPATCH.value,
                error_code=code,
                error_message=msg,
            )

        self.registry.update_operation_status(
            local_id,
            OperationStatus.QUEUED_BY_BRIDGE.value,
            prompt_payload=request.content,
            delivery_status="queued_for_spark_poll",
            reply_status="pending",
        )
        receipt = SendReceipt(
            local_request_id=local_id,
            provider=Provider.GEMINI_SPARK,
            account_id=ag.account_id,
            agent_id=request.agent_id,
            correlation_id=request.correlation_id,
            idempotency_key=effective_idem,
            accepted=True,
            provider_acknowledged=False,
            queued=True,
            status=OperationStatus.QUEUED_BY_BRIDGE.value,
        )
        if request.wait:
            waited = await self.wait_result(request.agent_id, local_id, timeout_s=request.timeout_s)
            receipt.status = waited.status
            receipt.reply = waited.reply
            receipt.queued = waited.status == OperationStatus.QUEUED_BY_BRIDGE.value
            receipt.observed_activation = waited.status in (
                OperationStatus.DELIVERY_OBSERVED.value,
                OperationStatus.RESPONSE_RECEIVED.value,
            )
            if waited.error_code:
                receipt.error_code = waited.error_code
                receipt.error_message = waited.error_message
        return receipt

    async def get_result(self, agent_id: str, local_request_id: str) -> OperationResult:
        ag = self.registry.get_agent(agent_id)
        if not ag:
            raise ValueError(f"unknown agent {agent_id}")
        op = self.registry.get_operation(local_request_id)
        if not op or op["account_id"] != ag.account_id or op["agent_id"] != agent_id:
            raise PermissionError("unknown or unauthorized operation")
        return OperationResult(
            local_request_id=local_request_id,
            provider=Provider.GEMINI_SPARK,
            account_id=ag.account_id,
            agent_id=agent_id,
            status=op["status"],
            conversation_id=op.get("conversation_id"),
            correlation_id=op.get("correlation_id"),
            delivery_status=op.get("delivery_status"),
            reply_status=op.get("reply_status"),
            reply=op.get("reply_text"),
            correlation_strength="callback_request_id" if op.get("reply_text") else None,
            error_code=op.get("error_code"),
            error_message=op.get("error_message"),
        )

    async def wait_result(
        self,
        agent_id: str,
        local_request_id: str,
        *,
        timeout_s: int = 60,
        poll_interval_s: float = 0.25,
    ) -> OperationResult:
        deadline = time.monotonic() + max(0.05, float(timeout_s))
        terminal = {
            OperationStatus.RESPONSE_RECEIVED.value,
            OperationStatus.DEFINITIVELY_FAILED.value,
            OperationStatus.REJECTED_BEFORE_DISPATCH.value,
            OperationStatus.UNSUPPORTED.value,
            OperationStatus.ABANDONED_LOCAL.value,
            OperationStatus.REVOKED.value,
        }
        last = await self.get_result(agent_id, local_request_id)
        while last.status not in terminal:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            await asyncio.sleep(min(poll_interval_s, remaining))
            last = await self.get_result(agent_id, local_request_id)
        if last.status not in terminal and not last.error_code:
            last.error_code = "wait_timeout"
            last.error_message = f"No Spark MCP reply observed within {timeout_s}s"
        return last

    async def invoke_native(self, request: NativeOperationRequest) -> NativeOperationResult:
        ag = self.registry.get_agent(request.agent_id)
        if not ag:
            return NativeOperationResult(success=False, operation=request.operation, error="unknown agent")
        acc = self.registry.get_account(ag.account_id)
        cred = self.credentials.get(acc.credential_ref) if (acc and acc.credential_ref) else None
        if not isinstance(cred, dict):
            return NativeOperationResult(success=False, operation=request.operation, error="missing credentials")
        if request.operation == "callback_info":
            return NativeOperationResult(
                success=True,
                operation=request.operation,
                data={
                    "callback_path": f"/v1/callbacks/spark/{ag.account_id}/mcp",
                    "oauth_protected_resource": "/.well-known/oauth-protected-resource",
                    "oauth_authorization_server": "/.well-known/oauth-authorization-server",
                    "callback_enabled": bool(cred.get("callback_enabled", False) and cred.get("callback_token")),
                    "tools": [t["name"] for t in SPARK_MCP_TOOLS],
                },
            )
        if request.operation == "list_acknowledged_unresolved":
            tasks = self.registry.list_acknowledged_unresolved_spark_tasks(ag.account_id)
            return NativeOperationResult(
                success=True,
                operation=request.operation,
                data={"tasks": [{"local_request_id": t["local_request_id"], "ack_received_at": t["ack_received_at"], "delivery_status": t["delivery_status"]} for t in tasks]},
            )
        if request.operation == "authorize_retry":
            local_rid = request.params.get("local_request_id")
            if not isinstance(local_rid, str) or not local_rid.strip():
                return NativeOperationResult(success=False, operation=request.operation, error="local_request_id is required")
            ok = self.registry.requeue_spark_task_authorized(ag.account_id, local_rid.strip())
            return NativeOperationResult(success=ok, operation=request.operation, data={"requeued": ok, "local_request_id": local_rid.strip()}, error=None if ok else "task_not_requeueable")
        if request.operation == "rotate_callback_token":
            new_token = secrets.token_urlsafe(32)
            self.credentials.put(acc.credential_ref, {**cred, "callback_enabled": True, "callback_token": new_token})
            return NativeOperationResult(success=True, operation=request.operation, data={"rotated": True, "callback_enabled": True})
        if request.operation == "revoke_callback":
            self.credentials.put(acc.credential_ref, {**cred, "callback_enabled": False, "callback_token": None})
            self.registry.revoke_oauth_for_account(ag.account_id, time.time())
            return NativeOperationResult(success=True, operation=request.operation, data={"revoked": True, "callback_enabled": False})
        return NativeOperationResult(success=False, operation=request.operation, error="unsupported native operation")
