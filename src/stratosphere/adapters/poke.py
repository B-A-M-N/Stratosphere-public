"""Poke adapter — bidirectional programmatic control via official inbound API + MCP response callback."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import hashlib
import json
import os
import secrets
import time
from typing import Any, Callable, Optional

import httpx
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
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
from ..registry import DuplicateBindingError
from ..security import make_httpx_client, sanitize_error
from .base import AgentAdapter

DEFAULT_POKE_API_BASE = "https://poke.com/api/v1"

POKE_MCP_TOOLS = [
    {
        "name": "reply_to_stratosphere",
        "description": (
            "Return your full response to the Stratosphere remote control session. "
            "You MUST provide the exact local_request_id from the prompt header."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "text": {"type": "string", "description": "Full response text for the caller"},
                "local_request_id": {
                    "type": "string",
                    "description": "Exact Stratosphere local_request_id from the prompt header (required)",
                },
            },
            "required": ["text", "local_request_id"],
        },
    },
    {
        "name": "notify_stratosphere",
        "description": "Send a short progress notification to Stratosphere without completing the turn.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "message": {"type": "string", "description": "Progress notification text"},
                "local_request_id": {"type": "string"},
            },
            "required": ["message", "local_request_id"],
        },
    },
]


def _poke_fingerprint(agent_id: str, content: str, correlation_id: Optional[str]) -> str:
    canonical = json.dumps(
        {"agent_id": agent_id, "content": content, "correlation_id": correlation_id},
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _poke_reply_instruction(local_request_id: str, callback_enabled: bool) -> str:
    if not callback_enabled:
        return ""
    return (
        f"[STRATOSPHERE SESSION request_id={local_request_id}]\n"
        "Call the reply_to_stratosphere MCP tool with your complete answer and "
        f'local_request_id="{local_request_id}".\n'
        "[END STRATOSPHERE HEADER]\n\n"
    )


def handle_poke_mcp_jsonrpc(
    registry,
    credentials,
    account_id: str,
    bearer_token: str,
    payload: dict[str, Any],
    *,
    poke_user_id: Optional[str] = None,
) -> tuple[int, Optional[dict[str, Any]]]:
    """Process a single JSON-RPC 2.0 MCP callback request for a specific Poke account.

    Enforces:
    - Non-revoked account, enabled callback, constant-time Bearer token, and X-Poke-User-Id binding (R7-004, STS-R8-004).
    - Explicit required local_request_id with no ambiguous fallback (R7-001).
    - Atomic single-completion accepting early pending_dispatch & indeterminate_delivery reconciliation,
      with idempotent retry acknowledgment and conflict rejection (R7-002, STS-R8-003).
    """
    acc = registry.get_account(account_id)
    if not acc or acc.provider != Provider.POKE or not acc.credential_ref:
        return 404, {"jsonrpc": "2.0", "id": payload.get("id"), "error": {"code": -32004, "message": "unknown account"}}
    if acc.verification_status == VerificationState.REVOKED.value:
        return 401, {"jsonrpc": "2.0", "id": payload.get("id"), "error": {"code": -32001, "message": "account revoked"}}

    cred = credentials.get(acc.credential_ref)
    if not isinstance(cred, dict) or not cred.get("callback_enabled", False):
        return 403, {"jsonrpc": "2.0", "id": payload.get("id"), "error": {"code": -32003, "message": "callback disabled or revoked"}}

    expected_token = cred.get("callback_token")
    if not isinstance(expected_token, str) or not expected_token or not secrets.compare_digest(bearer_token.encode(), expected_token.encode()):
        return 401, {"jsonrpc": "2.0", "id": payload.get("id"), "error": {"code": -32001, "message": "unauthorized"}}

    if poke_user_id and acc.external_account_id and poke_user_id.strip() != acc.external_account_id:
        return 403, {"jsonrpc": "2.0", "id": payload.get("id"), "error": {"code": -32003, "message": "poke_user_id_mismatch"}}

    req_id = payload.get("id")
    method = payload.get("method")
    params = payload.get("params") or {}

    if method == "initialize":
        return 200, {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": params.get("protocolVersion") or "2024-11-05",
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": "stratosphere-poke-callback", "version": "0.1.0"},
                "instructions": "Always pass the exact local_request_id to reply_to_stratosphere.",
            },
        }
    if method == "notifications/initialized":
        return 204, None
    if method == "ping":
        return 200, {"jsonrpc": "2.0", "id": req_id, "result": {}}
    if method == "tools/list":
        return 200, {"jsonrpc": "2.0", "id": req_id, "result": {"tools": POKE_MCP_TOOLS}}
    if method == "tools/call":
        tool_name = params.get("name")
        args = params.get("arguments") or {}
        if tool_name == "reply_to_stratosphere":
            text = args.get("text")
            if not isinstance(text, str) or not text.strip():
                return 200, {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": "text must be non-empty"}], "isError": True},
                }
            local_rid = args.get("local_request_id")
            if not isinstance(local_rid, str) or not local_rid.strip():
                return 200, {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [{"type": "text", "text": "missing_local_request_id: explicit local_request_id is required"}],
                        "isError": True,
                    },
                }
            local_rid = local_rid.strip()
            op = registry.get_operation(local_rid)
            if not op or op["account_id"] != account_id:
                return 200, {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": "unknown or unauthorized local_request_id"}], "isError": True},
                }
            outcome = registry.complete_operation_response_detailed(
                local_rid,
                account_id,
                text,
                expected_statuses=(
                    OperationStatus.PENDING_DISPATCH.value,
                    OperationStatus.QUEUED_BY_BRIDGE.value,
                    OperationStatus.DELIVERY_OBSERVED.value,
                    OperationStatus.INDETERMINATE_DELIVERY.value,
                ),
            )
            if outcome == "completed":
                return 200, {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": f"Delivered response for {local_rid}."}]},
                }
            if outcome == "idempotent_retry":
                return 200, {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": f"Already delivered response for {local_rid} (idempotent retry)."}]},
                }
            if outcome == "conflict":
                return 200, {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [{"type": "text", "text": f"conflicting_duplicate_response: {local_rid} already completed with different content"}],
                        "isError": True,
                    },
                }
            return 200, {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "content": [{"type": "text", "text": f"operation_not_awaiting: {local_rid} is not awaiting a response"}],
                    "isError": True,
                },
            }

        if tool_name == "notify_stratosphere":
            msg = args.get("message")
            local_rid = args.get("local_request_id")
            if not isinstance(msg, str) or not isinstance(local_rid, str) or not local_rid.strip():
                return 200, {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": "message and local_request_id are required"}], "isError": True},
                }
            op = registry.get_operation(local_rid.strip())
            if not op or op["account_id"] != account_id:
                return 200, {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"content": [{"type": "text", "text": "unknown or unauthorized local_request_id"}], "isError": True},
                }
            if op["status"] == OperationStatus.QUEUED_BY_BRIDGE.value:
                registry.update_operation_status(local_rid.strip(), OperationStatus.DELIVERY_OBSERVED.value, delivery_status="notified")
            return 200, {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"content": [{"type": "text", "text": "Notification recorded."}]},
            }

        return 200, {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {"content": [{"type": "text", "text": f"Unknown tool: {tool_name}"}], "isError": True},
        }

    if req_id is None:
        return 204, None
    return 200, {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Method not found: {method}"}}


def create_poke_mcp_callback_app(registry, credentials) -> Starlette:
    """Standalone ASGI MCP callback app for Poke bidirectional replies."""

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
        poke_uid = request.headers.get("x-poke-user-id")
        status_code, resp = handle_poke_mcp_jsonrpc(registry, credentials, account_id, bearer, body, poke_user_id=poke_uid)
        if status_code == 204 or resp is None:
            return JSONResponse({}, status_code=204)
        return JSONResponse(resp, status_code=status_code)

    async def health(_request: Request):
        return JSONResponse({"status": "ok"})

    return Starlette(
        routes=[
            Route("/health", health, methods=["GET"]),
            Route("/v1/callbacks/poke/{account_id}/mcp", mcp_endpoint, methods=["POST"]),
        ]
    )


def _caps(agent_id: str, verified: bool, callback_enabled: bool) -> CapabilityManifest:
    send_support = SupportLevel.NATIVE if verified else SupportLevel.UNKNOWN
    send_qual = QualificationStatus.IMPLEMENTED_NOT_LIVE if verified else QualificationStatus.UNVERIFIED
    resp_support = SupportLevel.EMULATED if (verified and callback_enabled) else SupportLevel.UNSUPPORTED
    resp_qual = QualificationStatus.IMPLEMENTED_NOT_LIVE if (verified and callback_enabled) else QualificationStatus.UNVERIFIED
    return CapabilityManifest(
        provider=Provider.POKE,
        agent_id=agent_id,
        capabilities=[
            Capability(
                name="account_authenticate",
                support=SupportLevel.NATIVE,
                qualification=QualificationStatus.IMPLEMENTED_NOT_LIVE,
                notes="Poke V2 API key verified via GET /api/v1/user/profile.",
            ),
            Capability(
                name="send_message",
                support=send_support,
                qualification=send_qual,
                notes="Official POST /api/v1/inbound/api-message with strict ack validation and durable idempotency.",
            ),
            Capability(
                name="response_retrieval",
                support=resp_support,
                qualification=resp_qual,
                notes="Bidirectional correlated retrieval via MCP callback tool reply_to_stratosphere requiring explicit local_request_id.",
            ),
            Capability(
                name="native_task_control",
                support=SupportLevel.NATIVE if verified else SupportLevel.UNKNOWN,
                qualification=QualificationStatus.IMPLEMENTED_NOT_LIVE if verified else QualificationStatus.UNVERIFIED,
                notes="Webhook creation and callback token rotation/revocation via invoke_native.",
            ),
            Capability(name="conversation_history", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.UNVERIFIED),
            Capability(name="event_streaming", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.UNVERIFIED),
            Capability(name="attachments", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.UNVERIFIED),
            Capability(name="cancel_execution", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.UNVERIFIED),
        ],
    )


class PokeAdapter(AgentAdapter):
    provider = "poke"

    def __init__(
        self,
        registry,
        credentials,
        *,
        api_base: Optional[str] = None,
        http_transport_factory: Optional[Callable[[str], Optional[httpx.AsyncBaseTransport]]] = None,
    ):
        self.registry = registry
        self.credentials = credentials
        self.api_base = (api_base or os.environ.get("POKE_API") or DEFAULT_POKE_API_BASE).rstrip("/")
        self._http_transport_factory = http_transport_factory

    def _client(self, timeout: float = 30.0) -> httpx.AsyncClient:
        transport = self._http_transport_factory(self.api_base) if self._http_transport_factory else None
        return make_httpx_client(self.api_base, timeout=timeout, transport=transport)

    async def _fetch_profile(self, api_key: str, timeout: float = 10.0) -> tuple[Optional[dict[str, Any]], Optional[str], bool]:
        try:
            async with self._client(timeout) as client:
                resp = await client.get("/user/profile", headers={"Authorization": f"Bearer {api_key}"})
        except (httpx.TimeoutException, asyncio.TimeoutError):
            return None, "poke_timeout", False
        except httpx.HTTPError:
            return None, "poke_unreachable", False

        if resp.status_code in (401, 403):
            return None, "poke_unauthorized", True
        if resp.status_code >= 400:
            return None, f"poke_http_{resp.status_code}", False
        try:
            data = resp.json()
        except Exception:
            return None, "poke_invalid_json", False
        if not isinstance(data, dict):
            return None, "poke_invalid_profile", False
        return data, None, False

    async def discover_accounts(self):
        return self.registry.list_accounts(Provider.POKE)

    async def authenticate(self, request: AuthRequest) -> AuthResult:
        creds_in = dict(request.credentials or {})
        api_key = creds_in.get("api_key") or os.environ.get("POKE_API_KEY")
        if not isinstance(api_key, str) or not api_key.strip():
            return AuthResult(
                success=False,
                provider=Provider.POKE,
                error_code="missing_api_key",
                error="POKE_API_KEY missing",
                requires_interaction=True,
                interaction_hint="Create an API key at poke.com/kitchen/api-keys and pass via credentials.api_key or POKE_API_KEY.",
            )
        api_key = api_key.strip()
        callback_enabled = bool(creds_in.get("callback_enabled", True))
        callback_token = creds_in.get("callback_token") or (secrets.token_urlsafe(32) if callback_enabled else None)
        source = str(creds_in.get("source") or "stratosphere").strip() or "stratosphere"

        profile, err_code, revoked = await self._fetch_profile(api_key, timeout=10.0)
        if revoked:
            return AuthResult(
                success=False,
                provider=Provider.POKE,
                error_code="poke_unauthorized",
                error="Poke API rejected the supplied API key.",
                requires_interaction=True,
            )

        ext_id: Optional[str] = None
        if isinstance(profile, dict):
            raw_ext = profile.get("id") or profile.get("email") or profile.get("user_id")
            if isinstance(raw_ext, str) and raw_ext.strip():
                ext_id = raw_ext.strip()

        key_fp = hashlib.sha256(api_key.encode("utf-8")).hexdigest()[:16]
        binding_id = f"poke:{ext_id}" if ext_id else f"poke:key:{key_fp}"
        if self.registry.get_account_by_binding(binding_id) is not None:
            return AuthResult(
                success=False,
                provider=Provider.POKE,
                error_code="duplicate_binding",
                error="This Poke account is already enrolled.",
            )

        account_id = self.registry.new_id("poke-")
        cred_ref = f"poke:{account_id}"
        verified = profile is not None
        status = VerificationState.SUBSCRIPTION_VERIFIED.value if verified else VerificationState.CONFIGURED.value

        self.credentials.put(
            cred_ref,
            {
                "api_key": api_key,
                "source": source,
                "callback_enabled": callback_enabled,
                "callback_token": callback_token,
                "verification_status": status,
            },
        )
        identity = AccountIdentity(
            account_id=account_id,
            provider=Provider.POKE,
            alias=request.alias,
            external_account_id=ext_id,
            display_name=(profile.get("name") if isinstance(profile, dict) and profile.get("name") else request.alias),
            credential_ref=cred_ref,
            verification_status=status,
            binding_id=binding_id,
            verified_at=datetime.now(timezone.utc) if verified else None,
        )
        try:
            self.registry.upsert_account(
                identity,
                verification_evidence={"profile_verified": verified, "callback_enabled": callback_enabled, "error_code": err_code},
            )
        except DuplicateBindingError as exc:
            self.credentials.delete(cred_ref)
            return AuthResult(
                success=False,
                provider=Provider.POKE,
                error_code="duplicate_binding",
                error=str(exc),
            )

        agent_id = f"poke-{account_id}"
        self.registry.upsert_agent(
            AgentIdentity(agent_id=agent_id, provider=Provider.POKE, account_id=account_id, display_name="Poke")
        )
        return AuthResult(
            success=True,
            account_id=account_id,
            provider=Provider.POKE,
            identity=identity,
            verified=verified,
            error_code=err_code,
            requires_interaction=not verified,
            interaction_hint=(
                None
                if verified
                else "Poke profile check did not succeed; run `stratosphere verify <account_id>` once reachable."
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
                provider=Provider.POKE,
                verified=False,
                verification_status=VerificationState.REVOKED.value,
                error_code="account_not_found",
                error_message="Account not found",
            )
        cred = self.credentials.get(acc.credential_ref)
        if not isinstance(cred, dict) or not cred.get("api_key"):
            return VerifyResult(
                account_id=account_id,
                provider=Provider.POKE,
                verified=False,
                verification_status=VerificationState.REVOKED.value,
                error_code="missing_credentials",
                error_message="Missing Poke API key",
            )

        profile, err_code, revoked = await self._fetch_profile(cred["api_key"], timeout=10.0)
        if profile is None:
            new_state = VerificationState.REVOKED.value if revoked else VerificationState.DEGRADED.value
            self.registry.update_account_verification(account_id, new_state, evidence={"error_code": err_code})
            return VerifyResult(
                account_id=account_id,
                provider=Provider.POKE,
                verified=False,
                verification_status=new_state,
                binding_id=acc.binding_id,
                error_code=err_code,
                error_message="Failed to verify Poke API credentials",
            )

        ext_id = profile.get("id") or profile.get("email") or acc.external_account_id
        now = datetime.now(timezone.utc)
        evidence = {"profile_verified": True, "external_account_id": ext_id, "verified_at": now.isoformat()}
        self.registry.update_account_verification(
            account_id,
            VerificationState.SUBSCRIPTION_VERIFIED.value,
            external_account_id=ext_id if isinstance(ext_id, str) else None,
            verified_at=now,
            evidence=evidence,
        )

        if not run_challenge:
            return VerifyResult(
                account_id=account_id,
                provider=Provider.POKE,
                verified=True,
                verification_status=VerificationState.SUBSCRIPTION_VERIFIED.value,
                external_account_id=ext_id if isinstance(ext_id, str) else None,
                binding_id=acc.binding_id,
                details=evidence,
            )

        agents = await self.discover_agents(account_id)
        agent_id = agents[0].agent_id
        token = self.registry.new_id("pqual-")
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
            evidence.update(
                {
                    "challenge_token": token,
                    "challenge_request_id": receipt.local_request_id,
                    "challenge_verified": True,
                    "challenge_verified_at": datetime.now(timezone.utc).isoformat(),
                }
            )
            self.registry.update_account_verification(
                account_id,
                VerificationState.AGENT_RESPONSE_VERIFIED.value,
                verified_at=datetime.now(timezone.utc),
                evidence=evidence,
            )
            return VerifyResult(
                account_id=account_id,
                provider=Provider.POKE,
                verified=True,
                verification_status=VerificationState.AGENT_RESPONSE_VERIFIED.value,
                external_account_id=ext_id if isinstance(ext_id, str) else None,
                binding_id=acc.binding_id,
                challenge_request_id=receipt.local_request_id,
                challenge_reply=receipt.reply,
                details=evidence,
            )

        err_c = "challenge_token_mismatch" if got_reply else (receipt.error_code or "challenge_no_reply")
        err_m = (
            "Poke agent replied, but response did not contain the expected qualification token"
            if got_reply
            else (receipt.error_message or "Poke profile verified, but no MCP callback reply observed within timeout")
        )
        return VerifyResult(
            account_id=account_id,
            provider=Provider.POKE,
            verified=False,
            verification_status=VerificationState.SUBSCRIPTION_VERIFIED.value,
            external_account_id=ext_id if isinstance(ext_id, str) else None,
            binding_id=acc.binding_id,
            challenge_request_id=receipt.local_request_id,
            challenge_reply=receipt.reply if got_reply else None,
            error_code=err_c,
            error_message=err_m,
            details={**evidence, "challenge_token": token, "challenge_verified": False},
        )

    async def discover_agents(self, account_id: str):
        ags = self.registry.list_agents(account_id)
        if not ags:
            aid = f"poke-{account_id}"
            ag = AgentIdentity(agent_id=aid, provider=Provider.POKE, account_id=account_id, display_name="Poke")
            self.registry.upsert_agent(ag)
            return [ag]
        return ags

    async def capabilities(self, agent_id: str) -> CapabilityManifest:
        ag = self.registry.get_agent(agent_id)
        acc = self.registry.get_account(ag.account_id) if ag else None
        cred = self.credentials.get(acc.credential_ref) if (acc and acc.credential_ref) else {}
        verified = bool(acc and acc.verification_status in VERIFIED_DISPATCH_STATES)
        cb_enabled = bool(isinstance(cred, dict) and cred.get("callback_enabled", False) and cred.get("callback_token"))
        return _caps(agent_id, verified, cb_enabled)

    async def health(self, agent_id: str) -> AgentHealth:
        ag = self.registry.get_agent(agent_id)
        if not ag:
            return AgentHealth(agent_id=agent_id, provider=Provider.POKE, account_id="", connected=False, status="not_found")
        acc = self.registry.get_account(ag.account_id)
        if not acc or not acc.credential_ref:
            return AgentHealth(agent_id=agent_id, provider=Provider.POKE, account_id=ag.account_id, connected=False, status="not_enrolled")
        cred = self.credentials.get(acc.credential_ref)
        if not isinstance(cred, dict) or not cred.get("api_key"):
            return AgentHealth(agent_id=agent_id, provider=Provider.POKE, account_id=ag.account_id, connected=False, status="revoked")

        profile, err_code, revoked = await self._fetch_profile(cred["api_key"], timeout=8.0)
        if profile is None:
            st = VerificationState.REVOKED.value if revoked else VerificationState.DEGRADED.value
            return AgentHealth(
                agent_id=agent_id,
                provider=Provider.POKE,
                account_id=ag.account_id,
                connected=False,
                status=st,
                last_seen=acc.verified_at,
                details={"error_code": err_code, "callback_enabled": bool(cred.get("callback_enabled", False))},
            )
        is_verified = acc.verification_status in VERIFIED_DISPATCH_STATES
        return AgentHealth(
            agent_id=agent_id,
            provider=Provider.POKE,
            account_id=ag.account_id,
            connected=is_verified,
            status=acc.verification_status,
            last_seen=acc.verified_at,
            details={
                "callback_enabled": bool(cred.get("callback_enabled", False) and cred.get("callback_token")),
                "callback_path": f"/v1/callbacks/poke/{ag.account_id}/mcp",
                "external_account_id": acc.external_account_id,
            },
        )

    async def send(self, request: SendRequest) -> SendReceipt:
        ag = self.registry.get_agent(request.agent_id)
        if not ag:
            raise ValueError(f"unknown agent {request.agent_id}")
        acc = self.registry.get_account(ag.account_id)
        if not acc or not acc.credential_ref:
            raise ValueError("account not enrolled")
        cred = self.credentials.get(acc.credential_ref)
        if not isinstance(cred, dict) or not cred.get("api_key"):
            raise ValueError("missing credentials")

        # Durable idempotency check (R7-005)
        fingerprint = _poke_fingerprint(request.agent_id, request.content, request.correlation_id)
        existing_op = None
        if request.idempotency_key:
            existing_op = self.registry.get_operation_by_idempotency(ag.account_id, request.idempotency_key)
            if existing_op is not None:
                if existing_op.get("request_fingerprint") and existing_op["request_fingerprint"] != fingerprint:
                    code, msg = sanitize_error("idempotency_conflict", "idempotency_key already used for a different request")
                    return SendReceipt(
                        local_request_id=existing_op["local_request_id"],
                        provider=Provider.POKE,
                        account_id=ag.account_id,
                        agent_id=request.agent_id,
                        conversation_id=request.conversation_id,
                        correlation_id=request.correlation_id,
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
                        provider=Provider.POKE,
                        account_id=ag.account_id,
                        agent_id=request.agent_id,
                        conversation_id=existing_op.get("conversation_id"),
                        native_message_id=existing_op.get("native_message_id"),
                        correlation_id=existing_op.get("correlation_id"),
                        idempotency_key=request.idempotency_key,
                        accepted=True,
                        provider_acknowledged=True,
                        observed_activation=existing_op["status"] == OperationStatus.RESPONSE_RECEIVED.value,
                        queued=existing_op["status"] != OperationStatus.RESPONSE_RECEIVED.value,
                        status=existing_op["status"],
                        reply=existing_op.get("reply_text"),
                    )

        local_id = existing_op["local_request_id"] if existing_op else self.registry.new_id("req-")
        effective_idem = request.idempotency_key or f"{ag.account_id}:{local_id}"
        if existing_op is None:
            self.registry.record_operation(
                local_id,
                Provider.POKE.value,
                ag.account_id,
                request.agent_id,
                None,
                request.conversation_id,
                OperationStatus.PENDING_DISPATCH.value,
                idempotency_key=effective_idem,
                request_fingerprint=fingerprint,
                correlation_id=request.correlation_id,
            )

        if request.attachments:
            code, msg = sanitize_error("attachments_unsupported", "Attachments are not supported by Poke inbound API")
            self.registry.update_operation_status(local_id, OperationStatus.UNSUPPORTED.value, error_code=code, error_message=msg)
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.POKE,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=request.conversation_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.UNSUPPORTED.value,
                error_code=code,
                error_message=msg,
            )

        if acc.verification_status not in VERIFIED_DISPATCH_STATES and not request.qualification_mode:
            code, msg = sanitize_error("account_unverified", f"Poke account is in '{acc.verification_status}' state; run verify first.")
            self.registry.update_operation_status(
                local_id, OperationStatus.REJECTED_BEFORE_DISPATCH.value, error_code=code, error_message=msg
            )
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.POKE,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=request.conversation_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.REJECTED_BEFORE_DISPATCH.value,
                error_code=code,
                error_message=msg,
            )

        source = cred.get("source", "stratosphere")
        callback_enabled = bool(cred.get("callback_enabled", False) and cred.get("callback_token"))
        header = _poke_reply_instruction(local_id, callback_enabled)
        payload = {"message": f"{header}[{source}] {request.content}", "source": source}

        try:
            async with self._client(timeout=request.timeout_s) as client:
                resp = await client.post(
                    "/inbound/api-message",
                    json=payload,
                    headers={"Content-Type": "application/json", "Authorization": f"Bearer {cred['api_key']}"},
                )
        except (httpx.TimeoutException, asyncio.TimeoutError):
            code, msg = sanitize_error("poke_timeout", "Poke inbound request timed out; delivery indeterminate")
            self.registry.update_operation_status(local_id, OperationStatus.INDETERMINATE_DELIVERY.value, error_code=code, error_message=msg)
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.POKE,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=request.conversation_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.INDETERMINATE_DELIVERY.value,
                error_code=code,
                error_message=msg,
            )
        except httpx.HTTPError:
            code, msg = sanitize_error("poke_transport_error", "Network error reaching Poke API; delivery indeterminate")
            self.registry.update_operation_status(local_id, OperationStatus.INDETERMINATE_DELIVERY.value, error_code=code, error_message=msg)
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.POKE,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=request.conversation_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.INDETERMINATE_DELIVERY.value,
                error_code=code,
                error_message=msg,
            )

        if resp.status_code in (401, 403):
            code, msg = sanitize_error("poke_unauthorized", "Poke API rejected credentials")
            self.registry.update_account_verification(ag.account_id, VerificationState.REVOKED.value)
            self.registry.update_operation_status(local_id, OperationStatus.REVOKED.value, error_code=code, error_message=msg)
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.POKE,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=request.conversation_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.REVOKED.value,
                error_code=code,
                error_message=msg,
            )
        if 400 <= resp.status_code < 500:
            code, msg = sanitize_error(f"poke_http_{resp.status_code}", f"Poke API rejected message (HTTP {resp.status_code})")
            self.registry.update_operation_status(local_id, OperationStatus.DEFINITIVELY_FAILED.value, error_code=code, error_message=msg)
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.POKE,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=request.conversation_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.DEFINITIVELY_FAILED.value,
                error_code=code,
                error_message=msg,
            )
        if resp.status_code >= 500 or resp.status_code not in (200, 201, 202):
            code, msg = sanitize_error(f"poke_http_{resp.status_code}", f"Ambiguous Poke response (HTTP {resp.status_code})")
            self.registry.update_operation_status(local_id, OperationStatus.INDETERMINATE_DELIVERY.value, error_code=code, error_message=msg)
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.POKE,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=request.conversation_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.INDETERMINATE_DELIVERY.value,
                error_code=code,
                error_message=msg,
            )

        # Strict Poke API acknowledgment validation (R7-003)
        try:
            j = resp.json()
        except Exception:
            code, msg = sanitize_error("poke_invalid_ack", "Poke returned non-JSON acknowledgment after HTTP 2xx; delivery indeterminate")
            self.registry.update_operation_status(local_id, OperationStatus.INDETERMINATE_DELIVERY.value, error_code=code, error_message=msg)
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.POKE,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=request.conversation_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.INDETERMINATE_DELIVERY.value,
                error_code=code,
                error_message=msg,
            )

        if not isinstance(j, dict):
            code, msg = sanitize_error("poke_invalid_ack", "Poke acknowledgment must be a JSON object; delivery indeterminate")
            self.registry.update_operation_status(local_id, OperationStatus.INDETERMINATE_DELIVERY.value, error_code=code, error_message=msg)
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.POKE,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=request.conversation_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.INDETERMINATE_DELIVERY.value,
                error_code=code,
                error_message=msg,
            )

        if j.get("success") is False:
            code, msg = sanitize_error("poke_rejected", "Poke API explicitly rejected message (success=false)")
            self.registry.update_operation_status(local_id, OperationStatus.DEFINITIVELY_FAILED.value, error_code=code, error_message=msg)
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.POKE,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=request.conversation_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.DEFINITIVELY_FAILED.value,
                error_code=code,
                error_message=msg,
            )

        native_id = j.get("id") or j.get("message_id")
        if j.get("success") is not True:
            code, msg = sanitize_error("poke_missing_ack", "Poke 2xx response did not confirm success=true; delivery indeterminate")
            self.registry.update_operation_status(local_id, OperationStatus.INDETERMINATE_DELIVERY.value, error_code=code, error_message=msg)
            cur_op = self.registry.get_operation(local_id)
            if cur_op and cur_op["status"] == OperationStatus.RESPONSE_RECEIVED.value:
                return SendReceipt(
                    local_request_id=local_id,
                    provider=Provider.POKE,
                    account_id=ag.account_id,
                    agent_id=request.agent_id,
                    conversation_id=request.conversation_id,
                    native_message_id=str(native_id) if native_id else cur_op.get("native_message_id"),
                    correlation_id=request.correlation_id,
                    idempotency_key=effective_idem,
                    accepted=True,
                    provider_acknowledged=True,
                    observed_activation=True,
                    queued=False,
                    status=OperationStatus.RESPONSE_RECEIVED.value,
                    reply=cur_op.get("reply_text"),
                )
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.POKE,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=request.conversation_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.INDETERMINATE_DELIVERY.value,
                error_code=code,
                error_message=msg,
            )

        updated = self.registry.update_operation_status(
            local_id,
            OperationStatus.DELIVERY_OBSERVED.value,
            str(native_id) if native_id else None,
            delivery_status="accepted_by_poke",
            reply_status="pending" if callback_enabled else "unsupported",
        )
        if not updated:
            # Preserve early completed response if callback beat the HTTP ack (STS-R8-003)
            cur_op = self.registry.get_operation(local_id)
            if cur_op and cur_op["status"] == OperationStatus.RESPONSE_RECEIVED.value:
                return SendReceipt(
                    local_request_id=local_id,
                    provider=Provider.POKE,
                    account_id=ag.account_id,
                    agent_id=request.agent_id,
                    conversation_id=request.conversation_id,
                    native_message_id=str(native_id) if native_id else cur_op.get("native_message_id"),
                    correlation_id=request.correlation_id,
                    idempotency_key=effective_idem,
                    accepted=True,
                    provider_acknowledged=True,
                    observed_activation=True,
                    queued=False,
                    status=OperationStatus.RESPONSE_RECEIVED.value,
                    reply=cur_op.get("reply_text"),
                )
            code, msg = sanitize_error("account_deleted", "Account deleted during in-flight dispatch")
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.POKE,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=request.conversation_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.REVOKED.value,
                error_code=code,
                error_message=msg,
            )

        receipt = SendReceipt(
            local_request_id=local_id,
            provider=Provider.POKE,
            account_id=ag.account_id,
            agent_id=request.agent_id,
            conversation_id=request.conversation_id,
            native_message_id=str(native_id) if native_id else None,
            correlation_id=request.correlation_id,
            idempotency_key=effective_idem,
            accepted=True,
            provider_acknowledged=True,
            observed_activation=False,
            queued=True,
            status=OperationStatus.DELIVERY_OBSERVED.value,
        )
        if request.wait:
            waited = await self.wait_result(request.agent_id, local_id, timeout_s=request.timeout_s)
            receipt.status = waited.status
            receipt.reply = waited.reply
            receipt.queued = waited.status != OperationStatus.RESPONSE_RECEIVED.value
            receipt.observed_activation = waited.status == OperationStatus.RESPONSE_RECEIVED.value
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
            provider=Provider.POKE,
            account_id=ag.account_id,
            agent_id=agent_id,
            status=op["status"],
            native_message_id=op.get("native_message_id"),
            conversation_id=op.get("conversation_id"),
            correlation_id=op.get("correlation_id"),
            delivery_status=op.get("delivery_status"),
            reply_status=op.get("reply_status"),
            reply=op.get("reply_text"),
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
            last.error_message = f"No Poke MCP callback reply observed within {timeout_s}s"
        return last

    async def invoke_native(self, request: NativeOperationRequest) -> NativeOperationResult:
        ag = self.registry.get_agent(request.agent_id)
        if not ag:
            return NativeOperationResult(success=False, operation=request.operation, error="unknown agent")
        acc = self.registry.get_account(ag.account_id)
        cred = self.credentials.get(acc.credential_ref) if (acc and acc.credential_ref) else None
        if not isinstance(cred, dict) or not cred.get("api_key"):
            return NativeOperationResult(success=False, operation=request.operation, error="missing credentials")

        if request.operation == "callback_info":
            return NativeOperationResult(
                success=True,
                operation=request.operation,
                data={
                    "callback_path": f"/v1/callbacks/poke/{ag.account_id}/mcp",
                    "callback_enabled": bool(cred.get("callback_enabled", False) and cred.get("callback_token")),
                    "tools": [t["name"] for t in POKE_MCP_TOOLS],
                },
            )
        if request.operation == "rotate_callback_token":
            new_token = secrets.token_urlsafe(32)
            self.credentials.put(acc.credential_ref, {**cred, "callback_enabled": True, "callback_token": new_token})
            return NativeOperationResult(
                success=True,
                operation=request.operation,
                data={"callback_path": f"/v1/callbacks/poke/{ag.account_id}/mcp", "callback_enabled": True, "rotated": True},
            )
        if request.operation == "revoke_callback":
            self.credentials.put(acc.credential_ref, {**cred, "callback_enabled": False, "callback_token": None})
            return NativeOperationResult(
                success=True,
                operation=request.operation,
                data={"callback_enabled": False, "revoked": True},
            )
        if request.operation == "create_webhook":
            condition = request.params.get("condition")
            action = request.params.get("action")
            if not isinstance(condition, str) or not isinstance(action, str) or not condition.strip() or not action.strip():
                return NativeOperationResult(success=False, operation=request.operation, error="condition and action are required")
            try:
                async with self._client(timeout=20.0) as client:
                    resp = await client.post(
                        "/webhooks",
                        json={"condition": condition, "action": action},
                        headers={"Authorization": f"Bearer {cred['api_key']}"},
                    )
                if resp.status_code >= 400:
                    return NativeOperationResult(success=False, operation=request.operation, error=f"poke_http_{resp.status_code}")
                data = resp.json()
                return NativeOperationResult(success=True, operation=request.operation, data=data, native_id=data.get("triggerId") if isinstance(data, dict) else None)
            except Exception:
                return NativeOperationResult(success=False, operation=request.operation, error="webhook_create_failed")
        return NativeOperationResult(success=False, operation=request.operation, error="unsupported native operation")
