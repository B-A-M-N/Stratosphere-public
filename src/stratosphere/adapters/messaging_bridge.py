"""Concrete Beeper Desktop API v1 messaging backend for Hark (RCS) and Instinct (iMessage/WhatsApp/SMS/RCS).

Speaks the actual documented Beeper Desktop API v1 (`http://127.0.0.1:23373`, Bearer token):
- GET  /v1/accounts
- GET  /v1/chats/{chatID}
- POST /v1/chats/{chatID}/messages       -> returns {"chatID", "pendingMessageID"}
- GET  /v1/chats/{chatID}/messages/{id}  -> resolves pending delivery status
- GET  /v1/chats/{chatID}/messages       -> lists chat messages {"items": [...]}
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import hashlib
import json
import time
from typing import Any, Callable, Optional
from urllib.parse import quote

import httpx

from ..models import (
    AccountIdentity,
    AgentHealth,
    AgentIdentity,
    AuthRequest,
    AuthResult,
    HistoryRequest,
    Message,
    MessagePage,
    OperationResult,
    OperationStatus,
    Provider,
    SendReceipt,
    SendRequest,
    VERIFIED_DISPATCH_STATES,
    VerificationState,
    VerifyResult,
)
from ..registry import DuplicateBindingError
from ..security import SecurityValidationError, canonicalize_bridge_url, make_httpx_client, sanitize_error
from .base import AgentAdapter
from .openai_dots import DefinitiveTransportError, IndeterminateTransportError

DEFAULT_BEEPER_API_URL = "http://127.0.0.1:23373"


def _beeper_fingerprint(agent_id: str, chat_id: str, content: str, correlation_id: Optional[str]) -> str:
    canonical = json.dumps(
        {"agent_id": agent_id, "chat_id": chat_id, "content": content, "correlation_id": correlation_id},
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


class BeeperDesktopTransport:
    """Direct HTTP client for the real Beeper Desktop API v1."""

    def __init__(
        self,
        base_url: str,
        access_token: str,
        chat_id: str,
        *,
        expected_account_id: Optional[str] = None,
        expected_sender_id: Optional[str] = None,
        allowed_networks: tuple[str, ...] = (),
        http_transport: Optional[httpx.AsyncBaseTransport] = None,
    ):
        self.base_url = canonicalize_bridge_url(base_url)
        self.access_token = access_token
        self.chat_id = chat_id.strip()
        self.expected_account_id = expected_account_id.strip() if expected_account_id else None
        self.expected_sender_id = expected_sender_id.strip() if expected_sender_id else None
        self.allowed_networks = tuple(n.lower() for n in allowed_networks)
        self._http_transport = http_transport

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.access_token}"}

    def _client(self, timeout: float) -> httpx.AsyncClient:
        return make_httpx_client(self.base_url, timeout=timeout, transport=self._http_transport)

    def _chat_path(self) -> str:
        return f"/v1/chats/{quote(self.chat_id, safe='')}"

    async def verify_chat(self, timeout: float = 10.0) -> dict[str, Any]:
        """Verify Beeper auth, exact chatID, accountID, and allowed messaging network."""
        try:
            async with self._client(timeout) as client:
                resp = await client.get(self._chat_path(), headers=self._headers())
        except (httpx.TimeoutException, asyncio.TimeoutError):
            raise IndeterminateTransportError("beeper_timeout", "Timed out connecting to Beeper Desktop API")
        except httpx.HTTPError:
            raise IndeterminateTransportError("beeper_unreachable", "Beeper Desktop API is unreachable")

        if resp.status_code in (401, 403):
            raise DefinitiveTransportError("beeper_unauthorized", "Beeper Desktop API rejected access token", revoked=True)
        if 300 <= resp.status_code < 400:
            raise DefinitiveTransportError("unexpected_redirect", "Beeper Desktop API returned unexpected redirect")
        if 400 <= resp.status_code < 500:
            raise DefinitiveTransportError(f"beeper_http_{resp.status_code}", f"Beeper chat lookup failed (HTTP {resp.status_code})")
        if resp.status_code >= 500:
            raise IndeterminateTransportError(f"beeper_http_{resp.status_code}", f"Beeper Desktop API error (HTTP {resp.status_code})")

        try:
            chat = resp.json()
        except Exception:
            raise DefinitiveTransportError("beeper_invalid_json", "Beeper Desktop API returned non-JSON chat metadata")
        if not isinstance(chat, dict) or chat.get("id") != self.chat_id:
            raise DefinitiveTransportError("beeper_chat_mismatch", "Beeper returned mismatched chat id")

        acct_id = chat.get("accountID")
        if self.expected_account_id and acct_id != self.expected_account_id:
            raise DefinitiveTransportError("beeper_account_mismatch", "Beeper chat accountID does not match bound account")

        network = str(chat.get("network") or "").strip()
        if self.allowed_networks and network.lower() not in self.allowed_networks:
            raise DefinitiveTransportError(
                "unsupported_beeper_network",
                f"Chat network '{network}' is not allowed (expected one of: {', '.join(self.allowed_networks)})",
            )
        return {
            "chat_id": chat["id"],
            "account_id": acct_id,
            "network": network,
            "title": chat.get("title"),
            "type": chat.get("type"),
        }

    async def send_message(self, text: str, *, timeout: float = 30.0) -> dict[str, Any]:
        """POST /v1/chats/{chatID}/messages -> returns {chatID, pendingMessageID}."""
        try:
            async with self._client(timeout) as client:
                resp = await client.post(
                    f"{self._chat_path()}/messages",
                    json={"text": text},
                    headers=self._headers(),
                )
        except (httpx.TimeoutException, asyncio.TimeoutError):
            raise IndeterminateTransportError("beeper_timeout", "Timed out sending message via Beeper; delivery indeterminate")
        except httpx.HTTPError:
            raise IndeterminateTransportError("beeper_error", "Network error sending message via Beeper; delivery indeterminate")

        if resp.status_code in (401, 403):
            raise DefinitiveTransportError("beeper_unauthorized", "Beeper Desktop API rejected access token", revoked=True)
        if 400 <= resp.status_code < 500:
            raise DefinitiveTransportError(f"beeper_http_{resp.status_code}", f"Beeper rejected message send (HTTP {resp.status_code})")
        if resp.status_code >= 500 or resp.status_code not in (200, 201, 202):
            raise IndeterminateTransportError(f"beeper_http_{resp.status_code}", f"Ambiguous Beeper response (HTTP {resp.status_code})")

        try:
            data = resp.json()
        except Exception:
            raise IndeterminateTransportError("beeper_invalid_json", "Beeper returned non-JSON ack after HTTP 2xx; delivery indeterminate")
        if not isinstance(data, dict):
            raise IndeterminateTransportError("beeper_invalid_ack", "Beeper ack must be a JSON object; delivery indeterminate")
        pending_id = data.get("pendingMessageID") or data.get("id")
        if not isinstance(pending_id, str) or not pending_id.strip():
            raise IndeterminateTransportError("beeper_missing_pending_id", "Beeper 2xx ack missing pendingMessageID; delivery indeterminate")
        if data.get("chatID") is not None and data["chatID"] != self.chat_id:
            raise IndeterminateTransportError("beeper_chat_mismatch", "Beeper ack chatID mismatch; delivery indeterminate")
        return {"chatID": self.chat_id, "pendingMessageID": pending_id.strip()}

    async def get_message(self, message_id: str, *, timeout: float = 15.0) -> Optional[dict[str, Any]]:
        """GET /v1/chats/{chatID}/messages/{messageID} to distinguish queue vs delivery."""
        try:
            async with self._client(timeout) as client:
                resp = await client.get(
                    f"{self._chat_path()}/messages/{quote(message_id, safe='')}",
                    headers=self._headers(),
                )
        except Exception:
            return None
        if resp.status_code != 200:
            return None
        try:
            data = resp.json()
            return data if isinstance(data, dict) else None
        except Exception:
            return None

    async def list_messages(self, *, limit: int = 25, timeout: float = 20.0) -> list[dict[str, Any]]:
        """GET /v1/chats/{chatID}/messages -> returns list of message items."""
        try:
            async with self._client(timeout) as client:
                resp = await client.get(
                    f"{self._chat_path()}/messages",
                    params={"limit": limit},
                    headers=self._headers(),
                )
        except (httpx.TimeoutException, asyncio.TimeoutError):
            raise IndeterminateTransportError("beeper_timeout", "Timed out listing Beeper chat messages")
        except httpx.HTTPError:
            raise IndeterminateTransportError("beeper_error", "Network error listing Beeper chat messages")

        if resp.status_code in (401, 403):
            raise DefinitiveTransportError("beeper_unauthorized", "Beeper Desktop API rejected access token", revoked=True)
        if resp.status_code >= 500:
            raise IndeterminateTransportError(f"beeper_http_{resp.status_code}", f"Beeper Desktop API error (HTTP {resp.status_code})")
        if resp.status_code >= 400:
            raise DefinitiveTransportError(f"beeper_http_{resp.status_code}", f"Beeper rejected message list (HTTP {resp.status_code})")

        try:
            data = resp.json()
        except Exception:
            raise DefinitiveTransportError("beeper_invalid_json", "Beeper returned non-JSON message list")
        items = data.get("items") if isinstance(data, dict) else (data if isinstance(data, list) else None)
        if not isinstance(items, list):
            raise DefinitiveTransportError("beeper_invalid_messages_schema", "Beeper message list missing items array")
        return [m for m in items if isinstance(m, dict)]


class BeeperMessagingAdapter(AgentAdapter):
    """Base adapter for Beeper-Desktop-API-backed personal agents (Hark RCS, Instinct)."""

    provider_enum: Provider
    allowed_beeper_networks: tuple[str, ...]
    account_prefix: str
    agent_prefix: str
    agent_display_name: str

    def __init__(
        self,
        registry,
        credentials,
        *,
        http_transport_factory: Optional[Callable[[str], Optional[httpx.AsyncBaseTransport]]] = None,
    ):
        self.registry = registry
        self.credentials = credentials
        self._http_transport_factory = http_transport_factory

    def _get_transport(self, account_id: str) -> Optional[BeeperDesktopTransport]:
        acc = self.registry.get_account(account_id)
        if not acc or not acc.credential_ref:
            return None
        cred = self.credentials.get(acc.credential_ref)
        if not isinstance(cred, dict):
            return None
        url = cred.get("beeper_url") or DEFAULT_BEEPER_API_URL
        token = cred.get("beeper_token")
        chat_id = cred.get("chat_id")
        if not (url and token and chat_id):
            return None
        try:
            canonical = canonicalize_bridge_url(url)
        except SecurityValidationError:
            return None
        ht = self._http_transport_factory(canonical) if self._http_transport_factory else None
        return BeeperDesktopTransport(
            canonical,
            token,
            chat_id,
            expected_account_id=cred.get("beeper_account_id"),
            expected_sender_id=cred.get("expected_sender_id"),
            allowed_networks=self.allowed_beeper_networks,
            http_transport=ht,
        )

    async def discover_accounts(self):
        return self.registry.list_accounts(self.provider_enum)

    async def authenticate(self, request: AuthRequest) -> AuthResult:
        creds_in = dict(request.credentials or {})
        url_raw = creds_in.get("beeper_url") or DEFAULT_BEEPER_API_URL
        token = creds_in.get("beeper_token")
        chat_id = creds_in.get("chat_id")
        beeper_acct_id = creds_in.get("beeper_account_id")
        expected_sender_id = creds_in.get("expected_sender_id")

        if not (isinstance(token, str) and token.strip() and isinstance(chat_id, str) and chat_id.strip()):
            return AuthResult(
                success=False,
                provider=self.provider_enum,
                error_code="missing_credentials",
                error=f"Provide beeper_token and chat_id (plus optional beeper_url, default {DEFAULT_BEEPER_API_URL}).",
                requires_interaction=True,
                interaction_hint="Enable Beeper Desktop API in Beeper Settings -> Developers and provide your token and target chatID.",
            )
        try:
            canonical_url = canonicalize_bridge_url(url_raw)
        except SecurityValidationError as exc:
            return AuthResult(
                success=False,
                provider=self.provider_enum,
                error_code=exc.code,
                error=exc.message,
                requires_interaction=True,
            )

        chat_id = chat_id.strip()
        binding_id = f"{self.provider_enum.value}:beeper:{canonical_url.lower()}|{chat_id}"
        if self.registry.get_account_by_binding(binding_id) is not None:
            return AuthResult(
                success=False,
                provider=self.provider_enum,
                error_code="duplicate_binding",
                error=f"This Beeper chat ({chat_id}) is already bound to another {self.provider_enum.value} account.",
            )

        account_id = self.registry.new_id(self.account_prefix)
        cred_ref = f"{self.provider_enum.value}:{account_id}"
        self.credentials.put(
            cred_ref,
            {
                "alias": request.alias,
                "beeper_url": canonical_url,
                "beeper_token": token.strip(),
                "chat_id": chat_id,
                "beeper_account_id": beeper_acct_id,
                "expected_sender_id": expected_sender_id,
                "verification_status": VerificationState.CONFIGURED.value,
            },
        )
        identity = AccountIdentity(
            account_id=account_id,
            provider=self.provider_enum,
            alias=request.alias,
            display_name=request.alias,
            credential_ref=cred_ref,
            verification_status=VerificationState.CONFIGURED.value,
            binding_id=binding_id,
            bridge_instance_id=canonical_url,
        )
        try:
            self.registry.upsert_account(identity)
        except DuplicateBindingError as exc:
            self.credentials.delete(cred_ref)
            return AuthResult(success=False, provider=self.provider_enum, error_code="duplicate_binding", error=str(exc))

        agent_id = self.registry.new_id(self.agent_prefix)
        self.registry.upsert_agent(
            AgentIdentity(
                agent_id=agent_id,
                provider=self.provider_enum,
                account_id=account_id,
                native_agent_id=chat_id,
                display_name=request.alias or self.agent_display_name,
            )
        )

        vres = await self.verify_account(account_id, run_challenge=False)
        updated = self.registry.get_account(account_id) or identity
        return AuthResult(
            success=True,
            account_id=account_id,
            provider=self.provider_enum,
            identity=updated,
            verified=vres.verified,
            error_code=vres.error_code,
            requires_interaction=not vres.verified,
            interaction_hint=vres.error_message if not vres.verified else None,
        )

    async def verify_account(
        self,
        account_id: str,
        *,
        run_challenge: bool = False,
        challenge_timeout_s: int = 30,
    ) -> VerifyResult:
        acc = self.registry.get_account(account_id)
        if not acc:
            return VerifyResult(
                account_id=account_id,
                provider=self.provider_enum,
                verified=False,
                verification_status=VerificationState.REVOKED.value,
                error_code="account_not_found",
                error_message="Account not found",
            )
        t = self._get_transport(account_id)
        if t is None:
            return VerifyResult(
                account_id=account_id,
                provider=self.provider_enum,
                verified=False,
                verification_status=VerificationState.REGISTERED.value,
                binding_id=acc.binding_id,
                error_code="incomplete_binding",
                error_message="Account lacks complete Beeper Desktop API binding",
            )

        try:
            chat_info = await t.verify_chat(timeout=10.0)
        except DefinitiveTransportError as exc:
            new_state = VerificationState.REVOKED.value if exc.revoked else VerificationState.DEGRADED.value
            self.registry.update_account_verification(account_id, new_state, evidence={"error_code": exc.code})
            return VerifyResult(
                account_id=account_id,
                provider=self.provider_enum,
                verified=False,
                verification_status=new_state,
                binding_id=acc.binding_id,
                error_code=exc.code,
                error_message=exc.message,
            )
        except IndeterminateTransportError as exc:
            self.registry.update_account_verification(account_id, VerificationState.DEGRADED.value, evidence={"error_code": exc.code})
            return VerifyResult(
                account_id=account_id,
                provider=self.provider_enum,
                verified=False,
                verification_status=VerificationState.DEGRADED.value,
                binding_id=acc.binding_id,
                error_code=exc.code,
                error_message=exc.message,
            )

        # Lock observed beeper_account_id into credentials if not already pinned
        if chat_info.get("account_id") and acc.credential_ref:
            cred = self.credentials.get(acc.credential_ref)
            if isinstance(cred, dict) and not cred.get("beeper_account_id"):
                self.credentials.put(acc.credential_ref, {**cred, "beeper_account_id": chat_info["account_id"]})

        now = datetime.now(timezone.utc)
        evidence = {**chat_info, "verified_at": now.isoformat()}
        self.registry.update_account_verification(
            account_id,
            VerificationState.SUBSCRIPTION_VERIFIED.value,
            verified_at=now,
            evidence=evidence,
        )

        if not run_challenge:
            return VerifyResult(
                account_id=account_id,
                provider=self.provider_enum,
                verified=True,
                verification_status=VerificationState.SUBSCRIPTION_VERIFIED.value,
                binding_id=acc.binding_id,
                details=evidence,
            )

        agents = await self.discover_agents(account_id)
        agent_id = agents[0].agent_id
        token = self.registry.new_id("bqual-")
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
            evidence.update({"challenge_token": token, "challenge_request_id": receipt.local_request_id, "challenge_verified": True})
            self.registry.update_account_verification(
                account_id,
                VerificationState.AGENT_RESPONSE_VERIFIED.value,
                verified_at=datetime.now(timezone.utc),
                evidence=evidence,
            )
            return VerifyResult(
                account_id=account_id,
                provider=self.provider_enum,
                verified=True,
                verification_status=VerificationState.AGENT_RESPONSE_VERIFIED.value,
                binding_id=acc.binding_id,
                challenge_request_id=receipt.local_request_id,
                challenge_reply=receipt.reply,
                details=evidence,
            )

        err_code = "challenge_token_mismatch" if got_reply else (receipt.error_code or "challenge_no_reply")
        err_msg = (
            "Agent replied, but response did not contain the expected qualification token"
            if got_reply
            else (receipt.error_message or "Beeper chat verified, but no agent reply observed within timeout")
        )
        return VerifyResult(
            account_id=account_id,
            provider=self.provider_enum,
            verified=False,
            verification_status=VerificationState.SUBSCRIPTION_VERIFIED.value,
            binding_id=acc.binding_id,
            challenge_request_id=receipt.local_request_id,
            challenge_reply=receipt.reply if got_reply else None,
            error_code=err_code,
            error_message=err_msg,
            details={**evidence, "challenge_token": token, "challenge_verified": False},
        )

    async def discover_agents(self, account_id: str):
        ags = self.registry.list_agents(account_id)
        if not ags:
            aid = self.registry.new_id(self.agent_prefix)
            ag = AgentIdentity(agent_id=aid, provider=self.provider_enum, account_id=account_id, display_name=self.agent_display_name)
            self.registry.upsert_agent(ag)
            return [ag]
        return ags

    async def health(self, agent_id: str) -> AgentHealth:
        ag = self.registry.get_agent(agent_id)
        if not ag:
            return AgentHealth(agent_id=agent_id, provider=self.provider_enum, account_id="", connected=False, status="not_found")
        acc = self.registry.get_account(ag.account_id)
        if not acc:
            return AgentHealth(agent_id=agent_id, provider=self.provider_enum, account_id=ag.account_id, connected=False, status="not_enrolled")
        t = self._get_transport(ag.account_id)
        if t is None:
            return AgentHealth(agent_id=agent_id, provider=self.provider_enum, account_id=ag.account_id, connected=False, status=acc.verification_status)
        try:
            info = await t.verify_chat(timeout=8.0)
        except DefinitiveTransportError as exc:
            st = VerificationState.REVOKED.value if exc.revoked else VerificationState.DEGRADED.value
            return AgentHealth(agent_id=agent_id, provider=self.provider_enum, account_id=ag.account_id, connected=False, status=st, last_seen=acc.verified_at, details={"error_code": exc.code})
        except IndeterminateTransportError as exc:
            return AgentHealth(agent_id=agent_id, provider=self.provider_enum, account_id=ag.account_id, connected=False, status=VerificationState.DEGRADED.value, last_seen=acc.verified_at, details={"error_code": exc.code})
        is_verified = acc.verification_status in VERIFIED_DISPATCH_STATES
        return AgentHealth(
            agent_id=agent_id,
            provider=self.provider_enum,
            account_id=ag.account_id,
            connected=is_verified,
            status=acc.verification_status,
            last_seen=acc.verified_at,
            details=info,
        )

    async def send(self, request: SendRequest) -> SendReceipt:
        ag = self.registry.get_agent(request.agent_id)
        if not ag:
            raise ValueError(f"unknown agent {request.agent_id}")
        acc = self.registry.get_account(ag.account_id)
        if not acc:
            raise ValueError(f"unknown account {ag.account_id}")
        t = self._get_transport(ag.account_id)
        chat_id = t.chat_id if t else ""
        fp = _beeper_fingerprint(request.agent_id, chat_id, request.content, request.correlation_id)

        existing_op = None
        if request.idempotency_key:
            existing_op = self.registry.get_operation_by_idempotency(ag.account_id, request.idempotency_key)
            if existing_op is not None:
                if existing_op.get("request_fingerprint") and existing_op["request_fingerprint"] != fp:
                    code, msg = sanitize_error("idempotency_conflict", "idempotency_key already used for a different request")
                    return SendReceipt(
                        local_request_id=existing_op["local_request_id"],
                        provider=self.provider_enum,
                        account_id=ag.account_id,
                        agent_id=request.agent_id,
                        conversation_id=chat_id,
                        idempotency_key=request.idempotency_key,
                        accepted=False,
                        status=OperationStatus.REJECTED_BEFORE_DISPATCH.value,
                        error_code=code,
                        error_message=msg,
                    )
                if existing_op["status"] == OperationStatus.INDETERMINATE_DELIVERY.value:
                    code, msg = sanitize_error(
                        "indeterminate_reconciliation_required",
                        "Prior Beeper send is indeterminate; inspect/reconcile or abandon locally before retrying.",
                    )
                    return SendReceipt(
                        local_request_id=existing_op["local_request_id"],
                        provider=self.provider_enum,
                        account_id=ag.account_id,
                        agent_id=request.agent_id,
                        conversation_id=chat_id,
                        idempotency_key=request.idempotency_key,
                        accepted=False,
                        status=OperationStatus.INDETERMINATE_DELIVERY.value,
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
                        provider=self.provider_enum,
                        account_id=ag.account_id,
                        agent_id=request.agent_id,
                        conversation_id=chat_id,
                        bridge_request_id=existing_op.get("bridge_request_id"),
                        native_message_id=existing_op.get("native_message_id"),
                        idempotency_key=request.idempotency_key,
                        accepted=True,
                        provider_acknowledged=True,
                        queued=existing_op["status"] == OperationStatus.QUEUED_BY_BRIDGE.value,
                        status=existing_op["status"],
                        reply=existing_op.get("reply_text"),
                    )

        local_id = self.registry.new_id("req-")
        effective_idem = request.idempotency_key or f"{ag.account_id}:{local_id}"

        if request.attachments:
            code, msg = sanitize_error("attachments_unsupported", f"Attachments are not supported by {self.provider_enum.value}")
            self.registry.record_operation(
                local_id, self.provider_enum.value, ag.account_id, request.agent_id, None, chat_id,
                OperationStatus.UNSUPPORTED.value, idempotency_key=effective_idem, request_fingerprint=fp,
                correlation_id=request.correlation_id, error_code=code, error_message=msg,
            )
            return SendReceipt(
                local_request_id=local_id,
                provider=self.provider_enum,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=chat_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.UNSUPPORTED.value,
                error_code=code,
                error_message=msg,
            )

        if t is None or (acc.verification_status not in VERIFIED_DISPATCH_STATES and not request.qualification_mode):
            code, msg = sanitize_error("account_unverified", f"Account is in '{acc.verification_status}' state; verify binding first.")
            self.registry.record_operation(
                local_id, self.provider_enum.value, ag.account_id, request.agent_id, None, chat_id,
                OperationStatus.REJECTED_BEFORE_DISPATCH.value, idempotency_key=effective_idem, request_fingerprint=fp,
                correlation_id=request.correlation_id, error_code=code, error_message=msg,
            )
            return SendReceipt(
                local_request_id=local_id,
                provider=self.provider_enum,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=chat_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.REJECTED_BEFORE_DISPATCH.value,
                error_code=code,
                error_message=msg,
            )

        # Atomic transactional admission reservation (STS-R9-005)
        admitted, blocking = self.registry.admit_operation_atomic(
            local_id,
            self.provider_enum.value,
            ag.account_id,
            request.agent_id,
            chat_id,
            idempotency_key=effective_idem,
            request_fingerprint=fp,
            correlation_id=request.correlation_id,
            allow_override_unresolved=request.allow_override_unresolved,
        )
        if not admitted and blocking is not None:
            code, msg = sanitize_error(
                "conversation_has_unresolved_operation",
                f"Chat already has an unresolved operation ({blocking['local_request_id']}); reconcile or abandon locally before sending another.",
            )
            return SendReceipt(
                local_request_id=local_id,
                provider=self.provider_enum,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=chat_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.REJECTED_BEFORE_DISPATCH.value,
                error_code=code,
                error_message=msg,
            )

        # Fail-closed baseline snapshot of existing message IDs & newest timestamp before sending (STS-R9-005)
        try:
            existing_msgs = await t.list_messages(limit=50, timeout=10.0)
            baseline_ids = sorted({str(m["id"]) for m in existing_msgs if isinstance(m.get("id"), str) and m["id"].strip()})
            timestamps = [str(m["timestamp"]) for m in existing_msgs if isinstance(m.get("timestamp"), str) and m["timestamp"].strip()]
            baseline_ts = max(timestamps) if timestamps else None
        except Exception:
            code, msg = sanitize_error("baseline_unavailable", "Could not establish Beeper chat baseline before dispatch")
            self.registry.update_operation_status(local_id, OperationStatus.REJECTED_BEFORE_DISPATCH.value, error_code=code, error_message=msg)
            return SendReceipt(
                local_request_id=local_id,
                provider=self.provider_enum,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=chat_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.REJECTED_BEFORE_DISPATCH.value,
                error_code=code,
                error_message=msg,
            )

        try:
            ack = await t.send_message(request.content, timeout=request.timeout_s)
        except DefinitiveTransportError as exc:
            code, msg = sanitize_error(exc.code, exc.message)
            st = OperationStatus.REVOKED.value if exc.revoked else OperationStatus.DEFINITIVELY_FAILED.value
            if exc.revoked:
                self.registry.update_account_verification(ag.account_id, VerificationState.REVOKED.value)
            self.registry.update_operation_status(local_id, st, error_code=code, error_message=msg)
            return SendReceipt(
                local_request_id=local_id,
                provider=self.provider_enum,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=chat_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=st,
                error_code=code,
                error_message=msg,
            )
        except IndeterminateTransportError as exc:
            code, msg = sanitize_error(exc.code, exc.message)
            self.registry.update_operation_status(local_id, OperationStatus.INDETERMINATE_DELIVERY.value, error_code=code, error_message=msg)
            return SendReceipt(
                local_request_id=local_id,
                provider=self.provider_enum,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=chat_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.INDETERMINATE_DELIVERY.value,
                error_code=code,
                error_message=msg,
            )

        pending_id = ack["pendingMessageID"]
        # Beeper POST returns pendingMessageID (queued by Beeper, NOT yet network-delivered)
        meta_blob = {"baseline_ids": baseline_ids, "baseline_ts": baseline_ts, "resolved_outbound_id": None}
        updated = self.registry.update_operation_status(
            local_id,
            OperationStatus.QUEUED_BY_BRIDGE.value,
            bridge_request_id=pending_id,
            bridge_event_id=json.dumps(meta_blob),
            delivery_status="beeper_pending",
            reply_status="pending",
        )
        if not updated:
            code, msg = sanitize_error("account_deleted", "Account deleted during in-flight dispatch")
            return SendReceipt(
                local_request_id=local_id,
                provider=self.provider_enum,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=chat_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.REVOKED.value,
                error_code=code,
                error_message=msg,
            )

        receipt = SendReceipt(
            local_request_id=local_id,
            provider=self.provider_enum,
            account_id=ag.account_id,
            agent_id=request.agent_id,
            conversation_id=chat_id,
            bridge_request_id=pending_id,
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
            receipt.native_message_id = waited.native_message_id
            receipt.queued = waited.status == OperationStatus.QUEUED_BY_BRIDGE.value
            receipt.observed_activation = waited.status in (
                OperationStatus.DELIVERY_OBSERVED.value,
                OperationStatus.RESPONSE_RECEIVED.value,
            )
            if waited.error_code:
                receipt.error_code = waited.error_code
                receipt.error_message = waited.error_message
        return receipt

    async def get_result(
        self,
        agent_id: str,
        local_request_id: str,
        *,
        request_timeout_s: float = 20.0,
    ) -> OperationResult:
        ag = self.registry.get_agent(agent_id)
        if not ag:
            raise ValueError(f"unknown agent {agent_id}")
        op = self.registry.get_operation(local_request_id)
        if not op or op["account_id"] != ag.account_id or op["agent_id"] != agent_id:
            raise PermissionError("unknown or unauthorized operation")

        correlation_strength: Optional[str] = None
        if op["status"] in (OperationStatus.QUEUED_BY_BRIDGE.value, OperationStatus.DELIVERY_OBSERVED.value):
            t = self._get_transport(ag.account_id)
            if t is not None:
                # Revalidate bound chat identity on provider-facing reads (STS-R9-005)
                try:
                    await t.verify_chat(timeout=min(8.0, request_timeout_s))
                except (DefinitiveTransportError, IndeterminateTransportError) as exc:
                    code, msg = sanitize_error(exc.code, exc.message)
                    return OperationResult(
                        local_request_id=local_request_id,
                        provider=self.provider_enum,
                        account_id=ag.account_id,
                        agent_id=agent_id,
                        status=op["status"],
                        error_code=code,
                        error_message=msg,
                    )

                # Fail closed if persisted baseline metadata is missing or malformed (STS-R9-005)
                try:
                    meta = json.loads(op.get("bridge_event_id") or "")
                    if not isinstance(meta, dict) or not isinstance(meta.get("baseline_ids"), list):
                        raise ValueError("malformed_baseline")
                    baseline_ids = set(meta["baseline_ids"])
                    baseline_ts = meta.get("baseline_ts")
                    outbound_confirmed_id = meta.get("resolved_outbound_id")
                except Exception:
                    code, msg = sanitize_error("malformed_baseline", "Persisted Beeper correlation baseline is missing or corrupt")
                    return OperationResult(
                        local_request_id=local_request_id,
                        provider=self.provider_enum,
                        account_id=ag.account_id,
                        agent_id=agent_id,
                        status=op["status"],
                        error_code=code,
                        error_message=msg,
                    )

                # 1. Resolve documented Beeper message status (PENDING|SUCCESS|FAIL_RETRIABLE|FAIL_PERMANENT) (STS-R9-004)
                if op["status"] == OperationStatus.QUEUED_BY_BRIDGE.value and op.get("bridge_request_id"):
                    sent_obj = await t.get_message(op["bridge_request_id"], timeout=min(5.0, request_timeout_s))
                    if isinstance(sent_obj, dict):
                        if sent_obj.get("chatID") is not None and sent_obj["chatID"] != t.chat_id:
                            sent_obj = None
                    if isinstance(sent_obj, dict):
                        b_status = str(sent_obj.get("status") or "").upper()
                        if b_status == "SUCCESS":
                            final_out_id = sent_obj.get("id")
                            if isinstance(final_out_id, str) and final_out_id.strip():
                                outbound_confirmed_id = final_out_id.strip()
                                meta["resolved_outbound_id"] = outbound_confirmed_id
                            self.registry.update_operation_status(
                                local_request_id,
                                OperationStatus.DELIVERY_OBSERVED.value,
                                bridge_event_id=json.dumps(meta),
                                delivery_status="beeper_sent_success",
                            )
                            op = self.registry.get_operation(local_request_id) or op
                        elif b_status == "FAIL_PERMANENT":
                            code, msg = sanitize_error("beeper_send_failed_permanent", "Beeper reported permanent outbound send failure")
                            self.registry.update_operation_status(
                                local_request_id,
                                OperationStatus.DEFINITIVELY_FAILED.value,
                                delivery_status="beeper_fail_permanent",
                                error_code=code,
                                error_message=msg,
                            )
                            op = self.registry.get_operation(local_request_id) or op
                        elif b_status == "FAIL_RETRIABLE":
                            self.registry.update_operation_status(
                                local_request_id,
                                OperationStatus.QUEUED_BY_BRIDGE.value,
                                delivery_status="beeper_fail_retriable",
                            )
                            op = self.registry.get_operation(local_request_id) or op
                        # PENDING or absent status MUST NOT promote to delivery_observed!

                # 2. Poll chat messages for verified inbound reply (only if not permanently failed)
                if op["status"] in (OperationStatus.QUEUED_BY_BRIDGE.value, OperationStatus.DELIVERY_OBSERVED.value):
                    sequential_ambiguous = self.registry.has_ambiguity_hazard(
                        self.provider_enum.value,
                        ag.account_id,
                        op.get("conversation_id"),
                        exclude_local_request_id=local_request_id,
                    )
                    try:
                        msgs = await t.list_messages(limit=50, timeout=request_timeout_s)
                        for m in msgs:
                            mid = m.get("id")
                            if not isinstance(mid, str) or not mid.strip():
                                continue
                            mid = mid.strip()
                            if mid in baseline_ids:
                                continue
                            if baseline_ts and isinstance(m.get("timestamp"), str) and m["timestamp"] <= baseline_ts:
                                continue
                            if m.get("isSender") is not False:
                                continue
                            if m.get("chatID") is not None and m["chatID"] != t.chat_id:
                                continue
                            if t.expected_account_id and m.get("accountID") is not None and m["accountID"] != t.expected_account_id:
                                continue
                            if t.expected_sender_id and m.get("senderID") != t.expected_sender_id:
                                continue
                            if m.get("proactive"):
                                continue
                            text = m.get("text")
                            if not isinstance(text, str) or not text.strip():
                                continue
                            reply_to = m.get("replyToMessageID")
                            valid_refs = {x for x in (op.get("bridge_request_id"), outbound_confirmed_id) if x}
                            corr_tok = op.get("correlation_id")
                            if reply_to:
                                if reply_to not in valid_refs:
                                    continue
                                strength = "native_reply_ref"
                            elif corr_tok and corr_tok in text:
                                strength = "correlation_token_match"
                            elif sequential_ambiguous:
                                # STS-R10-005: After an unresolved-operation override, unreferenced
                                # sequential replies MUST NOT be claimed as definitively correlated.
                                correlation_strength = "ambiguous_after_override"
                                return OperationResult(
                                    local_request_id=local_request_id,
                                    provider=self.provider_enum,
                                    account_id=ag.account_id,
                                    agent_id=agent_id,
                                    status=op["status"],
                                    bridge_request_id=op.get("bridge_request_id"),
                                    conversation_id=op.get("conversation_id"),
                                    correlation_id=op.get("correlation_id"),
                                    delivery_status=op.get("delivery_status"),
                                    reply_status="ambiguous",
                                    reply=None,
                                    correlation_strength=correlation_strength,
                                    error_code="ambiguous_sequential_response",
                                    error_message=(
                                        "Observed an unreferenced reply after an unresolved-operation override; "
                                        "cannot definitively attribute without replyToMessageID or correlation token"
                                    ),
                                )
                            else:
                                strength = "inferred_sequential"
                            claimed = self.registry.complete_operation_response_atomic(
                                local_request_id,
                                ag.account_id,
                                text,
                                native_message_id=mid,
                                expected_statuses=(
                                    OperationStatus.QUEUED_BY_BRIDGE.value,
                                    OperationStatus.DELIVERY_OBSERVED.value,
                                ),
                            )
                            if claimed:
                                correlation_strength = strength
                                meta["correlation_strength"] = strength
                                self.registry.update_operation_status(
                                    local_request_id,
                                    OperationStatus.RESPONSE_RECEIVED.value,
                                    bridge_event_id=json.dumps(meta),
                                    expected_statuses=(OperationStatus.RESPONSE_RECEIVED.value,),
                                )
                                op = self.registry.get_operation(local_request_id) or op
                                break
                    except Exception:
                        pass

        if correlation_strength is None and op.get("bridge_event_id"):
            try:
                correlation_strength = json.loads(op["bridge_event_id"]).get("correlation_strength")
            except Exception:
                pass

        return OperationResult(
            local_request_id=local_request_id,
            provider=self.provider_enum,
            account_id=ag.account_id,
            agent_id=agent_id,
            status=op["status"],
            bridge_request_id=op.get("bridge_request_id"),
            native_message_id=op.get("native_message_id"),
            conversation_id=op.get("conversation_id"),
            correlation_id=op.get("correlation_id"),
            delivery_status=op.get("delivery_status"),
            reply_status=op.get("reply_status"),
            reply=op.get("reply_text"),
            correlation_strength=correlation_strength,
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
        last = await self.get_result(agent_id, local_request_id, request_timeout_s=max(0.05, deadline - time.monotonic()))
        while last.status not in terminal:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            await asyncio.sleep(min(poll_interval_s, remaining))
            rem = deadline - time.monotonic()
            if rem <= 0:
                break
            last = await self.get_result(agent_id, local_request_id, request_timeout_s=rem)
        if last.status not in terminal and not last.error_code:
            last.error_code = "wait_timeout"
            last.error_message = f"No Beeper reply observed within {timeout_s}s"
        return last

    async def history(self, request: HistoryRequest) -> MessagePage:
        ag = self.registry.get_agent(request.agent_id)
        if not ag:
            raise ValueError(f"unknown agent {request.agent_id}")
        t = self._get_transport(ag.account_id)
        if t is None:
            raise NotImplementedError("history requires configured Beeper Desktop API binding")
        # Revalidate bound chat identity before reading history (STS-R9-005)
        try:
            await t.verify_chat(timeout=10.0)
        except (DefinitiveTransportError, IndeterminateTransportError) as exc:
            raise PermissionError(f"{exc.code}: {exc.message}")
        raw = await t.list_messages(limit=request.limit)
        msgs = [
            Message(
                message_id=str(m.get("id") or self.registry.new_id("msg-")),
                conversation_id=t.chat_id,
                agent_id=request.agent_id,
                account_id=ag.account_id,
                provider=self.provider_enum,
                role="user" if m.get("isSender") else "agent",
                content=str(m.get("text", "")),
                native_message_id=str(m["id"]) if isinstance(m.get("id"), str) else None,
            )
            for m in raw
        ]
        return MessagePage(messages=msgs)
