"""Google GenAI Interactions API / Managed Agents (Antigravity) adapter.

Architecturally distinct from Gemini Spark (consumer Connected App OAuth/MCP).
Uses Google's official `google-genai` Python SDK (v1beta) via lazy import with
dependency injection (`client_factory`) for hermetic testing.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import hashlib
import json
import re
import time
from typing import Any, Callable, Optional

from ..models import (
    AccountIdentity,
    AgentHealth,
    AgentIdentity,
    AuthRequest,
    AuthResult,
    Capability,
    CapabilityManifest,
    ConversationIdentity,
    ConversationPage,
    ConversationRequest,
    NativeOperationRequest,
    NativeOperationResult,
    OperationResult,
    OperationStatus,
    Provider,
    QualificationStatus,
    SendReceipt,
    SendRequest,
    SupportLevel,
    VerificationState,
    VerifyResult,
)
from ..registry import DuplicateBindingError
from ..security import sanitize_error
from .base import AgentAdapter

DEFAULT_MANAGED_AGENT = "antigravity-preview-09-2026"
DEFAULT_API_VERSION = "v1beta"
_RESERVED_CUSTOM_AGENT_PREFIXES = ("google-", "gemini-", "antigravity-")
_AGENT_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:/-]{1,127}$")


class GoogleGenAISDKUnavailableError(RuntimeError):
    """Raised when the optional google-genai SDK package is not installed."""


def _default_genai_client_factory(cred: dict[str, Any]) -> Any:
    """Lazy-import google-genai SDK and construct a v1beta Client."""
    try:
        from google import genai  # type: ignore[import-not-found]
    except ImportError as exc:
        raise GoogleGenAISDKUnavailableError(
            "The optional 'google-genai' SDK is not installed. Install with: pip install 'stratosphere[genai]'"
        ) from exc

    api_key = str(cred.get("api_key") or "").strip()
    api_version = str(cred.get("api_version") or DEFAULT_API_VERSION).strip() or DEFAULT_API_VERSION
    if not api_key:
        raise ValueError("Missing Google GenAI API key in CredentialStore")
    return genai.Client(api_key=api_key, http_options={"api_version": api_version})


def _fingerprint_interaction(
    agent_id: str,
    conversation_id: Optional[str],
    content: str,
    correlation_id: Optional[str],
) -> str:
    canonical = json.dumps(
        {
            "agent_id": agent_id,
            "conversation_id": conversation_id,
            "content": content,
            "correlation_id": correlation_id,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _field(obj: Any, *names: str, default: Any = None) -> Any:
    """Safely extract an attribute or dict key from an SDK response object."""
    for name in names:
        if isinstance(obj, dict) and name in obj and obj[name] is not None:
            return obj[name]
        val = getattr(obj, name, None)
        if val is not None:
            return val
    return default


def _extract_output_text(interaction: Any) -> Optional[str]:
    direct = _field(interaction, "output_text", "text")
    if isinstance(direct, str) and direct:
        return direct
    outputs = _field(interaction, "outputs")
    if isinstance(outputs, list):
        parts: list[str] = []
        for item in outputs:
            t = _field(item, "text", "output_text", "content")
            if isinstance(t, str) and t:
                parts.append(t)
        if parts:
            return "\n".join(parts)
    return None


def _normalize_remote_status(interaction: Any) -> str:
    raw = _field(interaction, "status", "state")
    if raw is None:
        # Synchronous responses that already have output_text without an explicit status are completed.
        if _extract_output_text(interaction) is not None:
            return "completed"
        return "in_progress"
    s = str(raw).strip().lower()
    if s in ("completed", "complete", "succeeded", "success", "done"):
        return "completed"
    if s in ("cancelled", "canceled"):
        return "cancelled"
    if s in ("failed", "failure", "error"):
        return "failed"
    if s in ("in_progress", "running", "pending", "queued", "processing", "started"):
        return "in_progress"
    return s


def _extract_safe_metadata(interaction: Any, *, google_agent_id: str) -> dict[str, Any]:
    meta: dict[str, Any] = {"google_agent_id": google_agent_id}
    usage = _field(interaction, "usage", "usage_metadata")
    if isinstance(usage, dict):
        meta["usage"] = usage
    elif usage is not None and hasattr(usage, "model_dump"):
        try:
            meta["usage"] = usage.model_dump()
        except Exception:
            pass
    model = _field(interaction, "model")
    if isinstance(model, str) and model:
        meta["model"] = model
    created_at = _field(interaction, "created_at", "create_time")
    if created_at is not None:
        meta["remote_created_at"] = str(created_at)
    return meta


def _classify_provider_error(exc: Exception, *, stage: str) -> tuple[str, str, bool]:
    """Classify a Google GenAI SDK / transport exception into (error_code, sanitized_message, indeterminate).

    Never includes raw API keys or secrets in the returned message.
    """
    if isinstance(exc, GoogleGenAISDKUnavailableError):
        code, msg = sanitize_error("google_genai_sdk_not_installed", str(exc))
        return code, msg, False

    status_code = getattr(exc, "status_code", None) or getattr(exc, "code", None)
    text_l = f"{exc.__class__.__name__}: {exc}".lower()

    if isinstance(exc, (TimeoutError, asyncio.TimeoutError, ConnectionError)) or any(
        tok in text_l for tok in ("timeout", "timed out", "connection reset", "connection aborted", "broken pipe")
    ):
        code, msg = sanitize_error(
            "indeterminate_execution_state",
            f"Ambiguous transport timeout/interruption during {stage}; remote execution state is unknown.",
        )
        return code, msg, True

    if status_code in (401, 403) or any(
        tok in text_l for tok in ("api key not valid", "invalid api key", "unauthenticated", "permission denied", "unauthorized")
    ):
        if any(tok in text_l for tok in ("preview", "agent", "allowlist", "not enabled", "access to agent")):
            code, msg = sanitize_error(
                "agent_access_unavailable",
                "Configured Google managed agent is unavailable or not enabled for this account.",
            )
            return code, msg, False
        code, msg = sanitize_error("invalid_credentials", "Google GenAI rejected credentials (authentication/permission error).")
        return code, msg, False

    if status_code == 404 or any(
        tok in text_l for tok in ("agent not found", "unknown agent", "preview agent", "model not found")
    ):
        code, msg = sanitize_error(
            "agent_access_unavailable",
            "Configured Google managed agent was not found or is unavailable.",
        )
        return code, msg, False

    if any(tok in text_l for tok in ("environment", "sandbox", "provision")):
        code, msg = sanitize_error(
            "environment_provisioning_failed",
            "Failed to provision or attach remote Google execution environment.",
        )
        return code, msg, False

    if isinstance(status_code, int) and status_code >= 500:
        code, msg = sanitize_error(
            "indeterminate_execution_state",
            f"Google GenAI server error (HTTP {status_code}) during {stage}; remote execution state is indeterminate.",
        )
        return code, msg, True

    fallback_code = {
        "create": "interaction_create_failed",
        "poll": "polling_failed",
        "cancel": "cancellation_failed",
        "verify": "verification_failed",
    }.get(stage, "interaction_error")
    code, msg = sanitize_error(fallback_code, f"Google GenAI request failed during {stage} ({exc.__class__.__name__}).")
    return code, msg, False


def _call_interaction_get(interactions_api: Any, interaction_id: str) -> Any:
    try:
        return interactions_api.get(id=interaction_id)
    except TypeError:
        return interactions_api.get(interaction_id)


def _call_interaction_cancel(interactions_api: Any, interaction_id: str) -> Any:
    try:
        return interactions_api.cancel(id=interaction_id)
    except TypeError:
        return interactions_api.cancel(interaction_id)


class GoogleGenAIInteractionsAdapter(AgentAdapter):
    """Stratosphere adapter for Google's GenAI Interactions API & Managed Agents."""

    provider = Provider.GOOGLE_GENAI_INTERACTIONS.value

    def __init__(
        self,
        registry,
        credentials,
        *,
        client_factory: Optional[Callable[[dict[str, Any]], Any]] = None,
    ):
        self.registry = registry
        self.credentials = credentials
        self._client_factory = client_factory or _default_genai_client_factory

    def _load_cred(self, account_id: str) -> tuple[AccountIdentity, dict[str, Any]]:
        acc = self.registry.get_account(account_id)
        if not acc or acc.provider != Provider.GOOGLE_GENAI_INTERACTIONS or not acc.credential_ref:
            raise ValueError(f"unknown google-genai-interactions account {account_id}")
        cred = self.credentials.get(acc.credential_ref)
        if not isinstance(cred, dict) or not str(cred.get("api_key") or "").strip():
            raise ValueError("missing encrypted Google GenAI credentials")
        return acc, cred

    def _build_client(self, cred: dict[str, Any]) -> Any:
        return self._client_factory(cred)

    def _op_to_result(self, op: dict[str, Any]) -> OperationResult:
        meta = None
        if op.get("remote_metadata_json"):
            try:
                meta = json.loads(op["remote_metadata_json"])
            except Exception:
                meta = None
        return OperationResult(
            local_request_id=op["local_request_id"],
            provider=Provider.GOOGLE_GENAI_INTERACTIONS,
            account_id=op["account_id"],
            agent_id=op["agent_id"],
            status=op["status"],
            remote_interaction_id=op.get("remote_interaction_id"),
            remote_environment_id=op.get("remote_environment_id"),
            previous_interaction_id=op.get("previous_interaction_id"),
            remote_status=op.get("remote_status"),
            remote_metadata=meta,
            conversation_id=op.get("conversation_id"),
            correlation_id=op.get("correlation_id"),
            delivery_status=op.get("delivery_status"),
            reply_status=op.get("reply_status"),
            reply=op.get("reply_text"),
            correlation_strength="remote_interaction_id" if op.get("remote_interaction_id") else None,
            error_code=op.get("error_code"),
            error_message=op.get("error_message"),
        )

    async def discover_accounts(self) -> list[AccountIdentity]:
        return self.registry.list_accounts(Provider.GOOGLE_GENAI_INTERACTIONS)

    async def authenticate(self, request: AuthRequest) -> AuthResult:
        creds_in = dict(request.credentials or {})
        api_key = str(creds_in.get("api_key") or "").strip()
        if not api_key:
            return AuthResult(
                success=False,
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                error_code="missing_credentials",
                error="Provide api_key for Google GenAI Interactions API.",
                requires_interaction=True,
                interaction_hint="Supply a Google GenAI API key (stored encrypted in Stratosphere's CredentialStore).",
            )

        google_agent_id = str(creds_in.get("agent") or creds_in.get("google_agent_id") or DEFAULT_MANAGED_AGENT).strip()
        if not _AGENT_ID_RE.fullmatch(google_agent_id):
            return AuthResult(
                success=False,
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                error_code="invalid_agent_id",
                error="Configured Google agent identifier has invalid syntax.",
                requires_interaction=True,
            )

        api_version = str(creds_in.get("api_version") or DEFAULT_API_VERSION).strip() or DEFAULT_API_VERSION
        alias_norm = (request.alias or "antigravity").strip()
        binding_id = f"google-genai-interactions:{alias_norm.lower()}"
        if self.registry.get_account_by_binding(binding_id) is not None:
            return AuthResult(
                success=False,
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                error_code="duplicate_binding",
                error=f"A google-genai-interactions account with alias '{alias_norm}' already exists.",
            )

        account_id = self.registry.new_id("genai-")
        cred_ref = f"google-genai-interactions:{account_id}"
        stored_cred = {
            "alias": alias_norm,
            "api_key": api_key,
            "api_version": api_version,
            "default_agent": google_agent_id,
            "verification_status": VerificationState.CONFIGURED.value,
        }
        identity = AccountIdentity(
            account_id=account_id,
            provider=Provider.GOOGLE_GENAI_INTERACTIONS,
            alias=alias_norm,
            display_name=alias_norm,
            credential_ref=cred_ref,
            verification_status=VerificationState.CONFIGURED.value,
            binding_id=binding_id,
        )
        self.credentials.put(cred_ref, stored_cred)
        try:
            self.registry.upsert_account(
                identity,
                verification_evidence={
                    "api_version": api_version,
                    "default_agent": google_agent_id,
                    "live_qualified": False,
                },
            )
        except DuplicateBindingError as exc:
            self.credentials.delete(cred_ref)
            return AuthResult(
                success=False,
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                error_code="duplicate_binding",
                error=str(exc),
            )

        agent_id = self.registry.new_id("ag-")
        self.registry.upsert_agent(
            AgentIdentity(
                agent_id=agent_id,
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                account_id=account_id,
                native_agent_id=google_agent_id,
                display_name=f"{alias_norm} ({google_agent_id})",
            )
        )
        return AuthResult(
            success=True,
            account_id=account_id,
            provider=Provider.GOOGLE_GENAI_INTERACTIONS,
            identity=identity,
            verified=False,
            requires_interaction=False,
            interaction_hint=(
                f"Account configured for Google GenAI Interactions ({google_agent_id}, {api_version}). "
                "Run 'stratosphere verify <alias> --challenge' when explicitly authorized to live-qualify."
            ),
        )

    async def verify_account(
        self,
        account_id: str,
        *,
        run_challenge: bool = False,
        challenge_timeout_s: int = 30,
    ) -> VerifyResult:
        try:
            acc, cred = self._load_cred(account_id)
        except ValueError as exc:
            return VerifyResult(
                account_id=account_id,
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                verified=False,
                verification_status=VerificationState.REVOKED.value,
                error_code="account_not_found",
                error_message=str(exc),
            )

        # Verify SDK client construction locally without issuing live remote requests unless run_challenge=True.
        try:
            client = self._build_client(cred)
        except Exception as exc:
            code, msg, _indet = _classify_provider_error(exc, stage="verify")
            return VerifyResult(
                account_id=account_id,
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                verified=False,
                verification_status=VerificationState.DEGRADED.value,
                binding_id=acc.binding_id,
                error_code=code,
                error_message=msg,
            )

        has_interactions = hasattr(client, "interactions") and hasattr(client.interactions, "create")
        if not has_interactions:
            return VerifyResult(
                account_id=account_id,
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                verified=False,
                verification_status=VerificationState.DEGRADED.value,
                binding_id=acc.binding_id,
                error_code="sdk_interactions_unsupported",
                error_message="Installed google-genai client does not expose interactions.create (v1beta).",
            )

        if not run_challenge:
            return VerifyResult(
                account_id=account_id,
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                verified=False,
                verification_status=acc.verification_status,
                binding_id=acc.binding_id,
                details={
                    "sdk_client_ready": True,
                    "api_version": cred.get("api_version") or DEFAULT_API_VERSION,
                    "default_agent": cred.get("default_agent") or DEFAULT_MANAGED_AGENT,
                    "live_qualified": acc.verification_status == VerificationState.AGENT_RESPONSE_VERIFIED.value,
                },
            )

        agents = await self.discover_agents(account_id)
        agent_id = agents[0].agent_id
        token = self.registry.new_id("gqual-")
        receipt = await self.send(
            SendRequest(
                agent_id=agent_id,
                content=f"Stratosphere qualification check [{token}]: reply with {token}",
                correlation_id=token,
                wait=True,
                timeout_s=challenge_timeout_s,
                qualification_mode=True,
            )
        )
        got_reply = (
            receipt.status == OperationStatus.RESPONSE_RECEIVED.value
            and isinstance(receipt.reply, str)
            and token in receipt.reply
        )
        if got_reply:
            now = datetime.now(timezone.utc)
            ev = {
                "challenge_token": token,
                "challenge_request_id": receipt.local_request_id,
                "remote_interaction_id": receipt.remote_interaction_id,
                "remote_environment_id": receipt.remote_environment_id,
                "challenge_verified": True,
            }
            self.registry.update_account_verification(
                account_id,
                VerificationState.AGENT_RESPONSE_VERIFIED.value,
                verified_at=now,
                evidence=ev,
            )
            return VerifyResult(
                account_id=account_id,
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                verified=True,
                verification_status=VerificationState.AGENT_RESPONSE_VERIFIED.value,
                binding_id=acc.binding_id,
                challenge_request_id=receipt.local_request_id,
                challenge_reply=receipt.reply,
                details=ev,
            )

        return VerifyResult(
            account_id=account_id,
            provider=Provider.GOOGLE_GENAI_INTERACTIONS,
            verified=False,
            verification_status=acc.verification_status,
            binding_id=acc.binding_id,
            challenge_request_id=receipt.local_request_id,
            challenge_reply=receipt.reply,
            error_code=receipt.error_code or "challenge_failed",
            error_message=receipt.error_message or "Managed agent did not return expected qualification token",
        )

    async def discover_agents(self, account_id: str) -> list[AgentIdentity]:
        ags = self.registry.list_agents(account_id)
        if not ags:
            acc, cred = self._load_cred(account_id)
            google_agent_id = str(cred.get("default_agent") or DEFAULT_MANAGED_AGENT)
            ag = AgentIdentity(
                agent_id=self.registry.new_id("ag-"),
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                account_id=account_id,
                native_agent_id=google_agent_id,
                display_name=f"{acc.alias or account_id} ({google_agent_id})",
            )
            self.registry.upsert_agent(ag)
            return [ag]
        return ags

    async def capabilities(self, agent_id: str) -> CapabilityManifest:
        ag = self.registry.get_agent(agent_id)
        acc = self.registry.get_account(ag.account_id) if ag else None
        q = (
            QualificationStatus.VERIFIED_LIVE
            if (acc and acc.verification_status == VerificationState.AGENT_RESPONSE_VERIFIED.value)
            else QualificationStatus.IMPLEMENTED_NOT_LIVE
        )
        return CapabilityManifest(
            provider=Provider.GOOGLE_GENAI_INTERACTIONS,
            agent_id=agent_id,
            capabilities=[
                Capability(name="send_message", support=SupportLevel.NATIVE, qualification=q, notes="Google GenAI Interactions API (v1beta) remote managed agent execution."),
                Capability(name="response_retrieval", support=SupportLevel.NATIVE, qualification=q, notes="Polls interactions.get(id) for background and stateful executions."),
                Capability(name="stateful_continuation", support=SupportLevel.NATIVE, qualification=q, notes="Reuses previous_interaction_id and remote environment_id per Stratosphere conversation."),
                Capability(name="cancel", support=SupportLevel.NATIVE, qualification=q, notes="Cancels eligible background interactions when exposed by the SDK/API."),
                Capability(name="conversations", support=SupportLevel.NATIVE, qualification=q, notes="Lists durable Stratosphere-tracked interaction sessions and remote environment bindings."),
                Capability(name="history", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.DOCUMENTED_BY_PROVIDER, notes="Interactions API tracks interaction chains rather than chat message pagination."),
                Capability(name="events", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.UNVERIFIED),
            ],
        )

    async def health(self, agent_id: str) -> AgentHealth:
        ag = self.registry.get_agent(agent_id)
        if not ag:
            return AgentHealth(
                agent_id=agent_id,
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                account_id="",
                connected=False,
                status="not_found",
            )
        acc = self.registry.get_account(ag.account_id)
        if not acc or not acc.credential_ref:
            return AgentHealth(
                agent_id=agent_id,
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                account_id=ag.account_id,
                connected=False,
                status="not_enrolled",
            )
        cred = self.credentials.get(acc.credential_ref)
        has_key = isinstance(cred, dict) and bool(str(cred.get("api_key") or "").strip())
        sdk_ready = False
        sdk_error = None
        if has_key:
            try:
                client = self._build_client(cred)
                sdk_ready = hasattr(client, "interactions") and hasattr(client.interactions, "create")
            except Exception as exc:
                sdk_error, _msg, _ = _classify_provider_error(exc, stage="verify")
        sessions = self.registry.list_interaction_sessions(account_id=ag.account_id, agent_id=agent_id)
        verified = acc.verification_status == VerificationState.AGENT_RESPONSE_VERIFIED.value
        return AgentHealth(
            agent_id=agent_id,
            provider=Provider.GOOGLE_GENAI_INTERACTIONS,
            account_id=ag.account_id,
            connected=bool(has_key and sdk_ready and verified),
            status=acc.verification_status if sdk_ready else VerificationState.DEGRADED.value,
            last_seen=acc.verified_at,
            details={
                "configured": has_key,
                "sdk_client_ready": sdk_ready,
                "sdk_error": sdk_error,
                "verified_live": verified,
                "google_agent_id": ag.native_agent_id or DEFAULT_MANAGED_AGENT,
                "api_version": (cred or {}).get("api_version", DEFAULT_API_VERSION),
                "active_sessions": len(sessions),
            },
        )

    async def send(self, request: SendRequest) -> SendReceipt:
        ag = self.registry.get_agent(request.agent_id)
        if not ag:
            raise ValueError(f"unknown agent {request.agent_id}")
        acc, cred = self._load_cred(ag.account_id)
        google_agent_id = str(ag.native_agent_id or cred.get("default_agent") or DEFAULT_MANAGED_AGENT)

        # Idempotency check before admission
        fp = _fingerprint_interaction(request.agent_id, request.conversation_id, request.content, request.correlation_id)
        if request.idempotency_key:
            existing_op = self.registry.get_operation_by_idempotency(ag.account_id, request.idempotency_key)
            if existing_op is not None:
                if existing_op.get("request_fingerprint") and existing_op["request_fingerprint"] != fp:
                    code, msg = sanitize_error("idempotency_conflict", "idempotency_key already used for a different request")
                    return SendReceipt(
                        local_request_id=existing_op["local_request_id"],
                        provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                        account_id=ag.account_id,
                        agent_id=request.agent_id,
                        conversation_id=existing_op.get("conversation_id"),
                        idempotency_key=request.idempotency_key,
                        accepted=False,
                        status=OperationStatus.REJECTED_BEFORE_DISPATCH.value,
                        error_code=code,
                        error_message=msg,
                    )
                return SendReceipt(
                    local_request_id=existing_op["local_request_id"],
                    provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                    account_id=ag.account_id,
                    agent_id=request.agent_id,
                    conversation_id=existing_op.get("conversation_id"),
                    remote_interaction_id=existing_op.get("remote_interaction_id"),
                    remote_environment_id=existing_op.get("remote_environment_id"),
                    previous_interaction_id=existing_op.get("previous_interaction_id"),
                    remote_status=existing_op.get("remote_status"),
                    idempotency_key=request.idempotency_key,
                    accepted=existing_op["status"] in (
                        OperationStatus.DELIVERY_OBSERVED.value,
                        OperationStatus.RESPONSE_RECEIVED.value,
                    ),
                    provider_acknowledged=bool(existing_op.get("remote_interaction_id")),
                    status=existing_op["status"],
                    reply=existing_op.get("reply_text"),
                    error_code=existing_op.get("error_code"),
                    error_message=existing_op.get("error_message"),
                )

        # Resolve or create conversation session & enforce strict ownership
        conv_id = (request.conversation_id or "").strip() or self.registry.new_id("gconv-")
        session = self.registry.get_interaction_session(conv_id)
        if session is not None and (session["account_id"] != ag.account_id or session["agent_id"] != request.agent_id):
            code, msg = sanitize_error("conversation_ownership_mismatch", "Conversation belongs to a different account or agent.")
            return SendReceipt(
                local_request_id=self.registry.new_id("req-"),
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=conv_id,
                accepted=False,
                status=OperationStatus.REJECTED_BEFORE_DISPATCH.value,
                error_code=code,
                error_message=msg,
            )

        local_id = self.registry.new_id("req-")
        effective_idem = request.idempotency_key or f"{ag.account_id}:{local_id}"

        # Persist local operation BEFORE remote dispatch with unresolved-operation admission guard
        admitted, blocking = self.registry.admit_operation_atomic(
            local_id,
            Provider.GOOGLE_GENAI_INTERACTIONS.value,
            ag.account_id,
            request.agent_id,
            conv_id,
            idempotency_key=effective_idem,
            request_fingerprint=fp,
            correlation_id=request.correlation_id,
            allow_override_unresolved=request.allow_override_unresolved,
        )
        if not admitted:
            code, msg = sanitize_error(
                "unresolved_operation_in_flight",
                f"Conversation '{conv_id}' already has an unresolved operation ({blocking['local_request_id'] if blocking else 'unknown'}).",
            )
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=conv_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.REJECTED_BEFORE_DISPATCH.value,
                error_code=code,
                error_message=msg,
            )

        env_arg = session["environment_id"] if (session and session.get("environment_id")) else "remote"
        prev_id = session["last_completed_interaction_id"] if session else None

        try:
            client = self._build_client(cred)
        except Exception as exc:
            code, msg, _ = _classify_provider_error(exc, stage="create")
            self.registry.update_operation_interaction_fields(
                local_id,
                status=OperationStatus.REJECTED_BEFORE_DISPATCH.value,
                error_code=code,
                error_message=msg,
            )
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=conv_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.REJECTED_BEFORE_DISPATCH.value,
                error_code=code,
                error_message=msg,
            )

        create_kwargs: dict[str, Any] = {
            "agent": google_agent_id,
            "environment": env_arg,
            "input": request.content,
            "background": not request.wait,
        }
        if prev_id:
            create_kwargs["previous_interaction_id"] = prev_id

        def _invoke_create():
            try:
                return client.interactions.create(**create_kwargs)
            except TypeError as exc:
                # Some SDK versions/mocks may not accept `background` kwarg on synchronous create.
                if "background" in str(exc):
                    fallback_kwargs = dict(create_kwargs)
                    fallback_kwargs.pop("background", None)
                    return client.interactions.create(**fallback_kwargs)
                raise

        try:
            interaction = await asyncio.to_thread(_invoke_create)
        except Exception as exc:
            code, msg, indeterminate = _classify_provider_error(exc, stage="create")
            final_status = (
                OperationStatus.INDETERMINATE_DELIVERY.value
                if indeterminate
                else OperationStatus.DEFINITIVELY_FAILED.value
            )
            self.registry.update_operation_interaction_fields(
                local_id,
                status=final_status,
                previous_interaction_id=prev_id,
                remote_environment_id=session["environment_id"] if session else None,
                error_code=code,
                error_message=msg,
            )
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=conv_id,
                previous_interaction_id=prev_id,
                idempotency_key=effective_idem,
                accepted=False,
                status=final_status,
                error_code=code,
                error_message=msg,
            )

        remote_id = _field(interaction, "id", "interaction_id")
        remote_env = _field(interaction, "environment_id", "environment")
        if remote_env == "remote":
            remote_env = session["environment_id"] if session else None
        remote_status = _normalize_remote_status(interaction)
        output_text = _extract_output_text(interaction)
        metadata = _extract_safe_metadata(interaction, google_agent_id=google_agent_id)

        if not remote_id:
            code, msg = sanitize_error(
                "indeterminate_execution_state",
                "Google GenAI returned a response without an interaction ID; execution state is indeterminate.",
            )
            self.registry.update_operation_interaction_fields(
                local_id,
                status=OperationStatus.INDETERMINATE_DELIVERY.value,
                previous_interaction_id=prev_id,
                remote_environment_id=remote_env,
                remote_status=remote_status,
                remote_metadata=metadata,
                error_code=code,
                error_message=msg,
            )
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=conv_id,
                remote_environment_id=remote_env,
                previous_interaction_id=prev_id,
                remote_status=remote_status,
                remote_metadata=metadata,
                idempotency_key=effective_idem,
                accepted=False,
                status=OperationStatus.INDETERMINATE_DELIVERY.value,
                error_code=code,
                error_message=msg,
            )

        remote_id_str = str(remote_id)
        remote_env_str = str(remote_env) if remote_env else (session["environment_id"] if session else None)

        if remote_status == "completed":
            self.registry.update_operation_interaction_fields(
                local_id,
                status=OperationStatus.RESPONSE_RECEIVED.value,
                remote_interaction_id=remote_id_str,
                remote_environment_id=remote_env_str,
                previous_interaction_id=prev_id,
                remote_status="completed",
                remote_metadata=metadata,
                delivery_status="completed",
                reply_status="replied",
                reply_text=output_text or "",
            )
            self.registry.advance_interaction_session_on_completion(
                conv_id,
                ag.account_id,
                request.agent_id,
                google_agent_id,
                completed_interaction_id=remote_id_str,
                environment_id=remote_env_str,
            )
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=conv_id,
                remote_interaction_id=remote_id_str,
                remote_environment_id=remote_env_str,
                previous_interaction_id=prev_id,
                remote_status="completed",
                remote_metadata=metadata,
                correlation_id=request.correlation_id,
                idempotency_key=effective_idem,
                accepted=True,
                provider_acknowledged=True,
                observed_activation=True,
                status=OperationStatus.RESPONSE_RECEIVED.value,
                reply=output_text or "",
            )

        if remote_status == "failed":
            err_detail = str(_field(interaction, "error", "error_message") or "Background interaction failed.")
            code, msg = sanitize_error("background_execution_failed", err_detail)
            self.registry.update_operation_interaction_fields(
                local_id,
                status=OperationStatus.DEFINITIVELY_FAILED.value,
                remote_interaction_id=remote_id_str,
                remote_environment_id=remote_env_str,
                previous_interaction_id=prev_id,
                remote_status="failed",
                remote_metadata=metadata,
                error_code=code,
                error_message=msg,
            )
            self.registry.upsert_interaction_session(
                conv_id,
                ag.account_id,
                request.agent_id,
                google_agent_id,
                environment_id=remote_env_str,
                last_interaction_id=remote_id_str,
                last_status="failed",
            )
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=conv_id,
                remote_interaction_id=remote_id_str,
                remote_environment_id=remote_env_str,
                previous_interaction_id=prev_id,
                remote_status="failed",
                remote_metadata=metadata,
                idempotency_key=effective_idem,
                accepted=False,
                provider_acknowledged=True,
                status=OperationStatus.DEFINITIVELY_FAILED.value,
                error_code=code,
                error_message=msg,
            )

        if remote_status == "cancelled":
            self.registry.update_operation_interaction_fields(
                local_id,
                status=OperationStatus.CANCELLED.value,
                remote_interaction_id=remote_id_str,
                remote_environment_id=remote_env_str,
                previous_interaction_id=prev_id,
                remote_status="cancelled",
                remote_metadata=metadata,
            )
            self.registry.upsert_interaction_session(
                conv_id,
                ag.account_id,
                request.agent_id,
                google_agent_id,
                environment_id=remote_env_str,
                last_interaction_id=remote_id_str,
                last_status="cancelled",
            )
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=conv_id,
                remote_interaction_id=remote_id_str,
                remote_environment_id=remote_env_str,
                previous_interaction_id=prev_id,
                remote_status="cancelled",
                remote_metadata=metadata,
                idempotency_key=effective_idem,
                accepted=True,
                provider_acknowledged=True,
                status=OperationStatus.CANCELLED.value,
            )

        # Background / in-progress execution: accepted, NOT completed; do NOT advance last_completed_interaction_id!
        self.registry.update_operation_interaction_fields(
            local_id,
            status=OperationStatus.DELIVERY_OBSERVED.value,
            remote_interaction_id=remote_id_str,
            remote_environment_id=remote_env_str,
            previous_interaction_id=prev_id,
            remote_status=remote_status,
            remote_metadata=metadata,
            delivery_status="remote_background_running",
            reply_status="pending",
        )
        self.registry.upsert_interaction_session(
            conv_id,
            ag.account_id,
            request.agent_id,
            google_agent_id,
            environment_id=remote_env_str,
            last_interaction_id=remote_id_str,
            last_status=remote_status,
        )
        receipt = SendReceipt(
            local_request_id=local_id,
            provider=Provider.GOOGLE_GENAI_INTERACTIONS,
            account_id=ag.account_id,
            agent_id=request.agent_id,
            conversation_id=conv_id,
            remote_interaction_id=remote_id_str,
            remote_environment_id=remote_env_str,
            previous_interaction_id=prev_id,
            remote_status=remote_status,
            remote_metadata=metadata,
            correlation_id=request.correlation_id,
            idempotency_key=effective_idem,
            accepted=True,
            provider_acknowledged=True,
            observed_activation=True,
            queued=False,
            status=OperationStatus.DELIVERY_OBSERVED.value,
        )
        if request.wait:
            waited = await self.wait_result(request.agent_id, local_id, timeout_s=request.timeout_s)
            receipt.status = waited.status
            receipt.reply = waited.reply
            receipt.remote_status = waited.remote_status
            receipt.remote_environment_id = waited.remote_environment_id or receipt.remote_environment_id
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

        terminal = {
            OperationStatus.RESPONSE_RECEIVED.value,
            OperationStatus.DEFINITIVELY_FAILED.value,
            OperationStatus.CANCELLED.value,
            OperationStatus.ABANDONED_LOCAL.value,
            OperationStatus.REVOKED.value,
            OperationStatus.REJECTED_BEFORE_DISPATCH.value,
            OperationStatus.UNSUPPORTED.value,
        }
        if op["status"] in terminal or not op.get("remote_interaction_id"):
            return self._op_to_result(op)

        _acc, cred = self._load_cred(ag.account_id)
        google_agent_id = str(ag.native_agent_id or cred.get("default_agent") or DEFAULT_MANAGED_AGENT)
        try:
            client = self._build_client(cred)
            interaction = await asyncio.to_thread(_call_interaction_get, client.interactions, op["remote_interaction_id"])
        except Exception as exc:
            code, msg, _ = _classify_provider_error(exc, stage="poll")
            res = self._op_to_result(op)
            res.error_code = code
            res.error_message = msg
            return res

        remote_status = _normalize_remote_status(interaction)
        remote_env = _field(interaction, "environment_id", "environment") or op.get("remote_environment_id")
        if remote_env == "remote":
            remote_env = op.get("remote_environment_id")
        remote_env_str = str(remote_env) if remote_env else None
        output_text = _extract_output_text(interaction)
        metadata = _extract_safe_metadata(interaction, google_agent_id=google_agent_id)

        if remote_status == "completed":
            self.registry.update_operation_interaction_fields(
                local_request_id,
                status=OperationStatus.RESPONSE_RECEIVED.value,
                remote_environment_id=remote_env_str,
                remote_status="completed",
                remote_metadata=metadata,
                delivery_status="completed",
                reply_status="replied",
                reply_text=output_text or "",
            )
            if op.get("conversation_id"):
                self.registry.advance_interaction_session_on_completion(
                    op["conversation_id"],
                    ag.account_id,
                    agent_id,
                    google_agent_id,
                    completed_interaction_id=op["remote_interaction_id"],
                    environment_id=remote_env_str,
                )
        elif remote_status == "failed":
            err_detail = str(_field(interaction, "error", "error_message") or "Background interaction failed.")
            code, msg = sanitize_error("background_execution_failed", err_detail)
            self.registry.update_operation_interaction_fields(
                local_request_id,
                status=OperationStatus.DEFINITIVELY_FAILED.value,
                remote_environment_id=remote_env_str,
                remote_status="failed",
                remote_metadata=metadata,
                error_code=code,
                error_message=msg,
            )
            if op.get("conversation_id"):
                self.registry.upsert_interaction_session(
                    op["conversation_id"],
                    ag.account_id,
                    agent_id,
                    google_agent_id,
                    environment_id=remote_env_str,
                    last_interaction_id=op["remote_interaction_id"],
                    last_status="failed",
                )
        elif remote_status == "cancelled":
            self.registry.update_operation_interaction_fields(
                local_request_id,
                status=OperationStatus.CANCELLED.value,
                remote_environment_id=remote_env_str,
                remote_status="cancelled",
                remote_metadata=metadata,
            )
            if op.get("conversation_id"):
                self.registry.upsert_interaction_session(
                    op["conversation_id"],
                    ag.account_id,
                    agent_id,
                    google_agent_id,
                    environment_id=remote_env_str,
                    last_interaction_id=op["remote_interaction_id"],
                    last_status="cancelled",
                )
        else:
            self.registry.update_operation_interaction_fields(
                local_request_id,
                status=OperationStatus.DELIVERY_OBSERVED.value,
                remote_environment_id=remote_env_str,
                remote_status=remote_status,
                remote_metadata=metadata,
            )

        updated = self.registry.get_operation(local_request_id)
        return self._op_to_result(updated or op)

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
            OperationStatus.CANCELLED.value,
            OperationStatus.ABANDONED_LOCAL.value,
            OperationStatus.REVOKED.value,
            OperationStatus.REJECTED_BEFORE_DISPATCH.value,
            OperationStatus.UNSUPPORTED.value,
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
            last.error_message = f"Google interaction did not reach terminal state within {timeout_s}s"
        return last

    async def cancel_operation(self, agent_id: str, local_request_id: str) -> OperationResult:
        ag = self.registry.get_agent(agent_id)
        if not ag:
            raise ValueError(f"unknown agent {agent_id}")
        op = self.registry.get_operation(local_request_id)
        if not op or op["account_id"] != ag.account_id or op["agent_id"] != agent_id:
            raise PermissionError("unknown or unauthorized operation")

        if op["status"] in (
            OperationStatus.RESPONSE_RECEIVED.value,
            OperationStatus.DEFINITIVELY_FAILED.value,
            OperationStatus.CANCELLED.value,
        ):
            return self._op_to_result(op)

        remote_id = op.get("remote_interaction_id")
        if not remote_id:
            res = self._op_to_result(op)
            res.error_code = "cancellation_ineligible"
            res.error_message = "Operation has no remote interaction ID to cancel."
            return res

        _acc, cred = self._load_cred(ag.account_id)
        google_agent_id = str(ag.native_agent_id or cred.get("default_agent") or DEFAULT_MANAGED_AGENT)
        client = self._build_client(cred)
        cancel_fn = getattr(getattr(client, "interactions", None), "cancel", None)
        if not callable(cancel_fn):
            res = self._op_to_result(op)
            res.error_code = "cancellation_unsupported"
            res.error_message = "Installed Google GenAI SDK client does not expose interactions.cancel."
            return res

        try:
            cancelled = await asyncio.to_thread(_call_interaction_cancel, client.interactions, remote_id)
        except Exception as exc:
            code, msg, _ = _classify_provider_error(exc, stage="cancel")
            res = self._op_to_result(op)
            res.error_code = code
            res.error_message = msg
            return res

        rstat = _normalize_remote_status(cancelled) if cancelled is not None else "cancelled"
        if rstat not in ("cancelled", "canceled"):
            rstat = "cancelled"
        self.registry.update_operation_interaction_fields(
            local_request_id,
            status=OperationStatus.CANCELLED.value,
            remote_status=rstat,
            delivery_status="cancelled_by_operator",
        )
        if op.get("conversation_id"):
            self.registry.upsert_interaction_session(
                op["conversation_id"],
                ag.account_id,
                agent_id,
                google_agent_id,
                last_interaction_id=remote_id,
                last_status="cancelled",
            )
        updated = self.registry.get_operation(local_request_id)
        return self._op_to_result(updated or op)

    async def conversations(self, request: ConversationRequest) -> ConversationPage:
        ag = self.registry.get_agent(request.agent_id)
        if not ag:
            raise ValueError(f"unknown agent {request.agent_id}")
        sessions = self.registry.list_interaction_sessions(account_id=ag.account_id, agent_id=request.agent_id)
        items = [
            ConversationIdentity(
                conversation_id=s["conversation_id"],
                agent_id=request.agent_id,
                provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                account_id=ag.account_id,
                native_conversation_id=s.get("environment_id"),
                title=f"{s['google_agent_id']} (env={s.get('environment_id') or 'pending'}, last={s.get('last_completed_interaction_id') or 'none'})",
            )
            for s in sessions[: request.limit]
        ]
        return ConversationPage(conversations=items, next_cursor=None)

    async def invoke_native(self, request: NativeOperationRequest) -> NativeOperationResult:
        ag = self.registry.get_agent(request.agent_id)
        if not ag:
            return NativeOperationResult(success=False, operation=request.operation, error="unknown agent")

        op = (request.operation or "").strip()
        params = dict(request.params or {})

        if op == "inspect_session":
            conv_id = str(params.get("conversation_id") or "").strip()
            if conv_id:
                session = self.registry.get_interaction_session(conv_id)
                if session is None or session["account_id"] != ag.account_id or session["agent_id"] != request.agent_id:
                    return NativeOperationResult(success=False, operation=op, error="unknown or unauthorized session")
                return NativeOperationResult(success=True, operation=op, data=session, native_id=session.get("environment_id"))
            sessions = self.registry.list_interaction_sessions(account_id=ag.account_id, agent_id=request.agent_id)
            return NativeOperationResult(success=True, operation=op, data={"sessions": sessions})

        if op in ("reset_context", "reset_environment"):
            conv_id = str(params.get("conversation_id") or "").strip()
            if not conv_id:
                return NativeOperationResult(success=False, operation=op, error="conversation_id is required")
            try:
                updated = self.registry.reset_interaction_session(
                    conv_id,
                    ag.account_id,
                    request.agent_id,
                    clear_context=(op == "reset_context"),
                    clear_environment=(op == "reset_environment"),
                )
            except PermissionError:
                return NativeOperationResult(success=False, operation=op, error="unauthorized session")
            if updated is None:
                return NativeOperationResult(success=False, operation=op, error="session not found")
            return NativeOperationResult(success=True, operation=op, data=updated)

        if op == "create_agent":
            custom_id = str(params.get("id") or "").strip()
            if not custom_id or not _AGENT_ID_RE.fullmatch(custom_id):
                return NativeOperationResult(success=False, operation=op, error="valid custom agent id is required")
            if any(custom_id.lower().startswith(p) for p in _RESERVED_CUSTOM_AGENT_PREFIXES):
                return NativeOperationResult(
                    success=False,
                    operation=op,
                    error="custom agent id must not use reserved prefixes (google-, gemini-, antigravity-)",
                )
            _acc, cred = self._load_cred(ag.account_id)
            try:
                client = self._build_client(cred)
                agents_api = getattr(client, "agents", None)
                if agents_api is None or not callable(getattr(agents_api, "create", None)):
                    return NativeOperationResult(success=False, operation=op, error="SDK client does not expose agents.create")
                create_args: dict[str, Any] = {
                    "id": custom_id,
                    "base_agent": str(params.get("base_agent") or DEFAULT_MANAGED_AGENT),
                }
                for key in ("agent_config", "system_instruction", "tools"):
                    if key in params and params[key] is not None:
                        create_args[key] = params[key]
                created = await asyncio.to_thread(lambda: agents_api.create(**create_args))
            except Exception as exc:
                code, msg, _ = _classify_provider_error(exc, stage="create")
                return NativeOperationResult(success=False, operation=op, error=f"{code}: {msg}")

            new_agent_id = self.registry.new_id("ag-")
            self.registry.upsert_agent(
                AgentIdentity(
                    agent_id=new_agent_id,
                    provider=Provider.GOOGLE_GENAI_INTERACTIONS,
                    account_id=ag.account_id,
                    native_agent_id=custom_id,
                    display_name=custom_id,
                )
            )
            return NativeOperationResult(
                success=True,
                operation=op,
                native_id=str(_field(created, "id", default=custom_id)),
                data={"agent_id": new_agent_id, "google_agent_id": custom_id},
            )

        return NativeOperationResult(success=False, operation=op, error=f"unsupported native operation: {op}")
