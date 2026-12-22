"""Gemini Apps Web Tasks adapter — consumer Gemini Apps ephemeral task lifecycle.

Uses ONLY the owner's consumer Gemini Apps subscription via a dedicated, isolated
single-owner local browser worker (TaskDriver protocol / Unix socket IPC).
Never invokes agy, Antigravity credentials, Google GenAI/AI Studio/Vertex APIs,
Gmail, Spark MCP, or any paid fallback.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import time
from typing import Any, Callable, Optional

from ..gemini_web.driver import DriverError, Observation, TaskDriver
from ..gemini_web.ipc import UnixSocketTaskDriver, socket_path_for_profile
from ..gemini_web.locators import LOCATOR_VERSION, validate_thread_origin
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
    HistoryRequest,
    Message,
    MessagePage,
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
from ..security import PROFILE_NAME_RE, SecurityValidationError, sanitize_error
from .base import AgentAdapter

ALLOWED_WEB_CHANNELS = frozenset({"spawn", "steer", "continue"})
_TERMINAL_OP_STATUSES = frozenset({
    OperationStatus.RESPONSE_RECEIVED.value,
    OperationStatus.CANCELLED.value,
    OperationStatus.DEFINITIVELY_FAILED.value,
    OperationStatus.REJECTED_BEFORE_DISPATCH.value,
    OperationStatus.ABANDONED_LOCAL.value,
    OperationStatus.REVOKED.value,
})


def _profiles_root(base_dir: Optional[Path] = None) -> Path:
    if base_dir is not None:
        root = Path(base_dir).expanduser().resolve()
    else:
        env_root = os.environ.get("STRATOSPHERE_GEMINI_WEB_PROFILES_DIR", "").strip()
        root = (
            Path(env_root).expanduser().resolve()
            if env_root
            else (Path.home() / ".stratosphere" / "gemini-web-profiles").resolve()
        )
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(root, 0o700)
    return root


def resolve_gemini_web_profile(profile_ref: Optional[str], *, base_dir: Optional[Path] = None) -> tuple[str, Path]:
    name = (profile_ref or "").strip()
    if not PROFILE_NAME_RE.fullmatch(name):
        raise SecurityValidationError(
            "invalid_profile_ref",
            "profile_ref must be a simple alphanumeric name (letters, digits, -, _), not a filesystem path",
        )
    root = _profiles_root(base_dir)
    candidate = root / name
    if candidate.is_symlink():
        raise SecurityValidationError("invalid_profile_ref", "profile directory must not be a symlink")
    resolved = candidate.resolve()
    if resolved.parent != root:
        raise SecurityValidationError("invalid_profile_ref", "profile directory escapes trusted root")
    resolved.mkdir(parents=True, exist_ok=True, mode=0o700)
    os.chmod(resolved, 0o700)
    return name, resolved


def _payload_fingerprint(
    agent_id: str,
    channel: str,
    conversation_id: Optional[str],
    target_local_request_id: Optional[str],
    content: str,
) -> str:
    canonical = json.dumps(
        {
            "agent_id": agent_id,
            "channel": channel,
            "conversation_id": conversation_id,
            "target_local_request_id": target_local_request_id,
            "content": content,
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _digest_evidence(evidence: Optional[str]) -> Optional[str]:
    if not evidence:
        return None
    return hashlib.sha256(evidence.encode("utf-8")).hexdigest()


def _default_driver_factory(cred: dict[str, Any]) -> TaskDriver:
    sock_raw = cred.get("socket_path")
    sock_path = Path(sock_raw) if sock_raw else socket_path_for_profile(str(cred.get("profile_ref") or "default"))
    return UnixSocketTaskDriver(sock_path)


def _check_preflight_gates(preflight: dict[str, Any], *, expected_account: Optional[str] = None) -> Optional[tuple[str, str]]:
    """Evaluate hard gates before any submit or steer action.

    Returns (error_code, error_message) if blocked, or None if all hard gates pass.
    """
    if not isinstance(preflight, dict):
        return "cost_unverified", "Preflight returned invalid payload; refusing to submit."
    if preflight.get("automation_blocked"):
        return "automation_blocked", "Google rejected controlled browser automation; halting."
    if not preflight.get("auth_ok", False):
        return "auth_required", "Owner authentication/MFA required in dedicated Chrome profile."
    if expected_account and preflight.get("account_label") and preflight.get("account_label") != expected_account:
        return "account_mismatch", "Browser profile is signed into an unexpected Google account."
    if preflight.get("extra_usage_off") is not True:
        return "cost_unverified", "Gemini extra-usage OFF setting could not be verified; blocking new submissions."
    if preflight.get("quota_exhausted") or preflight.get("quota_ok") is False:
        reset_at = preflight.get("quota_reset_at")
        msg = f"Gemini Apps quota exhausted (reset: {reset_at})." if reset_at else "Gemini Apps quota exhausted."
        return "quota_exhausted", msg
    return None


def _map_observation_to_statuses(obs: Observation) -> tuple[str, str, str]:
    """Map Observation.phase -> (OperationStatus, remote_status, run_phase)."""
    p = (obs.phase or "").strip().lower()
    if p == "completed":
        if obs.answer and obs.terminal_evidence:
            return OperationStatus.RESPONSE_RECEIVED.value, "completed", "completed"
        return OperationStatus.DELIVERY_OBSERVED.value, "result_unavailable", "running"
    if p == "stopped":
        if obs.terminal_evidence:
            return OperationStatus.CANCELLED.value, "stopped", "stopped"
        return OperationStatus.DELIVERY_OBSERVED.value, "cancel_requested", "running"
    if p == "failed":
        return OperationStatus.DEFINITIVELY_FAILED.value, "failed", "failed"
    if p == "needs_attention":
        return OperationStatus.DELIVERY_OBSERVED.value, "needs_attention", "needs_attention"
    if p == "running":
        return OperationStatus.DELIVERY_OBSERVED.value, "running", "running"
    if p in ("reconcile_required", "ui_changed"):
        return OperationStatus.INDETERMINATE_DELIVERY.value, "reconcile_required", "reconcile_required"
    if p in ("auth_required", "automation_blocked", "quota_exhausted"):
        return OperationStatus.DELIVERY_OBSERVED.value, p, p
    return OperationStatus.INDETERMINATE_DELIVERY.value, "reconcile_required", "reconcile_required"


class GeminiAppsWebAdapter(AgentAdapter):
    """Stratosphere adapter for consumer Gemini Apps Web Task threads."""

    provider = Provider.GEMINI_APPS_WEB.value

    def __init__(
        self,
        registry,
        credentials,
        *,
        driver_factory: Optional[Callable[[dict[str, Any]], TaskDriver]] = None,
        allow_local_fixture: bool = False,
        fixture_root: Optional[str] = None,
        profiles_base_dir: Optional[Path] = None,
    ):
        self.registry = registry
        self.credentials = credentials
        self._driver_factory = driver_factory or _default_driver_factory
        self._allow_local_fixture = allow_local_fixture
        self._fixture_root = fixture_root
        self._profiles_base_dir = profiles_base_dir

    def _load_cred(self, account_id: str) -> tuple[AccountIdentity, dict[str, Any]]:
        acc = self.registry.get_account(account_id)
        if not acc or acc.provider != Provider.GEMINI_APPS_WEB or not acc.credential_ref:
            raise ValueError(f"unknown gemini-apps-web account {account_id}")
        cred = self.credentials.get(acc.credential_ref)
        if not isinstance(cred, dict) or not cred.get("profile_ref"):
            raise ValueError("missing dedicated profile configuration for gemini-apps-web")
        return acc, cred

    def _driver_for(self, cred: dict[str, Any]) -> TaskDriver:
        return self._driver_factory(cred)

    def _validate_locator(self, locator: Optional[str]) -> Optional[str]:
        if not locator:
            return None
        try:
            return validate_thread_origin(
                locator,
                allow_local_fixture=self._allow_local_fixture,
                fixture_root=self._fixture_root,
            )
        except ValueError:
            return None

    def _op_to_result(self, op: dict[str, Any], run: Optional[dict[str, Any]] = None) -> OperationResult:
        meta: dict[str, Any] = {}
        if op.get("remote_metadata_json"):
            try:
                meta = json.loads(op["remote_metadata_json"])
            except Exception:
                meta = {}
        if run is not None:
            meta.setdefault("generation", run["generation"])
            meta.setdefault("phase", run["phase"])
            meta.setdefault("stale", bool(run["stale"]))
            if run.get("stale_reason"):
                meta.setdefault("stale_reason", run["stale_reason"])
            if run.get("cancel_requested_at"):
                meta.setdefault("cancel_requested", True)
                meta.setdefault("cancel_requested_at", run["cancel_requested_at"])
            if run.get("partial_text") is not None:
                meta.setdefault("partial_text", run["partial_text"])
            if run.get("last_observed_at"):
                meta.setdefault("observed_at", run["last_observed_at"])
            meta.setdefault("source", run.get("source") or "driver")
        return OperationResult(
            local_request_id=op["local_request_id"],
            provider=Provider.GEMINI_APPS_WEB,
            account_id=op["account_id"],
            agent_id=op["agent_id"],
            status=op["status"],
            remote_status=op.get("remote_status"),
            remote_metadata=meta or None,
            channel=op.get("channel"),
            conversation_id=op.get("conversation_id"),
            correlation_id=op.get("correlation_id"),
            delivery_status=op.get("delivery_status"),
            reply_status=op.get("reply_status"),
            reply=op.get("reply_text"),
            correlation_strength="bound_task_thread" if (run and run.get("turn_anchor")) else None,
            error_code=op.get("error_code"),
            error_message=op.get("error_message"),
        )

    async def discover_accounts(self) -> list[AccountIdentity]:
        return self.registry.list_accounts(Provider.GEMINI_APPS_WEB)

    async def authenticate(self, request: AuthRequest) -> AuthResult:
        creds_in = dict(request.credentials or {})
        alias_norm = (request.alias or "gemini-web").strip()
        profile_ref_in = creds_in.get("profile_ref") or alias_norm
        try:
            profile_ref, profile_dir = resolve_gemini_web_profile(profile_ref_in, base_dir=self._profiles_base_dir)
        except SecurityValidationError as exc:
            return AuthResult(
                success=False,
                provider=Provider.GEMINI_APPS_WEB,
                error_code=exc.code,
                error=exc.message,
                requires_interaction=True,
            )

        binding_id = f"gemini-apps-web:{profile_ref.lower()}"
        if self.registry.get_account_by_binding(binding_id) is not None:
            return AuthResult(
                success=False,
                provider=Provider.GEMINI_APPS_WEB,
                error_code="duplicate_binding",
                error=f"Dedicated Gemini Web profile '{profile_ref}' is already bound to another account.",
            )

        account_id = self.registry.new_id("gweb-")
        cred_ref = f"gemini-apps-web:{account_id}"
        sock_path = str(creds_in.get("socket_path") or socket_path_for_profile(profile_ref))
        opt_in_enabled = bool(creds_in.get("opt_in_enabled", False))
        expected_account_label = str(creds_in.get("expected_account_label") or "").strip() or None

        stored_cred = {
            "alias": alias_norm,
            "profile_ref": profile_ref,
            "profile_dir": str(profile_dir),
            "socket_path": sock_path,
            "expected_account_label": expected_account_label,
            "opt_in_enabled": opt_in_enabled,
            "locator_version": LOCATOR_VERSION,
            "verification_status": VerificationState.CONFIGURED.value,
        }
        identity = AccountIdentity(
            account_id=account_id,
            provider=Provider.GEMINI_APPS_WEB,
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
                    "profile_ref": profile_ref,
                    "opt_in_enabled": opt_in_enabled,
                    "locator_version": LOCATOR_VERSION,
                    "live_qualified": False,
                },
            )
        except DuplicateBindingError as exc:
            self.credentials.delete(cred_ref)
            return AuthResult(
                success=False,
                provider=Provider.GEMINI_APPS_WEB,
                error_code="duplicate_binding",
                error=str(exc),
            )

        agent_id = self.registry.new_id("gwa-")
        self.registry.upsert_agent(
            AgentIdentity(
                agent_id=agent_id,
                provider=Provider.GEMINI_APPS_WEB,
                account_id=account_id,
                native_agent_id=f"profile:{profile_ref}",
                display_name=f"{alias_norm} (Gemini Apps Web)",
            )
        )
        return AuthResult(
            success=True,
            account_id=account_id,
            provider=Provider.GEMINI_APPS_WEB,
            identity=identity,
            verified=False,
            requires_interaction=True,
            interaction_hint=(
                f"Dedicated mode-0700 profile '{profile_ref}' configured (opt-in disabled by default). "
                "Start the local browser worker explicitly, verify extra-usage is OFF, and run preflight."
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
                provider=Provider.GEMINI_APPS_WEB,
                verified=False,
                verification_status=VerificationState.REVOKED.value,
                error_code="account_not_found",
                error_message=str(exc),
            )

        try:
            pf = await self._driver_for(cred).preflight()
        except DriverError as exc:
            return VerifyResult(
                account_id=account_id,
                provider=Provider.GEMINI_APPS_WEB,
                verified=False,
                verification_status=VerificationState.DEGRADED.value,
                binding_id=acc.binding_id,
                error_code=exc.code,
                error_message=exc.message,
            )

        gate_err = _check_preflight_gates(pf, expected_account=cred.get("expected_account_label"))
        if gate_err is not None:
            code, msg = gate_err
            return VerifyResult(
                account_id=account_id,
                provider=Provider.GEMINI_APPS_WEB,
                verified=False,
                verification_status=acc.verification_status,
                binding_id=acc.binding_id,
                error_code=code,
                error_message=msg,
                details=pf,
            )

        # Operator-assisted preflight never promotes live automation qualification.
        is_operator = str(pf.get("source") or "driver") == "operator"
        return VerifyResult(
            account_id=account_id,
            provider=Provider.GEMINI_APPS_WEB,
            verified=False if (is_operator or not run_challenge) else True,
            verification_status=acc.verification_status,
            binding_id=acc.binding_id,
            details={**pf, "preflight_passed": True, "operator_only": is_operator},
        )

    async def discover_agents(self, account_id: str) -> list[AgentIdentity]:
        ags = self.registry.list_agents(account_id)
        if not ags:
            acc, cred = self._load_cred(account_id)
            ag = AgentIdentity(
                agent_id=self.registry.new_id("gwa-"),
                provider=Provider.GEMINI_APPS_WEB,
                account_id=account_id,
                native_agent_id=f"profile:{cred['profile_ref']}",
                display_name=f"{acc.alias or account_id} (Gemini Apps Web)",
            )
            self.registry.upsert_agent(ag)
            return [ag]
        return ags

    async def capabilities(self, agent_id: str) -> CapabilityManifest:
        q = QualificationStatus.IMPLEMENTED_NOT_LIVE
        return CapabilityManifest(
            provider=Provider.GEMINI_APPS_WEB,
            agent_id=agent_id,
            capabilities=[
                Capability(name="spawn_task", support=SupportLevel.EMULATED, qualification=q, notes=f"Web -> Task -> Submit ({LOCATOR_VERSION})."),
                Capability(name="status", support=SupportLevel.EMULATED, qualification=q, notes="Reopen bound thread and inspect Task status chip + work panel."),
                Capability(name="steer", support=SupportLevel.EMULATED, qualification=q, notes="Mid-run instruction against active run generation."),
                Capability(name="continue", support=SupportLevel.EMULATED, qualification=q, notes="Follow-up run generation in same thread after confirmed completion."),
                Capability(name="result", support=SupportLevel.EMULATED, qualification=q, notes="Correlated final assistant answer after last accepted user turn."),
                Capability(name="cancel", support=SupportLevel.EMULATED, qualification=q, notes="Task-composer Stop with verified stopped terminal evidence."),
                Capability(name="release", support=SupportLevel.EMULATED, qualification=q, notes="Closes owned browser page after terminal state; retains registry history."),
                Capability(name="agent_activity_steering", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.UNVERIFIED, notes="Shared Agent Activity composer is explicitly excluded."),
                Capability(name="process_isolation", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.DOCUMENTED_BY_PROVIDER, notes="Consumer web thread provides no VM/memory/billing isolation guarantee."),
            ],
        )

    async def health(self, agent_id: str) -> AgentHealth:
        ag = self.registry.get_agent(agent_id)
        if not ag:
            return AgentHealth(agent_id=agent_id, provider=Provider.GEMINI_APPS_WEB, account_id="", connected=False, status="not_found")
        try:
            acc, cred = self._load_cred(ag.account_id)
        except ValueError:
            return AgentHealth(agent_id=agent_id, provider=Provider.GEMINI_APPS_WEB, account_id=ag.account_id, connected=False, status="not_enrolled")

        worker_ok = False
        pf_details: dict[str, Any] = {}
        pf_error: Optional[str] = None
        try:
            pf_details = await self._driver_for(cred).preflight()
            gate_err = _check_preflight_gates(pf_details, expected_account=cred.get("expected_account_label"))
            worker_ok = gate_err is None
            if gate_err is not None:
                pf_error = gate_err[0]
        except DriverError as exc:
            pf_error = exc.code

        workers = self.registry.list_gemini_web_workers(account_id=ag.account_id, agent_id=agent_id)
        return AgentHealth(
            agent_id=agent_id,
            provider=Provider.GEMINI_APPS_WEB,
            account_id=ag.account_id,
            connected=bool(worker_ok and cred.get("opt_in_enabled")),
            status=acc.verification_status if worker_ok else (pf_error or VerificationState.DEGRADED.value),
            last_seen=acc.verified_at,
            details={
                "profile_ref": cred.get("profile_ref"),
                "opt_in_enabled": bool(cred.get("opt_in_enabled", False)),
                "locator_version": LOCATOR_VERSION,
                "preflight_ok": worker_ok,
                "preflight_error": pf_error,
                "tracked_workers": len(workers),
                "active_workers": sum(1 for w in workers if w.get("active_request_id")),
            },
        )

    def _reject_receipt(
        self,
        *,
        account_id: str,
        agent_id: str,
        channel: Optional[str],
        conversation_id: Optional[str],
        idempotency_key: Optional[str],
        error_code: str,
        error_message: str,
        remote_status: Optional[str] = None,
        local_request_id: Optional[str] = None,
    ) -> SendReceipt:
        code, msg = sanitize_error(error_code, error_message)
        return SendReceipt(
            local_request_id=local_request_id or self.registry.new_id("req-"),
            provider=Provider.GEMINI_APPS_WEB,
            account_id=account_id,
            agent_id=agent_id,
            conversation_id=conversation_id,
            channel=channel,
            idempotency_key=idempotency_key,
            accepted=False,
            status=OperationStatus.REJECTED_BEFORE_DISPATCH.value,
            remote_status=remote_status or code,
            error_code=code,
            error_message=msg,
        )

    async def send(self, request: SendRequest) -> SendReceipt:
        ag = self.registry.get_agent(request.agent_id)
        if not ag:
            raise ValueError(f"unknown agent {request.agent_id}")
        acc, cred = self._load_cred(ag.account_id)

        channel = (request.channel or "").strip().lower()
        if channel not in ALLOWED_WEB_CHANNELS:
            return self._reject_receipt(
                account_id=ag.account_id,
                agent_id=request.agent_id,
                channel=request.channel,
                conversation_id=request.conversation_id,
                idempotency_key=request.idempotency_key,
                error_code="invalid_channel",
                error_message="gemini-apps-web requires explicit channel: 'spawn', 'steer', or 'continue'.",
            )

        idem = (request.idempotency_key or "").strip()
        if not idem:
            return self._reject_receipt(
                account_id=ag.account_id,
                agent_id=request.agent_id,
                channel=channel,
                conversation_id=request.conversation_id,
                idempotency_key=None,
                error_code="missing_idempotency_key",
                error_message="Stable idempotency_key is required for gemini-apps-web mutations.",
            )

        if not cred.get("opt_in_enabled", False) and not request.qualification_mode:
            return self._reject_receipt(
                account_id=ag.account_id,
                agent_id=request.agent_id,
                channel=channel,
                conversation_id=request.conversation_id,
                idempotency_key=idem,
                error_code="provider_disabled_opt_in",
                error_message="gemini-apps-web is disabled by default until explicitly opted in and qualified.",
            )

        # Validate channel-specific target parameters BEFORE preflight or reservation
        if channel == "spawn":
            if request.conversation_id or request.target_local_request_id:
                return self._reject_receipt(
                    account_id=ag.account_id,
                    agent_id=request.agent_id,
                    channel=channel,
                    conversation_id=request.conversation_id,
                    idempotency_key=idem,
                    error_code="invalid_spawn_target",
                    error_message="spawn must not specify conversation_id or target_local_request_id.",
                )
        else:
            if not request.conversation_id or not request.target_local_request_id:
                return self._reject_receipt(
                    account_id=ag.account_id,
                    agent_id=request.agent_id,
                    channel=channel,
                    conversation_id=request.conversation_id,
                    idempotency_key=idem,
                    error_code="missing_target_ids",
                    error_message=f"{channel} requires both conversation_id and target_local_request_id.",
                )

        fp = _payload_fingerprint(
            request.agent_id,
            channel,
            request.conversation_id,
            request.target_local_request_id,
            request.content,
        )

        # Check idempotent replay BEFORE preflight so repeated keys return stored receipt even if preflight later changed
        existing_cmd = self.registry.get_gemini_web_command(ag.account_id, idem)
        if existing_cmd is not None:
            if existing_cmd["payload_fingerprint"] != fp:
                return self._reject_receipt(
                    account_id=ag.account_id,
                    agent_id=request.agent_id,
                    channel=channel,
                    conversation_id=existing_cmd.get("conversation_id"),
                    idempotency_key=idem,
                    error_code="idempotency_conflict",
                    error_message="idempotency_key was already used with a different payload.",
                    local_request_id=existing_cmd.get("result_request_id"),
                )
            op = self.registry.get_operation(existing_cmd["result_request_id"]) if existing_cmd.get("result_request_id") else None
            meta = {}
            if op and op.get("remote_metadata_json"):
                try:
                    meta = json.loads(op["remote_metadata_json"])
                except Exception:
                    meta = {}
            meta["command_id"] = existing_cmd["command_id"]
            meta["command_state"] = existing_cmd["state"]
            meta["idempotent_replay"] = True
            return SendReceipt(
                local_request_id=(op["local_request_id"] if op else existing_cmd["result_request_id"]),
                provider=Provider.GEMINI_APPS_WEB,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=existing_cmd.get("conversation_id"),
                channel=channel,
                idempotency_key=idem,
                accepted=bool(op and op["status"] in (OperationStatus.DELIVERY_OBSERVED.value, OperationStatus.RESPONSE_RECEIVED.value)),
                provider_acknowledged=bool(op and op["status"] != OperationStatus.PENDING_DISPATCH.value),
                status=op["status"] if op else OperationStatus.INDETERMINATE_DELIVERY.value,
                remote_status=op.get("remote_status") if op else existing_cmd["state"],
                remote_metadata=meta,
                reply=op.get("reply_text") if op else None,
                error_code=op.get("error_code") if op else existing_cmd.get("error_code"),
                error_message=op.get("error_message") if op else None,
            )

        # Hard preflight gate before every submit or steer (cost/auth/quota/account check)
        driver = self._driver_for(cred)
        try:
            pf = await driver.preflight()
        except DriverError as exc:
            return self._reject_receipt(
                account_id=ag.account_id,
                agent_id=request.agent_id,
                channel=channel,
                conversation_id=request.conversation_id,
                idempotency_key=idem,
                error_code=exc.code,
                error_message=exc.message,
                remote_status=exc.code,
            )
        gate_err = _check_preflight_gates(pf, expected_account=cred.get("expected_account_label"))
        if gate_err is not None:
            g_code, g_msg = gate_err
            return self._reject_receipt(
                account_id=ag.account_id,
                agent_id=request.agent_id,
                channel=channel,
                conversation_id=request.conversation_id,
                idempotency_key=idem,
                error_code=g_code,
                error_message=g_msg,
                remote_status=g_code,
            )

        if channel == "spawn":
            return await self._handle_spawn(ag, cred, driver, request, idem, fp)
        if channel == "steer":
            return await self._handle_steer(ag, cred, driver, request, idem, fp)
        return await self._handle_continue(ag, cred, driver, request, idem, fp)

    async def _handle_spawn(
        self,
        ag: AgentIdentity,
        cred: dict[str, Any],
        driver: TaskDriver,
        request: SendRequest,
        idem: str,
        fp: str,
    ) -> SendReceipt:
        conv_id = self.registry.new_id("gweb-")
        local_id = self.registry.new_id("req-")
        cmd_id = self.registry.new_id("cmd-")
        marker = f"ST-{self.registry.new_id('')[:8]}"

        outcome, info = self.registry.reserve_gemini_web_spawn(
            account_id=ag.account_id,
            agent_id=request.agent_id,
            profile_ref=str(cred["profile_ref"]),
            conversation_id=conv_id,
            local_request_id=local_id,
            command_id=cmd_id,
            idempotency_key=idem,
            payload_fingerprint=fp,
            marker=marker,
            correlation_id=request.correlation_id,
        )
        if outcome == "idempotency_conflict":
            return self._reject_receipt(
                account_id=ag.account_id,
                agent_id=request.agent_id,
                channel="spawn",
                conversation_id=None,
                idempotency_key=idem,
                error_code="idempotency_conflict",
                error_message="idempotency_key already used with a different payload.",
            )

        try:
            obs = await driver.spawn(marker, request.content)
        except DriverError as exc:
            self.registry.record_gemini_web_observation(
                local_id,
                operation_status=OperationStatus.INDETERMINATE_DELIVERY.value,
                remote_status="reconcile_required",
                phase="reconcile_required",
                error_code=exc.code,
                error_message=exc.message,
                command_id=cmd_id,
                command_state="reconcile_required",
                reconcile_required=True,
                stale=True,
                stale_reason=exc.code,
                clear_active_on_terminal=False,
            )
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.GEMINI_APPS_WEB,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=conv_id,
                channel="spawn",
                idempotency_key=idem,
                accepted=False,
                status=OperationStatus.INDETERMINATE_DELIVERY.value,
                remote_status="reconcile_required",
                remote_metadata={"command_id": cmd_id, "generation": 1, "marker": marker, "stale": True},
                error_code=exc.code,
                error_message=exc.message,
            )

        return self._apply_post_submit_observation(
            ag=ag,
            cred=cred,
            local_id=local_id,
            conv_id=conv_id,
            cmd_id=cmd_id,
            channel="spawn",
            generation=1,
            marker=marker,
            idem=idem,
            obs=obs,
        )

    async def _handle_steer(
        self,
        ag: AgentIdentity,
        cred: dict[str, Any],
        driver: TaskDriver,
        request: SendRequest,
        idem: str,
        fp: str,
    ) -> SendReceipt:
        assert request.conversation_id is not None and request.target_local_request_id is not None
        cmd_id = self.registry.new_id("cmd-")
        outcome, info = self.registry.reserve_gemini_web_steer(
            account_id=ag.account_id,
            agent_id=request.agent_id,
            conversation_id=request.conversation_id,
            target_local_request_id=request.target_local_request_id,
            command_id=cmd_id,
            idempotency_key=idem,
            payload_fingerprint=fp,
        )
        if outcome != "reserved":
            return self._reject_receipt(
                account_id=ag.account_id,
                agent_id=request.agent_id,
                channel="steer",
                conversation_id=request.conversation_id,
                idempotency_key=idem,
                error_code=outcome,
                error_message=f"Cannot steer target run ({outcome}).",
                local_request_id=request.target_local_request_id,
            )

        worker = info["worker"]
        run = info["run"]
        locator = self._validate_locator(worker.get("restricted_thread_locator"))
        if not locator:
            self.registry.record_gemini_web_observation(
                request.target_local_request_id,
                operation_status=OperationStatus.INDETERMINATE_DELIVERY.value,
                remote_status="reconcile_required",
                phase="reconcile_required",
                error_code="missing_thread_binding",
                error_message="Worker lacks verified thread locator; cannot steer.",
                command_id=cmd_id,
                command_state="reconcile_required",
                reconcile_required=True,
                clear_active_on_terminal=False,
            )
            return self._reject_receipt(
                account_id=ag.account_id,
                agent_id=request.agent_id,
                channel="steer",
                conversation_id=request.conversation_id,
                idempotency_key=idem,
                error_code="missing_thread_binding",
                error_message="Worker lacks verified thread locator; cannot steer.",
                local_request_id=request.target_local_request_id,
            )

        try:
            obs = await driver.instruct(locator, run.get("turn_anchor") or run["marker"], request.content)
        except DriverError as exc:
            self.registry.record_gemini_web_observation(
                request.target_local_request_id,
                operation_status=OperationStatus.DELIVERY_OBSERVED.value,
                remote_status="reconcile_required",
                phase=run["phase"],
                error_code=exc.code,
                error_message=exc.message,
                command_id=cmd_id,
                command_state="reconcile_required",
                reconcile_required=True,
                stale=True,
                stale_reason=exc.code,
                clear_active_on_terminal=False,
            )
            return SendReceipt(
                local_request_id=request.target_local_request_id,
                provider=Provider.GEMINI_APPS_WEB,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=request.conversation_id,
                channel="steer",
                idempotency_key=idem,
                accepted=False,
                status=OperationStatus.INDETERMINATE_DELIVERY.value,
                remote_status="reconcile_required",
                remote_metadata={"command_id": cmd_id, "generation": info["generation"], "stale": True},
                error_code=exc.code,
                error_message=exc.message,
            )

        extra = obs.extra_metadata or {}
        if extra.get("unexpected_followup_started"):
            self.registry.record_gemini_web_observation(
                request.target_local_request_id,
                operation_status=OperationStatus.INDETERMINATE_DELIVERY.value,
                remote_status="reconcile_required",
                phase="reconcile_required",
                error_code="steer_created_unexpected_followup",
                error_message="Steer raced completion and started an unexpected follow-up run; mutations blocked pending reconciliation.",
                command_id=cmd_id,
                command_state="reconcile_required",
                reconcile_required=True,
                clear_active_on_terminal=False,
            )
            return SendReceipt(
                local_request_id=request.target_local_request_id,
                provider=Provider.GEMINI_APPS_WEB,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=request.conversation_id,
                channel="steer",
                idempotency_key=idem,
                accepted=False,
                status=OperationStatus.INDETERMINATE_DELIVERY.value,
                remote_status="reconcile_required",
                remote_metadata={"command_id": cmd_id, "generation": info["generation"], "reconcile_required": True},
                error_code="steer_created_unexpected_followup",
                error_message="Steer raced completion and started an unexpected follow-up run.",
            )

        if obs.phase == "completed" and extra.get("steer_raced_completion"):
            op_st, rem_st, run_ph = _map_observation_to_statuses(obs)
            self.registry.record_gemini_web_observation(
                request.target_local_request_id,
                operation_status=op_st,
                remote_status=rem_st,
                phase=run_ph,
                turn_anchor=obs.turn_ref,
                reply_text=obs.answer,
                terminal_evidence_digest=_digest_evidence(obs.terminal_evidence),
                remote_metadata={"command_id": cmd_id, "steer_applied": False, "steer_raced_completion": True},
                command_id=cmd_id,
                command_state="raced_completion",
                source=obs.source,
            )
            return SendReceipt(
                local_request_id=request.target_local_request_id,
                provider=Provider.GEMINI_APPS_WEB,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=request.conversation_id,
                channel="steer",
                idempotency_key=idem,
                accepted=False,
                provider_acknowledged=True,
                status=op_st,
                remote_status=rem_st,
                remote_metadata={"command_id": cmd_id, "generation": info["generation"], "steer_applied": False, "steer_raced_completion": True},
                reply=obs.answer,
                error_code="steer_raced_completion",
                error_message="Run completed before steer instruction could be applied.",
            )

        op_st, rem_st, run_ph = _map_observation_to_statuses(obs)
        self.registry.record_gemini_web_observation(
            request.target_local_request_id,
            operation_status=op_st,
            remote_status=rem_st,
            phase=run_ph,
            turn_anchor=obs.turn_ref,
            reply_text=obs.answer,
            partial_text=obs.partial_text,
            terminal_evidence_digest=_digest_evidence(obs.terminal_evidence),
            error_code=obs.error_code,
            error_message=obs.error_message,
            remote_metadata={"command_id": cmd_id, "steer_applied": True, "generation": info["generation"]},
            command_id=cmd_id,
            command_state="completed",
            source=obs.source,
        )
        return SendReceipt(
            local_request_id=request.target_local_request_id,
            provider=Provider.GEMINI_APPS_WEB,
            account_id=ag.account_id,
            agent_id=request.agent_id,
            conversation_id=request.conversation_id,
            channel="steer",
            idempotency_key=idem,
            accepted=True,
            provider_acknowledged=True,
            observed_activation=True,
            status=op_st,
            remote_status=rem_st,
            remote_metadata={"command_id": cmd_id, "generation": info["generation"], "steer_applied": True},
            reply=obs.answer,
        )

    async def _handle_continue(
        self,
        ag: AgentIdentity,
        cred: dict[str, Any],
        driver: TaskDriver,
        request: SendRequest,
        idem: str,
        fp: str,
    ) -> SendReceipt:
        assert request.conversation_id is not None and request.target_local_request_id is not None
        new_local_id = self.registry.new_id("req-")
        cmd_id = self.registry.new_id("cmd-")
        marker = f"ST-{self.registry.new_id('')[:8]}"

        outcome, info = self.registry.reserve_gemini_web_continue(
            account_id=ag.account_id,
            agent_id=request.agent_id,
            conversation_id=request.conversation_id,
            target_local_request_id=request.target_local_request_id,
            new_local_request_id=new_local_id,
            command_id=cmd_id,
            idempotency_key=idem,
            payload_fingerprint=fp,
            marker=marker,
            correlation_id=request.correlation_id,
        )
        if outcome != "reserved":
            return self._reject_receipt(
                account_id=ag.account_id,
                agent_id=request.agent_id,
                channel="continue",
                conversation_id=request.conversation_id,
                idempotency_key=idem,
                error_code=outcome,
                error_message=f"Cannot continue worker ({outcome}).",
            )

        worker = info["worker"]
        prev_run = info["prev_run"]
        locator = self._validate_locator(worker.get("restricted_thread_locator"))
        if not locator:
            self.registry.record_gemini_web_observation(
                new_local_id,
                operation_status=OperationStatus.INDETERMINATE_DELIVERY.value,
                remote_status="reconcile_required",
                phase="reconcile_required",
                error_code="missing_thread_binding",
                error_message="Worker lacks verified thread locator; cannot continue.",
                command_id=cmd_id,
                command_state="reconcile_required",
                reconcile_required=True,
                clear_active_on_terminal=False,
            )
            return self._reject_receipt(
                account_id=ag.account_id,
                agent_id=request.agent_id,
                channel="continue",
                conversation_id=request.conversation_id,
                idempotency_key=idem,
                error_code="missing_thread_binding",
                error_message="Worker lacks verified thread locator; cannot continue.",
                local_request_id=new_local_id,
            )

        try:
            obs = await driver.instruct(locator, prev_run.get("turn_anchor") or prev_run["marker"], f"[{marker}] {request.content}")
        except DriverError as exc:
            self.registry.record_gemini_web_observation(
                new_local_id,
                operation_status=OperationStatus.INDETERMINATE_DELIVERY.value,
                remote_status="reconcile_required",
                phase="reconcile_required",
                error_code=exc.code,
                error_message=exc.message,
                command_id=cmd_id,
                command_state="reconcile_required",
                reconcile_required=True,
                stale=True,
                stale_reason=exc.code,
                clear_active_on_terminal=False,
            )
            return SendReceipt(
                local_request_id=new_local_id,
                provider=Provider.GEMINI_APPS_WEB,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=request.conversation_id,
                channel="continue",
                idempotency_key=idem,
                accepted=False,
                status=OperationStatus.INDETERMINATE_DELIVERY.value,
                remote_status="reconcile_required",
                remote_metadata={"command_id": cmd_id, "generation": info["generation"], "marker": marker, "stale": True},
                error_code=exc.code,
                error_message=exc.message,
            )

        return self._apply_post_submit_observation(
            ag=ag,
            cred=cred,
            local_id=new_local_id,
            conv_id=request.conversation_id,
            cmd_id=cmd_id,
            channel="continue",
            generation=info["generation"],
            marker=marker,
            idem=idem,
            obs=obs,
        )

    def _apply_post_submit_observation(
        self,
        *,
        ag: AgentIdentity,
        cred: dict[str, Any],
        local_id: str,
        conv_id: str,
        cmd_id: str,
        channel: str,
        generation: int,
        marker: str,
        idem: str,
        obs: Observation,
    ) -> SendReceipt:
        expected_acct = cred.get("expected_account_label")
        if expected_acct and obs.account_label and obs.account_label != expected_acct:
            self.registry.record_gemini_web_observation(
                local_id,
                operation_status=OperationStatus.INDETERMINATE_DELIVERY.value,
                remote_status="reconcile_required",
                phase="reconcile_required",
                error_code="account_mismatch",
                error_message="Observed wrong Google account after redirect.",
                command_id=cmd_id,
                command_state="reconcile_required",
                reconcile_required=True,
                clear_active_on_terminal=False,
            )
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.GEMINI_APPS_WEB,
                account_id=ag.account_id,
                agent_id=ag.agent_id,
                conversation_id=conv_id,
                channel=channel,
                idempotency_key=idem,
                accepted=False,
                status=OperationStatus.INDETERMINATE_DELIVERY.value,
                remote_status="reconcile_required",
                remote_metadata={"command_id": cmd_id, "generation": generation, "marker": marker},
                error_code="account_mismatch",
                error_message="Observed wrong Google account after redirect.",
            )

        validated_locator = self._validate_locator(obs.thread_ref)
        if not validated_locator:
            self.registry.record_gemini_web_observation(
                local_id,
                operation_status=OperationStatus.INDETERMINATE_DELIVERY.value,
                remote_status="reconcile_required",
                phase="reconcile_required",
                error_code=obs.error_code or "missing_thread_binding",
                error_message=obs.error_message or "No valid https://gemini.google.com thread locator observed after submit.",
                command_id=cmd_id,
                command_state="reconcile_required",
                reconcile_required=True,
                clear_active_on_terminal=False,
            )
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.GEMINI_APPS_WEB,
                account_id=ag.account_id,
                agent_id=ag.agent_id,
                conversation_id=conv_id,
                channel=channel,
                idempotency_key=idem,
                accepted=False,
                status=OperationStatus.INDETERMINATE_DELIVERY.value,
                remote_status="reconcile_required",
                remote_metadata={"command_id": cmd_id, "generation": generation, "marker": marker},
                error_code=obs.error_code or "missing_thread_binding",
                error_message=obs.error_message or "No valid thread locator observed after submit.",
            )

        op_st, rem_st, run_ph = _map_observation_to_statuses(obs)
        reconcile = op_st == OperationStatus.INDETERMINATE_DELIVERY.value
        fp_thread = hashlib.sha256(f"{ag.account_id}:{validated_locator}".encode("utf-8")).hexdigest()[:24]
        self.registry.record_gemini_web_observation(
            local_id,
            operation_status=op_st,
            remote_status=rem_st,
            phase=run_ph,
            restricted_thread_locator=validated_locator,
            thread_fingerprint=fp_thread,
            turn_anchor=obs.turn_ref,
            reply_text=obs.answer if op_st == OperationStatus.RESPONSE_RECEIVED.value else None,
            partial_text=obs.partial_text,
            terminal_evidence_digest=_digest_evidence(obs.terminal_evidence),
            error_code=obs.error_code,
            error_message=obs.error_message,
            remote_metadata={
                "command_id": cmd_id,
                "generation": generation,
                "marker": marker,
                "thread_fingerprint": fp_thread,
                **(obs.extra_metadata or {}),
            },
            command_id=cmd_id,
            command_state="reconcile_required" if reconcile else "completed",
            reconcile_required=reconcile,
            source=obs.source,
        )
        return SendReceipt(
            local_request_id=local_id,
            provider=Provider.GEMINI_APPS_WEB,
            account_id=ag.account_id,
            agent_id=ag.agent_id,
            conversation_id=conv_id,
            channel=channel,
            idempotency_key=idem,
            accepted=op_st in (OperationStatus.DELIVERY_OBSERVED.value, OperationStatus.RESPONSE_RECEIVED.value),
            provider_acknowledged=not reconcile,
            observed_activation=op_st in (OperationStatus.DELIVERY_OBSERVED.value, OperationStatus.RESPONSE_RECEIVED.value),
            status=op_st,
            remote_status=rem_st,
            remote_metadata={
                "command_id": cmd_id,
                "generation": generation,
                "marker": marker,
                "thread_fingerprint": fp_thread,
                "source": obs.source,
            },
            reply=obs.answer if op_st == OperationStatus.RESPONSE_RECEIVED.value else None,
            error_code=obs.error_code,
            error_message=obs.error_message,
        )

    async def get_result(self, agent_id: str, local_request_id: str) -> OperationResult:
        ag = self.registry.get_agent(agent_id)
        if not ag:
            raise ValueError(f"unknown agent {agent_id}")
        op = self.registry.get_operation(local_request_id)
        run = self.registry.get_gemini_web_run(local_request_id)
        if not op or not run or op["account_id"] != ag.account_id or op["agent_id"] != agent_id:
            raise PermissionError("unknown or unauthorized operation")

        if op["status"] in _TERMINAL_OP_STATUSES:
            return self._op_to_result(op, run)

        worker = self.registry.get_gemini_web_worker(run["conversation_id"])
        locator = self._validate_locator(worker.get("restricted_thread_locator")) if worker else None
        if not locator:
            return self._op_to_result(op, run)

        _acc, cred = self._load_cred(ag.account_id)
        driver = self._driver_for(cred)
        try:
            obs = await driver.observe(locator)
        except DriverError as exc:
            if exc.code == "page_not_bound":
                try:
                    obs = await driver.reopen(locator, run["marker"])
                except DriverError as exc2:
                    # Preserve last known state with stale=True; NEVER label browser loss a remote failure!
                    self.registry.record_gemini_web_observation(
                        local_request_id,
                        operation_status=op["status"],
                        remote_status=op.get("remote_status") or run["phase"],
                        phase=run["phase"],
                        stale=True,
                        stale_reason=exc2.code,
                        clear_active_on_terminal=False,
                    )
                    updated_op = self.registry.get_operation(local_request_id) or op
                    updated_run = self.registry.get_gemini_web_run(local_request_id) or run
                    return self._op_to_result(updated_op, updated_run)
            else:
                self.registry.record_gemini_web_observation(
                    local_request_id,
                    operation_status=op["status"],
                    remote_status=op.get("remote_status") or run["phase"],
                    phase=run["phase"],
                    stale=True,
                    stale_reason=exc.code,
                    clear_active_on_terminal=False,
                )
                updated_op = self.registry.get_operation(local_request_id) or op
                updated_run = self.registry.get_gemini_web_run(local_request_id) or run
                return self._op_to_result(updated_op, updated_run)

        op_st, rem_st, run_ph = _map_observation_to_statuses(obs)
        self.registry.record_gemini_web_observation(
            local_request_id,
            operation_status=op_st,
            remote_status=rem_st,
            phase=run_ph,
            turn_anchor=obs.turn_ref,
            reply_text=obs.answer if op_st == OperationStatus.RESPONSE_RECEIVED.value else None,
            partial_text=obs.partial_text,
            terminal_evidence_digest=_digest_evidence(obs.terminal_evidence),
            error_code=obs.error_code,
            error_message=obs.error_message,
            remote_metadata=obs.extra_metadata,
            reconcile_required=(op_st == OperationStatus.INDETERMINATE_DELIVERY.value),
            stale=False,
            stale_reason=None,
            source=obs.source,
        )
        updated_op = self.registry.get_operation(local_request_id) or op
        updated_run = self.registry.get_gemini_web_run(local_request_id) or run
        return self._op_to_result(updated_op, updated_run)

    async def wait_result(
        self,
        agent_id: str,
        local_request_id: str,
        *,
        timeout_s: int = 60,
        poll_interval_s: float = 0.25,
    ) -> OperationResult:
        deadline = time.monotonic() + max(0.05, float(timeout_s))
        stop_waiting_remote = frozenset({"auth_required", "automation_blocked", "needs_attention", "quota_exhausted"})
        delay = max(0.05, float(poll_interval_s))
        last = await self.get_result(agent_id, local_request_id)
        while last.status not in _TERMINAL_OP_STATUSES and (last.remote_status or "") not in stop_waiting_remote:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            await asyncio.sleep(min(delay, remaining))
            delay = min(delay * 1.5, 2.0)
            last = await self.get_result(agent_id, local_request_id)
        if last.status not in _TERMINAL_OP_STATUSES and not last.error_code:
            # Timeout ends local waiting only — never labels the remote task failed.
            last.error_code = "wait_timeout"
            last.error_message = f"Local wait timed out after {timeout_s}s; remote task may still be running."
        return last

    async def cancel_operation(self, agent_id: str, local_request_id: str) -> OperationResult:
        ag = self.registry.get_agent(agent_id)
        if not ag:
            raise ValueError(f"unknown agent {agent_id}")
        status_key, info = self.registry.mark_gemini_web_cancel_requested(
            local_request_id,
            account_id=ag.account_id,
            agent_id=agent_id,
        )
        if status_key == "unauthorized" or info is None:
            raise PermissionError("unknown or unauthorized operation")
        if status_key == "already_terminal":
            return self._op_to_result(info["operation"], info["run"])
        if status_key == "stale_generation":
            res = self._op_to_result(info["operation"], info["run"])
            res.error_code = "stale_generation"
            res.error_message = "Target run is not the active generation; refusing to click Stop."
            return res

        worker = info["worker"]
        run = info["run"]
        op = info["operation"]
        locator = self._validate_locator(worker.get("restricted_thread_locator")) if worker else None
        if not locator:
            res = self._op_to_result(op, run)
            res.error_code = "missing_thread_binding"
            res.error_message = "No bound thread locator available to issue Stop."
            return res

        _acc, cred = self._load_cred(ag.account_id)
        driver = self._driver_for(cred)
        try:
            obs = await driver.stop(locator, run.get("turn_anchor") or run["marker"])
        except DriverError as exc:
            # Keep last confirmed state + cancel_requested=True; NEVER claim cancelled on click/disconnect!
            self.registry.record_gemini_web_observation(
                local_request_id,
                operation_status=op["status"],
                remote_status="cancel_requested",
                phase=run["phase"],
                stale=True,
                stale_reason=exc.code,
                clear_active_on_terminal=False,
            )
            updated_op = self.registry.get_operation(local_request_id) or op
            updated_run = self.registry.get_gemini_web_run(local_request_id) or run
            res = self._op_to_result(updated_op, updated_run)
            res.error_code = exc.code
            res.error_message = exc.message
            return res

        # If final answer won the stop race, retain completed!
        op_st, rem_st, run_ph = _map_observation_to_statuses(obs)
        if obs.phase == "stopped" and not obs.terminal_evidence:
            # Click without verified termination stays cancel_requested, NOT cancelled!
            op_st = op["status"]
            rem_st = "cancel_requested"
            run_ph = run["phase"]

        self.registry.record_gemini_web_observation(
            local_request_id,
            operation_status=op_st,
            remote_status=rem_st,
            phase=run_ph,
            turn_anchor=obs.turn_ref,
            reply_text=obs.answer if op_st == OperationStatus.RESPONSE_RECEIVED.value else None,
            partial_text=obs.partial_text,
            terminal_evidence_digest=_digest_evidence(obs.terminal_evidence),
            source=obs.source,
        )
        updated_op = self.registry.get_operation(local_request_id) or op
        updated_run = self.registry.get_gemini_web_run(local_request_id) or run
        return self._op_to_result(updated_op, updated_run)

    async def conversations(self, request: ConversationRequest) -> ConversationPage:
        ag = self.registry.get_agent(request.agent_id)
        if not ag:
            raise ValueError(f"unknown agent {request.agent_id}")
        workers = self.registry.list_gemini_web_workers(account_id=ag.account_id, agent_id=request.agent_id)
        items = [
            ConversationIdentity(
                conversation_id=w["conversation_id"],
                agent_id=request.agent_id,
                provider=Provider.GEMINI_APPS_WEB,
                account_id=ag.account_id,
                native_conversation_id=w.get("thread_fingerprint"),
                title=f"Gemini Task Worker (gen={w['generation']}, active={w.get('active_request_id') or 'idle'})",
            )
            for w in workers[: request.limit]
        ]
        return ConversationPage(conversations=items, next_cursor=None)

    async def history(self, request: HistoryRequest) -> MessagePage:
        ag = self.registry.get_agent(request.agent_id)
        if not ag:
            raise ValueError(f"unknown agent {request.agent_id}")
        runs = self.registry.list_gemini_web_runs(
            conversation_id=request.conversation_id,
            account_id=ag.account_id,
            agent_id=request.agent_id,
        )
        msgs: list[Message] = []
        for r in runs[: request.limit]:
            op = self.registry.get_operation(r["local_request_id"])
            if op and op.get("reply_text") is not None:
                msgs.append(
                    Message(
                        message_id=r["local_request_id"],
                        conversation_id=r["conversation_id"],
                        agent_id=request.agent_id,
                        account_id=ag.account_id,
                        provider=Provider.GEMINI_APPS_WEB,
                        role="agent",
                        content=op["reply_text"],
                        correlation_id=op.get("correlation_id"),
                    )
                )
        return MessagePage(messages=msgs, next_cursor=None)

    async def invoke_native(self, request: NativeOperationRequest) -> NativeOperationResult:
        ag = self.registry.get_agent(request.agent_id)
        if not ag:
            return NativeOperationResult(success=False, operation=request.operation, error="unknown agent")
        op = (request.operation or "").strip()
        params = dict(request.params or {})
        _acc, cred = self._load_cred(ag.account_id)

        if op == "preflight":
            try:
                pf = await self._driver_for(cred).preflight()
                gate_err = _check_preflight_gates(pf, expected_account=cred.get("expected_account_label"))
                return NativeOperationResult(
                    success=(gate_err is None),
                    operation=op,
                    data={"preflight": pf, "blocked_code": gate_err[0] if gate_err else None},
                    error=gate_err[1] if gate_err else None,
                )
            except DriverError as exc:
                return NativeOperationResult(success=False, operation=op, error=f"{exc.code}: {exc.message}")

        if op == "reconcile":
            affected = self.registry.reconcile_gemini_web_send_started(ag.account_id)
            return NativeOperationResult(success=True, operation=op, data={"reconciled_commands": len(affected)})

        if op == "release_worker":
            conv_id = str(params.get("conversation_id") or "").strip()
            if not conv_id:
                return NativeOperationResult(success=False, operation=op, error="conversation_id is required")
            status_key, worker = self.registry.release_gemini_web_worker(
                conv_id,
                account_id=ag.account_id,
                agent_id=request.agent_id,
            )
            if status_key != "released" or worker is None:
                return NativeOperationResult(success=False, operation=op, error=f"cannot release worker ({status_key})")
            locator = self._validate_locator(worker.get("restricted_thread_locator"))
            if locator:
                try:
                    await self._driver_for(cred).release(locator)
                except DriverError:
                    pass
            return NativeOperationResult(success=True, operation=op, data={"released": True, "conversation_id": conv_id})

        if op == "inspect_worker":
            conv_id = str(params.get("conversation_id") or "").strip()
            if conv_id:
                w = self.registry.get_gemini_web_worker(conv_id)
                if w is None or w["account_id"] != ag.account_id or w["agent_id"] != request.agent_id:
                    return NativeOperationResult(success=False, operation=op, error="unknown or unauthorized worker")
                return NativeOperationResult(success=True, operation=op, data=self._safe_worker_summary(w))
            ws = self.registry.list_gemini_web_workers(account_id=ag.account_id, agent_id=request.agent_id)
            return NativeOperationResult(success=True, operation=op, data={"workers": [self._safe_worker_summary(w) for w in ws]})

        return NativeOperationResult(success=False, operation=op, error=f"unsupported native operation: {op}")

    @staticmethod
    def _safe_worker_summary(worker: dict[str, Any]) -> dict[str, Any]:
        """Return scoped worker summary WITHOUT exposing restricted local locator or profile secrets."""
        return {
            "conversation_id": worker["conversation_id"],
            "account_id": worker["account_id"],
            "agent_id": worker["agent_id"],
            "thread_fingerprint": worker.get("thread_fingerprint"),
            "has_bound_thread": bool(worker.get("restricted_thread_locator")),
            "active_request_id": worker.get("active_request_id"),
            "generation": worker["generation"],
            "revision": worker["revision"],
            "reconcile_required": bool(worker.get("reconcile_required")),
            "last_seen_at": worker.get("last_seen_at"),
            "released_at": worker.get("released_at"),
        }
