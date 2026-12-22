"""Meta Muse adapter backed by pinned upstream muse-cli."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import time
from typing import Any, Optional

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
from ..security import (
    SecurityValidationError,
    canonical_muse_binding_id,
    resolve_trusted_muse_profile,
    sanitize_error,
)
from .base import AgentAdapter
from .openai_dots import DefinitiveTransportError, IndeterminateTransportError, UnsupportedOperation

# Narrow per-(account, conversation) lock registry to serialize Muse sends
# whose upstream CLI correlates replies by polling history sequence numbers.
_CONVERSATION_LOCKS: dict[tuple[str, str], asyncio.Lock] = {}


def _conversation_lock(account_id: str, conversation_id: Optional[str]) -> asyncio.Lock:
    key = (account_id, conversation_id or "__main__")
    lock = _CONVERSATION_LOCKS.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _CONVERSATION_LOCKS[key] = lock
    return lock


@asynccontextmanager
async def _cross_process_conversation_lock(db_path: Path, account_id: str, conversation_id: Optional[str]):
    """Non-blocking cross-process fcntl file lock keyed by (account_id, conversation_id) (STS-R8-001)."""
    locks_dir = db_path.parent / "locks"
    locks_dir.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256(f"{account_id}:{conversation_id or '__main__'}".encode("utf-8")).hexdigest()[:24]
    lock_file = locks_dir / f"muse-{digest}.lock"
    fd = os.open(str(lock_file), os.O_RDWR | os.O_CREAT, 0o600)
    try:
        await asyncio.to_thread(fcntl.flock, fd, fcntl.LOCK_EX)
        yield
    finally:
        try:
            await asyncio.to_thread(fcntl.flock, fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


def _is_genuine_muse_reply(msg: dict[str, Any], baseline_seq: int) -> tuple[bool, Optional[str], Optional[str]]:
    """Filter out proactive pushes, self-references, incomplete streams, stale messages,
    and replies lacking a stable message_id (R7-007, STS-R8-001).

    Returns (is_valid, message_id, text).
    """
    seq = msg.get("seq")
    if not isinstance(seq, int) or seq <= baseline_seq:
        return False, None, None
    event_name = msg.get("event_name")
    if event_name is not None and event_name != "message.assistant":
        return False, None, None
    if msg.get("proactive") or msg.get("self_reference") or msg.get("kind") in ("push", "proactive"):
        return False, None, None
    payload = msg.get("payload") if isinstance(msg.get("payload"), dict) else {}
    if payload.get("proactive") or payload.get("self_reference"):
        return False, None, None
    status = msg.get("status") if "status" in msg else payload.get("status")
    if status is not None and str(status).lower() not in ("completed", "done", "final"):
        return False, None, None
    role = str(msg.get("role") or payload.get("role") or "").lower()
    if role not in ("assistant", "agent", "muse"):
        return False, None, None
    text = msg.get("text")
    if text is None:
        text = payload.get("display_text") or payload.get("content") or msg.get("content")
    if not isinstance(text, str) or not text.strip():
        return False, None, None
    mid = msg.get("message_id") or payload.get("message_id") or msg.get("id")
    if not isinstance(mid, str) or not mid.strip():
        return False, None, None
    return True, mid.strip(), text


def _default_muse_binary() -> Optional[str]:
    env_bin = os.environ.get("STRATOSPHERE_MUSE_CLI")
    if env_bin:
        return env_bin if (os.path.isfile(env_bin) and os.access(env_bin, os.X_OK)) else shutil.which(env_bin)
    repo_venv_bin = Path(__file__).resolve().parents[3] / ".venv-dots-bridge" / "bin" / "muse-cli"
    if repo_venv_bin.is_file() and os.access(repo_venv_bin, os.X_OK):
        return str(repo_venv_bin)
    return shutil.which("muse-cli")


class MuseTransport:
    async def status(self, timeout: int = 15) -> dict[str, Any]:
        raise UnsupportedOperation("no muse transport configured")

    async def health_check(self, timeout: int = 15) -> bool:
        try:
            res = await self.status(timeout=timeout)
            return isinstance(res, dict) and bool(res.get("vm_id"))
        except Exception:
            return False

    async def send(
        self,
        account_id: str,
        agent_id: str,
        content: str,
        conversation_id: Optional[str] = None,
        timeout: int = 60,
        wait: bool = False,
    ) -> dict[str, Any]:
        raise UnsupportedOperation("no muse transport configured")

    async def history(
        self,
        account_id: str,
        agent_id: str,
        conversation_id: Optional[str] = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        raise UnsupportedOperation("no muse transport configured")

    async def threads(self, timeout: int = 30) -> list[dict[str, Any]]:
        raise UnsupportedOperation("no muse transport configured")


class NullMuseTransport(MuseTransport):
    pass


class MuseCliTransport(MuseTransport):
    """Transport via pinned upstream muse-cli binary with isolated HOME profile."""

    def __init__(self, binary: str, profile_dir: Path):
        self.binary = binary
        self.profile_dir = Path(profile_dir).resolve()

    def _sanitized_env(self) -> dict[str, str]:
        # Strip inherited MUSE_* overrides (e.g. MUSE_VM_ID, MUSE_NODE_ID) so a
        # parent environment cannot silently retarget the bound profile.
        env = {k: v for k, v in os.environ.items() if not k.upper().startswith("MUSE_")}
        env["HOME"] = str(self.profile_dir)
        env["MUSE_NO_UPDATE_CHECK"] = "1"
        return env

    async def _exec(self, args: list[str], timeout: float = 60.0, *, ambiguous_on_parse_error: bool = False) -> Any:
        proc = await asyncio.create_subprocess_exec(
            self.binary,
            *args,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=self._sanitized_env(),
        )
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.communicate()
            raise IndeterminateTransportError("muse_cli_timeout", "muse-cli timed out")

        err_text = stderr.decode("utf-8", errors="replace").strip()
        if proc.returncode != 0:
            lowered = err_text.lower()
            if any(tok in lowered for tok in ("cookie", "auth", "login", "unauthorized", "401", "403", "expired")):
                raise DefinitiveTransportError("muse_auth_required", "Muse profile is not authenticated", revoked=True)
            if ambiguous_on_parse_error:
                raise IndeterminateTransportError("muse_cli_error", f"muse-cli exited with code {proc.returncode}; delivery indeterminate")
            raise DefinitiveTransportError("muse_cli_error", f"muse-cli exited with code {proc.returncode}")

        text = stdout.decode("utf-8", errors="replace").strip()
        if not text:
            if ambiguous_on_parse_error:
                raise IndeterminateTransportError("muse_empty_output", "muse-cli returned empty output; delivery indeterminate")
            raise DefinitiveTransportError("muse_empty_output", "muse-cli returned empty output")
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            if ambiguous_on_parse_error:
                raise IndeterminateTransportError("muse_invalid_json", "muse-cli returned non-JSON output; delivery indeterminate")
            raise DefinitiveTransportError("muse_invalid_json", "muse-cli returned non-JSON output")

    async def status(self, timeout: float = 15.0) -> dict[str, Any]:
        data = await self._exec(["status"], timeout=timeout)
        if not isinstance(data, dict):
            raise DefinitiveTransportError("muse_invalid_status", "muse-cli status must return a JSON object")
        vm_id = data.get("vm_id")
        if not isinstance(vm_id, str) or not vm_id.strip():
            raise DefinitiveTransportError("muse_missing_vm_id", "muse-cli status missing valid vm_id")
        return {
            "vm_id": vm_id.strip(),
            "sessions": data.get("sessions"),
            "unread": data.get("unread"),
            "identity": data.get("identity"),
        }

    async def send(
        self,
        account_id: str,
        agent_id: str,
        content: str,
        conversation_id: Optional[str] = None,
        timeout: int = 60,
        wait: bool = False,
    ) -> dict[str, Any]:
        args = ["send", content, "--wait", str(timeout if wait else 0)]
        if conversation_id:
            args += ["--thread", conversation_id]
        exec_timeout = (timeout + 15) if wait else max(30, timeout)
        data = await self._exec(args, timeout=exec_timeout, ambiguous_on_parse_error=True)
        if not isinstance(data, dict) or data.get("sent") is not True:
            raise IndeterminateTransportError(
                "muse_invalid_send_response",
                "muse-cli send did not confirm sent=true; delivery state is indeterminate",
            )
        stream_id = data.get("stream")
        reply_obj = data.get("reply")
        reply_text: Optional[str] = None
        native_msg_id: Optional[str] = None
        if isinstance(reply_obj, dict):
            raw_text = reply_obj.get("text")
            if isinstance(raw_text, str):
                reply_text = raw_text
            raw_mid = reply_obj.get("message_id")
            if isinstance(raw_mid, str) and raw_mid.strip():
                native_msg_id = raw_mid.strip()
        return {
            "accepted": True,
            "native_execution_id": str(stream_id) if stream_id is not None else None,
            "native_message_id": native_msg_id,
            "conversation_id": conversation_id,
            "reply": reply_text,
            "note": data.get("note"),
        }

    async def history(
        self,
        account_id: str,
        agent_id: str,
        conversation_id: Optional[str] = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        args = ["history", "--limit", str(limit)]
        if conversation_id:
            args += ["--thread", conversation_id]
        data = await self._exec(args, timeout=60)
        if isinstance(data, list):
            raw_msgs = data
        elif isinstance(data, dict) and isinstance(data.get("messages"), list):
            raw_msgs = data["messages"]
        else:
            raise DefinitiveTransportError("muse_invalid_history", "muse-cli history returned invalid payload")
        validated = []
        for item in raw_msgs:
            if not isinstance(item, dict):
                raise DefinitiveTransportError("muse_invalid_history_entry", "muse-cli history contains non-object entry")
            validated.append(item)
        return {"messages": validated}

    async def threads(self, timeout: int = 30) -> list[dict[str, Any]]:
        data = await self._exec(["threads"], timeout=timeout)
        if not isinstance(data, list):
            raise DefinitiveTransportError("muse_invalid_threads", "muse-cli threads must return a JSON list")
        out = []
        for item in data:
            if not isinstance(item, dict) or not item.get("session_id"):
                raise DefinitiveTransportError("muse_invalid_thread_entry", "muse-cli threads entry missing session_id")
            out.append(item)
        return out


def _transport_for_account(registry, credentials, account_id: str) -> MuseTransport:
    acc = registry.get_account(account_id)
    if not acc or not acc.credential_ref:
        return NullMuseTransport()
    cred = credentials.get(acc.credential_ref)
    if not isinstance(cred, dict):
        return NullMuseTransport()
    profile_name = cred.get("muse_profile")
    if not profile_name:
        return NullMuseTransport()
    try:
        _, profile_dir = resolve_trusted_muse_profile(profile_name, create=False)
    except SecurityValidationError:
        return NullMuseTransport()
    if not profile_dir.is_dir():
        return NullMuseTransport()
    binary = _default_muse_binary()
    if not binary:
        return NullMuseTransport()
    return MuseCliTransport(binary, profile_dir)


def _transport() -> MuseTransport:
    return NullMuseTransport()


def _caps(agent_id: str, transport_configured: bool, verified: bool) -> CapabilityManifest:
    s = SupportLevel.EMULATED if (transport_configured and verified) else SupportLevel.UNKNOWN
    q = QualificationStatus.IMPLEMENTED_NOT_LIVE if (transport_configured and verified) else QualificationStatus.UNVERIFIED
    return CapabilityManifest(
        provider=Provider.META_MUSE,
        agent_id=agent_id,
        capabilities=[
            Capability(name="account_authenticate", support=SupportLevel.EMULATED, qualification=QualificationStatus.IMPLEMENTED_NOT_LIVE, notes="Operator-owned muse-cli profile verified via `muse-cli status` and bound to vm_id."),
            Capability(name="agent_discovery", support=SupportLevel.EMULATED, qualification=QualificationStatus.IMPLEMENTED_NOT_LIVE),
            Capability(name="send_message", support=s, qualification=q, notes="Via pinned muse-cli send with per-conversation serialization."),
            Capability(name="response_retrieval", support=s, qualification=q, notes="Synchronous --wait and asynchronous baseline-seq history polling via get_result/wait_result."),
            Capability(name="conversation_history", support=s, qualification=q, notes="Via muse-cli history."),
            Capability(name="side_chat_access", support=s, qualification=q, notes="Via muse-cli threads and --thread."),
            Capability(name="event_observation", support=SupportLevel.UNKNOWN, qualification=QualificationStatus.UNVERIFIED),
            Capability(name="attachments", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.UNVERIFIED),
            Capability(name="execution_control", support=SupportLevel.UNSUPPORTED, qualification=QualificationStatus.UNVERIFIED),
        ],
    )


def _max_seq(messages: list[dict[str, Any]]) -> int:
    best = 0
    for m in messages:
        seq = m.get("seq")
        if isinstance(seq, int) and seq > best:
            best = seq
    return best


class MuseAdapter(AgentAdapter):
    provider = "meta-muse"

    def __init__(self, registry, credentials, *, transport_factory=None):
        self.registry = registry
        self.credentials = credentials
        self._transport_factory = transport_factory

    def _get_transport(self, account_id: str) -> MuseTransport:
        if self._transport_factory is not None:
            return self._transport_factory(account_id)
        return _transport_for_account(self.registry, self.credentials, account_id)

    async def _verify_live_identity(self, acc: AccountIdentity, t: MuseTransport) -> tuple[bool, Optional[str], Optional[str], bool]:
        """Centralized fail-closed live identity check for all read & write Muse ops (STS-R8-002).

        Returns (ok, error_code, error_message, revoked).
        """
        if isinstance(t, NullMuseTransport):
            return False, "muse_transport_unavailable", "Muse transport is not configured", False
        try:
            st = await t.status(timeout=10)
        except DefinitiveTransportError as exc:
            new_state = VerificationState.REVOKED.value if exc.revoked else VerificationState.DEGRADED.value
            self.registry.update_account_verification(acc.account_id, new_state, evidence={"error_code": exc.code})
            return False, exc.code, exc.message, exc.revoked
        except IndeterminateTransportError as exc:
            self.registry.update_account_verification(acc.account_id, VerificationState.DEGRADED.value, evidence={"error_code": exc.code})
            return False, "identity_verification_failed", "Could not verify Muse profile identity", False
        live_vm = st.get("vm_id")
        if acc.external_account_id and live_vm != acc.external_account_id:
            drift_ev = {"error_code": "identity_drift", "expected_vm_id": acc.external_account_id, "observed_vm_id": live_vm}
            self.registry.update_account_verification(acc.account_id, VerificationState.DEGRADED.value, evidence=drift_ev)
            return False, "identity_drift", "Muse profile vm_id changed from enrolled identity; re-verify required", False
        return True, None, None, False

    async def discover_accounts(self):
        return self.registry.list_accounts(Provider.META_MUSE)

    async def authenticate(self, request: AuthRequest) -> AuthResult:
        creds_in = dict(request.credentials or {})
        if creds_in.get("muse_config_dir") or creds_in.get("muse_cli_binary"):
            return AuthResult(
                success=False,
                provider=Provider.META_MUSE,
                error_code="untrusted_profile_path",
                error="Arbitrary muse_config_dir or muse_cli_binary paths are not permitted; specify a trusted muse_profile name.",
                requires_interaction=True,
            )

        profile_name_raw = creds_in.get("muse_profile")
        if not profile_name_raw:
            if not (creds_in.get("sdk_token") or creds_in.get("cookie")):
                return AuthResult(
                    success=False,
                    provider=Provider.META_MUSE,
                    error_code="missing_profile",
                    error="Provide muse_profile (e.g. 'primary') prepared by scripts/setup-transports.sh.",
                    requires_interaction=True,
                    interaction_hint="Run scripts/setup-transports.sh, authenticate the profile via muse-cli auth export, and enroll with muse_profile='primary'.",
                )
            account_id = self.registry.new_id("muse-")
            cred_ref = f"muse:{account_id}"
            self.credentials.put(cred_ref, {"alias": request.alias, "verification_status": VerificationState.REGISTERED.value})
            identity = AccountIdentity(
                account_id=account_id,
                provider=Provider.META_MUSE,
                alias=request.alias,
                display_name=request.alias,
                credential_ref=cred_ref,
                verification_status=VerificationState.REGISTERED.value,
            )
            self.registry.upsert_account(identity)
            agent_id = self.registry.new_id("muse-")
            self.registry.upsert_agent(AgentIdentity(agent_id=agent_id, provider=Provider.META_MUSE, account_id=account_id, display_name=request.alias))
            return AuthResult(
                success=True,
                account_id=account_id,
                provider=Provider.META_MUSE,
                identity=identity,
                verified=False,
                requires_interaction=True,
                interaction_hint="No trusted muse_profile bound. Prepare an operator-owned profile with scripts/setup-transports.sh.",
            )

        try:
            profile_name, profile_dir = resolve_trusted_muse_profile(profile_name_raw, create=True)
        except SecurityValidationError as exc:
            return AuthResult(
                success=False,
                provider=Provider.META_MUSE,
                error_code=exc.code,
                error=exc.message,
                requires_interaction=True,
            )

        binding_id = canonical_muse_binding_id(profile_dir)
        if self.registry.get_account_by_binding(binding_id) is not None:
            return AuthResult(
                success=False,
                provider=Provider.META_MUSE,
                error_code="duplicate_binding",
                error="This Muse profile is already bound to another account.",
                requires_interaction=False,
            )

        account_id = self.registry.new_id("muse-")
        cred_ref = f"muse:{account_id}"
        self.credentials.put(
            cred_ref,
            {
                "alias": request.alias,
                "muse_profile": profile_name,
                "verification_status": VerificationState.CONFIGURED.value,
            },
        )
        identity = AccountIdentity(
            account_id=account_id,
            provider=Provider.META_MUSE,
            alias=request.alias,
            display_name=request.alias,
            credential_ref=cred_ref,
            verification_status=VerificationState.CONFIGURED.value,
            binding_id=binding_id,
        )
        try:
            self.registry.upsert_account(identity)
        except DuplicateBindingError as exc:
            self.credentials.delete(cred_ref)
            return AuthResult(
                success=False,
                provider=Provider.META_MUSE,
                error_code="duplicate_binding",
                error=str(exc),
            )

        agent_id = self.registry.new_id("muse-")
        self.registry.upsert_agent(
            AgentIdentity(
                agent_id=agent_id,
                provider=Provider.META_MUSE,
                account_id=account_id,
                display_name=request.alias,
            )
        )

        vres = await self.verify_account(account_id, run_challenge=False)
        updated = self.registry.get_account(account_id) or identity
        return AuthResult(
            success=True,
            account_id=account_id,
            provider=Provider.META_MUSE,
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
                provider=Provider.META_MUSE,
                verified=False,
                verification_status=VerificationState.REVOKED.value,
                error_code="account_not_found",
                error_message="Account not found",
            )
        t = self._get_transport(account_id)
        if isinstance(t, NullMuseTransport):
            self.registry.update_account_verification(account_id, VerificationState.REGISTERED.value)
            return VerifyResult(
                account_id=account_id,
                provider=Provider.META_MUSE,
                verified=False,
                verification_status=VerificationState.REGISTERED.value,
                binding_id=acc.binding_id,
                error_code="muse_transport_unavailable",
                error_message="muse-cli or trusted profile is not available",
            )

        try:
            status_data = await t.status(timeout=15)
        except DefinitiveTransportError as exc:
            new_state = VerificationState.REVOKED.value if exc.revoked else VerificationState.DEGRADED.value
            self.registry.update_account_verification(account_id, new_state, evidence={"error_code": exc.code})
            return VerifyResult(
                account_id=account_id,
                provider=Provider.META_MUSE,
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
                provider=Provider.META_MUSE,
                verified=False,
                verification_status=VerificationState.DEGRADED.value,
                binding_id=acc.binding_id,
                error_code=exc.code,
                error_message=exc.message,
            )

        vm_id = status_data["vm_id"]
        if acc.external_account_id and acc.external_account_id != vm_id:
            drift_ev = {"error_code": "identity_drift", "expected_vm_id": acc.external_account_id, "observed_vm_id": vm_id}
            self.registry.update_account_verification(account_id, VerificationState.DEGRADED.value, evidence=drift_ev)
            return VerifyResult(
                account_id=account_id,
                provider=Provider.META_MUSE,
                verified=False,
                verification_status=VerificationState.DEGRADED.value,
                external_account_id=acc.external_account_id,
                binding_id=acc.binding_id,
                error_code="identity_drift",
                error_message="Muse profile vm_id changed from enrolled identity; re-enrollment required",
                details=drift_ev,
            )

        now = datetime.now(timezone.utc)
        evidence = {"vm_id": vm_id, "sessions": status_data.get("sessions"), "verified_at": now.isoformat()}
        try:
            self.registry.update_account_verification(
                account_id,
                VerificationState.SUBSCRIPTION_VERIFIED.value,
                external_account_id=vm_id,
                verified_at=now,
                evidence=evidence,
            )
        except (DuplicateBindingError, ValueError) as exc:
            return VerifyResult(
                account_id=account_id,
                provider=Provider.META_MUSE,
                verified=False,
                verification_status=VerificationState.DEGRADED.value,
                binding_id=acc.binding_id,
                error_code="conflicting_external_identity",
                error_message=str(exc),
            )

        if not run_challenge:
            return VerifyResult(
                account_id=account_id,
                provider=Provider.META_MUSE,
                verified=True,
                verification_status=VerificationState.SUBSCRIPTION_VERIFIED.value,
                external_account_id=vm_id,
                binding_id=acc.binding_id,
                details=evidence,
            )

        agents = await self.discover_agents(account_id)
        agent_id = agents[0].agent_id
        token = self.registry.new_id("mqual-")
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
        token_matched = got_reply and (token in receipt.reply)
        if token_matched:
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
                provider=Provider.META_MUSE,
                verified=True,
                verification_status=VerificationState.AGENT_RESPONSE_VERIFIED.value,
                external_account_id=vm_id,
                binding_id=acc.binding_id,
                challenge_request_id=receipt.local_request_id,
                challenge_reply=receipt.reply,
                details=evidence,
            )

        err_code = "challenge_token_mismatch" if got_reply else (receipt.error_code or "challenge_no_reply")
        err_msg = (
            "Muse agent replied, but response did not contain the expected qualification token"
            if got_reply
            else (receipt.error_message or "Muse status verified, but no challenge reply observed")
        )
        fail_ev = {
            **evidence,
            "challenge_token": token,
            "challenge_request_id": receipt.local_request_id,
            "challenge_verified": False,
            "challenge_error_code": err_code,
        }
        self.registry.update_account_verification(
            account_id,
            VerificationState.SUBSCRIPTION_VERIFIED.value,
            evidence=fail_ev,
        )
        return VerifyResult(
            account_id=account_id,
            provider=Provider.META_MUSE,
            verified=False,
            verification_status=VerificationState.SUBSCRIPTION_VERIFIED.value,
            external_account_id=vm_id,
            binding_id=acc.binding_id,
            challenge_request_id=receipt.local_request_id,
            challenge_reply=receipt.reply if got_reply else None,
            error_code=err_code,
            error_message=err_msg,
            details=fail_ev,
        )

    async def discover_agents(self, account_id: str):
        ags = self.registry.list_agents(account_id)
        if not ags:
            aid = self.registry.new_id("muse-")
            ag = AgentIdentity(agent_id=aid, provider=Provider.META_MUSE, account_id=account_id, display_name="Muse")
            self.registry.upsert_agent(ag)
            return [ag]
        return ags

    async def capabilities(self, agent_id: str) -> CapabilityManifest:
        ag = self.registry.get_agent(agent_id)
        if not ag:
            return _caps(agent_id, False, False)
        acc = self.registry.get_account(ag.account_id)
        t = self._get_transport(ag.account_id)
        tc = not isinstance(t, NullMuseTransport)
        verified = bool(acc and acc.verification_status in VERIFIED_DISPATCH_STATES)
        return _caps(agent_id, tc, verified)

    async def health(self, agent_id: str) -> AgentHealth:
        ag = self.registry.get_agent(agent_id)
        if not ag:
            return AgentHealth(agent_id=agent_id, provider=Provider.META_MUSE, account_id="", connected=False, status="not_found")
        acc = self.registry.get_account(ag.account_id)
        if not acc:
            return AgentHealth(agent_id=agent_id, provider=Provider.META_MUSE, account_id=ag.account_id, connected=False, status="not_enrolled")

        t = self._get_transport(ag.account_id)
        if isinstance(t, NullMuseTransport):
            return AgentHealth(
                agent_id=agent_id,
                provider=Provider.META_MUSE,
                account_id=ag.account_id,
                connected=False,
                status=acc.verification_status,
                last_seen=acc.verified_at,
                details={"muse_cli_available": bool(_default_muse_binary()), "binding_configured": False},
            )

        try:
            status_data = await t.status(timeout=10)
        except DefinitiveTransportError as exc:
            state = VerificationState.REVOKED.value if exc.revoked else VerificationState.DEGRADED.value
            return AgentHealth(
                agent_id=agent_id,
                provider=Provider.META_MUSE,
                account_id=ag.account_id,
                connected=False,
                status=state,
                last_seen=acc.verified_at,
                details={"binding_configured": True, "error_code": exc.code},
            )
        except IndeterminateTransportError as exc:
            return AgentHealth(
                agent_id=agent_id,
                provider=Provider.META_MUSE,
                account_id=ag.account_id,
                connected=False,
                status=VerificationState.DEGRADED.value,
                last_seen=acc.verified_at,
                details={"binding_configured": True, "error_code": exc.code},
            )

        live_vm_id = status_data.get("vm_id")
        if acc.external_account_id and live_vm_id != acc.external_account_id:
            drift_ev = {"error_code": "identity_drift", "expected_vm_id": acc.external_account_id, "observed_vm_id": live_vm_id}
            self.registry.update_account_verification(ag.account_id, VerificationState.DEGRADED.value, evidence=drift_ev)
            return AgentHealth(
                agent_id=agent_id,
                provider=Provider.META_MUSE,
                account_id=ag.account_id,
                connected=False,
                status=VerificationState.DEGRADED.value,
                last_seen=acc.verified_at,
                details={"binding_configured": True, **drift_ev},
            )

        is_verified = acc.verification_status in VERIFIED_DISPATCH_STATES
        return AgentHealth(
            agent_id=agent_id,
            provider=Provider.META_MUSE,
            account_id=ag.account_id,
            connected=is_verified and bool(live_vm_id),
            status=acc.verification_status if is_verified else VerificationState.CONFIGURED.value,
            last_seen=acc.verified_at,
            details={"binding_configured": True, "vm_id": live_vm_id, "sessions": status_data.get("sessions")},
        )

    async def send(self, request: SendRequest) -> SendReceipt:
        ag = self.registry.get_agent(request.agent_id)
        if not ag:
            raise ValueError(f"unknown agent {request.agent_id}")
        acc = self.registry.get_account(ag.account_id)
        if not acc:
            raise ValueError(f"unknown account {ag.account_id}")

        local_id = self.registry.new_id("req-")

        if request.attachments:
            code, msg = sanitize_error("attachments_unsupported", "Attachments are not supported by Muse transport")
            self.registry.record_operation(
                local_id,
                Provider.META_MUSE.value,
                ag.account_id,
                request.agent_id,
                None,
                request.conversation_id,
                OperationStatus.UNSUPPORTED.value,
                correlation_id=request.correlation_id,
                error_code=code,
                error_message=msg,
            )
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.META_MUSE,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=request.conversation_id,
                accepted=False,
                status=OperationStatus.UNSUPPORTED.value,
                error_code=code,
                error_message=msg,
            )

        if acc.verification_status not in VERIFIED_DISPATCH_STATES:
            code, msg = sanitize_error("account_unverified", f"Muse account is in '{acc.verification_status}' state; run verify first.")
            self.registry.record_operation(
                local_id,
                Provider.META_MUSE.value,
                ag.account_id,
                request.agent_id,
                None,
                request.conversation_id,
                OperationStatus.REJECTED_BEFORE_DISPATCH.value,
                correlation_id=request.correlation_id,
                error_code=code,
                error_message=msg,
            )
            return SendReceipt(
                local_request_id=local_id,
                provider=Provider.META_MUSE,
                account_id=ag.account_id,
                agent_id=request.agent_id,
                conversation_id=request.conversation_id,
                accepted=False,
                status=OperationStatus.REJECTED_BEFORE_DISPATCH.value,
                error_code=code,
                error_message=msg,
            )

        t = self._get_transport(ag.account_id)
        lock = _conversation_lock(ag.account_id, request.conversation_id)
        async with lock:
            async with _cross_process_conversation_lock(self.registry.db_path, ag.account_id, request.conversation_id):
                # Durable one-unresolved-operation-per-conversation admission INSIDE lock (STS-R8-001, STS-R9-007)
                unresolved = (
                    None
                    if request.allow_override_unresolved
                    else self.registry.has_unresolved_operation(
                        Provider.META_MUSE.value,
                        ag.account_id,
                        request.conversation_id,
                    )
                )
                if unresolved is not None:
                    code, msg = sanitize_error(
                        "conversation_has_unresolved_operation",
                        f"Conversation already has an unresolved Muse operation ({unresolved['local_request_id']}); resolve it before sending another.",
                    )
                    self.registry.record_operation(
                        local_id,
                        Provider.META_MUSE.value,
                        ag.account_id,
                        request.agent_id,
                        None,
                        request.conversation_id,
                        OperationStatus.REJECTED_BEFORE_DISPATCH.value,
                        correlation_id=request.correlation_id,
                        error_code=code,
                        error_message=msg,
                    )
                    return SendReceipt(
                        local_request_id=local_id,
                        provider=Provider.META_MUSE,
                        account_id=ag.account_id,
                        agent_id=request.agent_id,
                        conversation_id=request.conversation_id,
                        accepted=False,
                        status=OperationStatus.REJECTED_BEFORE_DISPATCH.value,
                        error_code=code,
                        error_message=msg,
                    )

                self.registry.record_operation(
                    local_id,
                    Provider.META_MUSE.value,
                    ag.account_id,
                    request.agent_id,
                    None,
                    request.conversation_id,
                    OperationStatus.PENDING_DISPATCH.value,
                    correlation_id=request.correlation_id,
                )
                if request.allow_override_unresolved and self.registry.has_unresolved_operation(
                    Provider.META_MUSE.value,
                    ag.account_id,
                    request.conversation_id,
                    exclude_local_request_id=local_id,
                ):
                    # Mark BOTH previously outstanding and newly submitted operations as ambiguous
                    self.registry.mark_conversation_override_unresolved(
                        Provider.META_MUSE.value,
                        ag.account_id,
                        request.conversation_id,
                    )

                # Fail-closed identity verification before sending (R7-008, STS-R8-002)
                if acc.external_account_id and not isinstance(t, NullMuseTransport):
                    ok, err_c, err_m, is_rev = await self._verify_live_identity(acc, t)
                    if not ok:
                        code, msg = sanitize_error(err_c or "identity_verification_failed", err_m or "Identity check failed")
                        op_st = OperationStatus.REVOKED.value if is_rev else OperationStatus.REJECTED_BEFORE_DISPATCH.value
                        self.registry.update_operation_status(local_id, op_st, error_code=code, error_message=msg)
                        return SendReceipt(
                            local_request_id=local_id,
                            provider=Provider.META_MUSE,
                            account_id=ag.account_id,
                            agent_id=request.agent_id,
                            conversation_id=request.conversation_id,
                            accepted=False,
                            status=op_st,
                            error_code=code,
                            error_message=msg,
                        )

                # Fail-closed baseline seq capture for asynchronous correlation (R7-007)
                baseline_seq: Optional[int] = None
                if not request.wait and not isinstance(t, NullMuseTransport):
                    try:
                        hist_before = await t.history(ag.account_id, request.agent_id, request.conversation_id, limit=5)
                        baseline_seq = _max_seq(hist_before.get("messages", []))
                    except Exception:
                        code, msg = sanitize_error("baseline_unavailable", "Could not establish Muse history baseline before async send")
                        self.registry.update_operation_status(
                            local_id, OperationStatus.REJECTED_BEFORE_DISPATCH.value, error_code=code, error_message=msg
                        )
                        return SendReceipt(
                            local_request_id=local_id,
                            provider=Provider.META_MUSE,
                            account_id=ag.account_id,
                            agent_id=request.agent_id,
                            conversation_id=request.conversation_id,
                            accepted=False,
                            status=OperationStatus.REJECTED_BEFORE_DISPATCH.value,
                            error_code=code,
                            error_message=msg,
                        )

                try:
                    res = await t.send(
                        ag.account_id,
                        request.agent_id,
                        request.content,
                        conversation_id=request.conversation_id,
                        timeout=request.timeout_s,
                        wait=request.wait,
                    )
                except UnsupportedOperation as exc:
                    code, msg = sanitize_error("transport_unsupported", str(exc))
                    self.registry.update_operation_status(local_id, OperationStatus.UNSUPPORTED.value, error_code=code, error_message=msg)
                    return SendReceipt(
                        local_request_id=local_id,
                        provider=Provider.META_MUSE,
                        account_id=ag.account_id,
                        agent_id=request.agent_id,
                        conversation_id=request.conversation_id,
                        accepted=False,
                        status=OperationStatus.UNSUPPORTED.value,
                        error_code=code,
                        error_message=msg,
                    )
                except DefinitiveTransportError as exc:
                    code, msg = sanitize_error(exc.code, exc.message)
                    op_status = OperationStatus.REVOKED.value if exc.revoked else OperationStatus.DEFINITIVELY_FAILED.value
                    if exc.revoked:
                        self.registry.update_account_verification(ag.account_id, VerificationState.REVOKED.value)
                    self.registry.update_operation_status(local_id, op_status, error_code=code, error_message=msg)
                    return SendReceipt(
                        local_request_id=local_id,
                        provider=Provider.META_MUSE,
                        account_id=ag.account_id,
                        agent_id=request.agent_id,
                        conversation_id=request.conversation_id,
                        accepted=False,
                        status=op_status,
                        error_code=code,
                        error_message=msg,
                    )
                except IndeterminateTransportError as exc:
                    code, msg = sanitize_error(exc.code, exc.message)
                    self.registry.update_operation_status(
                        local_id, OperationStatus.INDETERMINATE_DELIVERY.value, error_code=code, error_message=msg
                    )
                    return SendReceipt(
                        local_request_id=local_id,
                        provider=Provider.META_MUSE,
                        account_id=ag.account_id,
                        agent_id=request.agent_id,
                        conversation_id=request.conversation_id,
                        accepted=False,
                        status=OperationStatus.INDETERMINATE_DELIVERY.value,
                        error_code=code,
                        error_message=msg,
                    )

                reply_text = res.get("reply")
                native_id = res.get("native_message_id")
                native_exec_id = res.get("native_execution_id")
                if not native_id and not native_exec_id:
                    code, msg = sanitize_error(
                        "missing_provider_handle",
                        "Muse transport returned no provider-confirmed handle (native_execution_id or native_message_id); delivery state is indeterminate",
                    )
                    self.registry.update_operation_status(
                        local_id,
                        OperationStatus.INDETERMINATE_DELIVERY.value,
                        error_code=code,
                        error_message=msg,
                    )
                    return SendReceipt(
                        local_request_id=local_id,
                        provider=Provider.META_MUSE,
                        account_id=ag.account_id,
                        agent_id=request.agent_id,
                        conversation_id=res.get("conversation_id"),
                        correlation_id=request.correlation_id,
                        accepted=False,
                        provider_acknowledged=False,
                        observed_activation=False,
                        queued=False,
                        status=OperationStatus.INDETERMINATE_DELIVERY.value,
                        reply=None,
                        error_code=code,
                        error_message=msg,
                    )
                sequential_ambiguous = self.registry.has_ambiguity_hazard(
                    Provider.META_MUSE.value,
                    ag.account_id,
                    request.conversation_id,
                    exclude_local_request_id=local_id,
                )
                if reply_text is not None and sequential_ambiguous and not (request.correlation_id and request.correlation_id in reply_text):
                    # STS-R11: Synchronous Muse response under override/abandonment hazard
                    # cannot be attributed as a definitively correlated reply without token evidence.
                    ambig_code, ambig_msg = sanitize_error(
                        "ambiguous_sequential_response",
                        "Observed unreferenced synchronous Muse reply under override/abandonment ambiguity; cannot definitively attribute",
                    )
                    self.registry.update_operation_status(
                        local_id,
                        OperationStatus.DELIVERY_OBSERVED.value,
                        bridge_request_id=native_exec_id,
                        bridge_event_id=f"seq:{baseline_seq}" if baseline_seq is not None else None,
                        reply_status="ambiguous",
                        error_code=ambig_code,
                        error_message=ambig_msg,
                    )
                    return SendReceipt(
                        local_request_id=local_id,
                        provider=Provider.META_MUSE,
                        account_id=ag.account_id,
                        agent_id=request.agent_id,
                        conversation_id=res.get("conversation_id"),
                        native_execution_id=native_exec_id,
                        correlation_id=request.correlation_id,
                        accepted=True,
                        provider_acknowledged=True,
                        observed_activation=False,
                        queued=False,
                        status=OperationStatus.DELIVERY_OBSERVED.value,
                        reply=None,
                        error_code=ambig_code,
                        error_message=ambig_msg,
                    )

                final_status = OperationStatus.RESPONSE_RECEIVED.value if reply_text is not None else OperationStatus.DELIVERY_OBSERVED.value

                updated = self.registry.update_operation_status(
                    local_id,
                    final_status,
                    native_id,
                    bridge_request_id=native_exec_id,
                    bridge_event_id=f"seq:{baseline_seq}" if baseline_seq is not None else None,
                    reply_text=reply_text,
                    reply_status="replied" if reply_text is not None else "pending",
                )
                if not updated:
                    code, msg = sanitize_error("account_deleted", "Account deleted during in-flight dispatch")
                    return SendReceipt(
                        local_request_id=local_id,
                        provider=Provider.META_MUSE,
                        account_id=ag.account_id,
                        agent_id=request.agent_id,
                        conversation_id=request.conversation_id,
                        accepted=False,
                        status=OperationStatus.REVOKED.value,
                        error_code=code,
                        error_message=msg,
                    )

                return SendReceipt(
                    local_request_id=local_id,
                    provider=Provider.META_MUSE,
                    account_id=ag.account_id,
                    agent_id=request.agent_id,
                    conversation_id=res.get("conversation_id"),
                    native_message_id=native_id,
                    native_execution_id=native_exec_id,
                    correlation_id=request.correlation_id,
                    accepted=True,
                    provider_acknowledged=True,
                    observed_activation=reply_text is not None,
                    queued=False,
                    status=final_status,
                    reply=reply_text,
                )

    async def get_result(self, agent_id: str, local_request_id: str) -> OperationResult:
        ag = self.registry.get_agent(agent_id)
        if not ag:
            raise ValueError(f"unknown agent {agent_id}")
        op = self.registry.get_operation(local_request_id)
        if not op or op["account_id"] != ag.account_id or op["agent_id"] != agent_id:
            raise PermissionError("unknown or unauthorized operation")

        # If not yet replied and we recorded a baseline seq, verify live identity before polling history (STS-R8-002)
        marker = op.get("bridge_event_id") or ""
        if op["status"] == OperationStatus.DELIVERY_OBSERVED.value and marker.startswith("seq:"):
            try:
                baseline_seq = int(marker.split(":", 1)[1])
            except ValueError:
                baseline_seq = None
            if baseline_seq is not None:
                acc = self.registry.get_account(ag.account_id)
                t = self._get_transport(ag.account_id)
                if acc and not isinstance(t, NullMuseTransport):
                    ok, err_c, err_m, _ = await self._verify_live_identity(acc, t)
                    if not ok:
                        code, msg = sanitize_error(err_c or "identity_drift", err_m or "Muse identity verification failed")
                        return OperationResult(
                            local_request_id=local_request_id,
                            provider=Provider.META_MUSE,
                            account_id=ag.account_id,
                            agent_id=agent_id,
                            status=op["status"],
                            error_code=code,
                            error_message=msg,
                        )
                    try:
                        sequential_ambiguous = self.registry.has_ambiguity_hazard(
                            Provider.META_MUSE.value,
                            ag.account_id,
                            op.get("conversation_id"),
                            exclude_local_request_id=local_request_id,
                        )
                        hist = await t.history(ag.account_id, agent_id, op.get("conversation_id"), limit=15)
                        msgs = sorted(hist.get("messages", []), key=lambda m: m.get("seq") or 0)
                        for m in msgs:
                            is_valid, mid, text = _is_genuine_muse_reply(m, baseline_seq)
                            if not is_valid or text is None or mid is None:
                                continue
                            corr_tok = op.get("correlation_id")
                            if sequential_ambiguous and not (corr_tok and corr_tok in text):
                                # STS-R10-005: Do not claim unreferenced sequential Muse reply after override
                                return OperationResult(
                                    local_request_id=local_request_id,
                                    provider=Provider.META_MUSE,
                                    account_id=ag.account_id,
                                    agent_id=agent_id,
                                    status=op["status"],
                                    bridge_request_id=op.get("bridge_request_id"),
                                    bridge_event_id=op.get("bridge_event_id"),
                                    conversation_id=op.get("conversation_id"),
                                    correlation_id=op.get("correlation_id"),
                                    reply_status="ambiguous",
                                    reply=None,
                                    correlation_strength="ambiguous_after_override",
                                    error_code="ambiguous_sequential_response",
                                    error_message=(
                                        "Observed an unreferenced Muse reply after an unresolved-operation override; "
                                        "cannot definitively attribute without request-specific correlation evidence"
                                    ),
                                )
                            claimed = self.registry.complete_operation_response_atomic(
                                local_request_id,
                                ag.account_id,
                                text,
                                native_message_id=mid,
                                expected_statuses=(OperationStatus.DELIVERY_OBSERVED.value,),
                            )
                            if claimed:
                                op = self.registry.get_operation(local_request_id) or op
                                break
                    except Exception:
                        pass

        return OperationResult(
            local_request_id=local_request_id,
            provider=Provider.META_MUSE,
            account_id=ag.account_id,
            agent_id=agent_id,
            status=op["status"],
            bridge_request_id=op.get("bridge_request_id"),
            bridge_event_id=op.get("bridge_event_id"),
            native_message_id=op.get("native_message_id"),
            conversation_id=op.get("conversation_id"),
            correlation_id=op.get("correlation_id"),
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
        poll_interval_s: float = 0.5,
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
            last.error_message = f"No Muse reply observed within {timeout_s}s"
        return last

    async def history(self, request: HistoryRequest) -> MessagePage:
        ag = self.registry.get_agent(request.agent_id)
        if not ag:
            raise ValueError(f"unknown agent {request.agent_id}")
        acc = self.registry.get_account(ag.account_id)
        t = self._get_transport(ag.account_id)
        if isinstance(t, NullMuseTransport):
            raise NotImplementedError("history not supported")
        if acc and acc.external_account_id:
            ok, err_c, err_m, _ = await self._verify_live_identity(acc, t)
            if not ok:
                raise PermissionError(f"{err_c}: {err_m}")
        try:
            res = await t.history(ag.account_id, request.agent_id, request.conversation_id, request.limit)
        except UnsupportedOperation:
            raise NotImplementedError("history not supported")
        msgs = []
        for m in res.get("messages", []):
            mid = m.get("message_id") or m.get("id")
            msgs.append(
                Message(
                    message_id=str(mid) if mid else self.registry.new_id("msg-"),
                    conversation_id=request.conversation_id or "",
                    agent_id=request.agent_id,
                    account_id=ag.account_id,
                    provider=Provider.META_MUSE,
                    role=str(m.get("role") or "agent"),
                    content=str(m.get("text") if m.get("text") is not None else m.get("content", "")),
                    native_message_id=str(mid) if mid else None,
                )
            )
        return MessagePage(messages=msgs)

    async def conversations(self, request: ConversationRequest) -> ConversationPage:
        ag = self.registry.get_agent(request.agent_id)
        if not ag:
            raise ValueError(f"unknown agent {request.agent_id}")
        acc = self.registry.get_account(ag.account_id)
        t = self._get_transport(ag.account_id)
        if isinstance(t, NullMuseTransport):
            raise NotImplementedError("conversations not supported")
        if acc and acc.external_account_id:
            ok, err_c, err_m, _ = await self._verify_live_identity(acc, t)
            if not ok:
                raise PermissionError(f"{err_c}: {err_m}")
        try:
            threads = await t.threads()
        except UnsupportedOperation:
            raise NotImplementedError("conversations not supported")
        convs = [
            ConversationIdentity(
                conversation_id=str(th["session_id"]),
                agent_id=request.agent_id,
                provider=Provider.META_MUSE,
                account_id=ag.account_id,
                native_conversation_id=str(th["session_id"]),
                title=th.get("title"),
            )
            for th in threads[: request.limit]
        ]
        return ConversationPage(conversations=convs)
