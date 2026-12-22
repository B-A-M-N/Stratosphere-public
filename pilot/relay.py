"""Minimal, restart-safe project-scoped nonce relay (strictly outside Stratosphere).

Consumes an explicit versioned push envelope from one configured source Dots Bridge
(kind='push', request_id=None), persists the source receipt + per-destination legs in
one SQLite transaction BEFORE advancing the bridge consumer cursor, dispatches each
leg with wait=False via Stratosphere's existing send/result APIs, verifies exact
identities/nonces/threads, and delivers one bounded structured completion receipt back
to the source Dot.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import re
from typing import Any, Optional, Protocol

from .queue import PilotQueue

RELAY_ENVELOPE_SCHEMA = "stratosphere.pilot.relay.v1"
MAX_ENVELOPE_BYTES = 1024
_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_NONCE_RE = re.compile(r"^[A-Za-z0-9._-]{8,64}$")
_REQUIRED_ENVELOPE_KEYS = frozenset({"schema", "project_id", "test_id", "nonce"})


class EnvelopeRejection(ValueError):
    """Raised when an incoming bridge message is not a valid relay push envelope."""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class RelayEnvelope:
    schema: str
    project_id: str
    test_id: str
    nonce: str


@dataclass(frozen=True)
class RelayRoster:
    """Explicit, operator-configured project roster with immutable internal IDs."""

    project_id: str
    source_bridge_id: str
    source_channel: str
    source_consumer_id: str
    source_agent_id: str          # OverlordGPT (e.g. dot-business-1)
    peer_dot_agent_id: str        # Second Dot (e.g. dot-business-2 or dot-personal)
    muse_agent_id: Optional[str]  # Enrolled Muse agent_id (if configured)
    muse_thread_id: Optional[str] = None
    require_muse: bool = True

    def __post_init__(self) -> None:
        if not _ID_RE.match(self.project_id):
            raise ValueError("invalid project_id")
        if not self.source_bridge_id.strip():
            raise ValueError("source_bridge_id is required")
        if not self.source_channel.strip():
            raise ValueError("source_channel is required")
        if not self.source_consumer_id.strip():
            raise ValueError("source_consumer_id is required")
        if not self.source_agent_id.strip() or not self.peer_dot_agent_id.strip():
            raise ValueError("source_agent_id and peer_dot_agent_id are required")
        if self.source_agent_id == self.peer_dot_agent_id:
            raise ValueError("source_agent_id and peer_dot_agent_id must be distinct")


class SourceBridgeReader(Protocol):
    async def get_consumer_cursor(self, consumer_id: str, channel: str | None = None) -> int:
        ...

    async def list_received(self, *, after: int = 0, limit: int = 100, channel: str | None = None) -> list[Any]:
        ...

    async def acknowledge_received(self, consumer_id: str, sequence: int, channel: str | None = None) -> int:
        ...


class StratosphereRelayClient(Protocol):
    def send(self, agent_id: str, content: str, **kw: Any) -> dict[str, Any]:
        ...

    def result(self, agent_id: str, local_request_id: str) -> dict[str, Any]:
        ...


def parse_relay_envelope(msg: Any, roster: RelayRoster) -> RelayEnvelope:
    """Admit ONLY kind='push' with request_id=None and the exact v1 JSON envelope.

    Rejects ordinary notifications, progress, replies, cancels, wrong channels,
    oversized payloads, unknown fields, and wrong project_id.
    """
    kind = getattr(msg, "kind", None) if not isinstance(msg, dict) else msg.get("kind")
    request_id = getattr(msg, "request_id", None) if not isinstance(msg, dict) else msg.get("request_id")
    channel = getattr(msg, "channel", None) if not isinstance(msg, dict) else msg.get("channel")
    text = getattr(msg, "text", None) if not isinstance(msg, dict) else msg.get("text")

    if kind != "push":
        raise EnvelopeRejection(f"ignored_kind:{kind}")
    if request_id is not None:
        raise EnvelopeRejection("ignored_non_null_request_id")
    if channel != roster.source_channel:
        raise EnvelopeRejection("ignored_channel_mismatch")
    if not isinstance(text, str) or not text.strip():
        raise EnvelopeRejection("empty_text")
    raw_bytes = text.encode("utf-8")
    if len(raw_bytes) > MAX_ENVELOPE_BYTES:
        raise EnvelopeRejection("oversized_payload")

    try:
        parsed = json.loads(text)
    except Exception:
        raise EnvelopeRejection("non_json_payload")
    if not isinstance(parsed, dict):
        raise EnvelopeRejection("non_object_payload")

    keys = set(parsed.keys())
    unknown = keys - _REQUIRED_ENVELOPE_KEYS
    if unknown:
        raise EnvelopeRejection(f"unknown_fields:{','.join(sorted(unknown))}")
    missing = _REQUIRED_ENVELOPE_KEYS - keys
    if missing:
        raise EnvelopeRejection(f"missing_fields:{','.join(sorted(missing))}")

    schema = parsed["schema"]
    project_id = parsed["project_id"]
    test_id = parsed["test_id"]
    nonce = parsed["nonce"]

    if schema != RELAY_ENVELOPE_SCHEMA:
        raise EnvelopeRejection("unsupported_schema")
    if not isinstance(project_id, str) or project_id != roster.project_id:
        raise EnvelopeRejection("project_id_mismatch")
    if not isinstance(test_id, str) or not _ID_RE.match(test_id):
        raise EnvelopeRejection("invalid_test_id")
    if not isinstance(nonce, str) or not _NONCE_RE.match(nonce):
        raise EnvelopeRejection("invalid_nonce")

    return RelayEnvelope(schema=schema, project_id=project_id, test_id=test_id, nonce=nonce)


def build_inert_nonce_prompt(project_id: str, test_id: str, nonce: str) -> str:
    """Construct a fixed, inert nonce/ack prompt locally (never forwards raw peer text)."""
    return (
        "STRATOSPHERE_RELAY_NONCE_V1\n"
        f"project_id={project_id}\n"
        f"test_id={test_id}\n"
        f"nonce={nonce}\n"
        f"Reply with exactly: ACK {test_id} {nonce}"
    )


def build_completion_receipt_prompt(
    *,
    project_id: str,
    test_id: str,
    nonce: str,
    peer_dot_status: str,
    muse_status: str,
) -> str:
    """Construct a bounded structured completion receipt (zero raw peer speech)."""
    return (
        "STRATOSPHERE_RELAY_RECEIPT_V1\n"
        f"project_id={project_id}\n"
        f"test_id={test_id}\n"
        f"nonce={nonce}\n"
        f"peer_dot={peer_dot_status}\n"
        f"muse={muse_status}\n"
        f"Reply with exactly: RECEIPT_ACK {test_id} {nonce}"
    )


def _reply_has_exact_ack(reply_text: Optional[str], prefix: str, test_id: str, nonce: str) -> bool:
    if not isinstance(reply_text, str) or not reply_text.strip():
        return False
    expected = f"{prefix} {test_id} {nonce}"
    # Allow exact match or exact token on its own line/bounded token without allowing wrong nonce/id
    return re.search(rf"(?<!\S){re.escape(expected)}(?!\S)", reply_text) is not None


_REVOKED_ERROR_CODES = frozenset({
    "muse_auth_required",
    "account_unverified",
    "muse_transport_unavailable",
    "revoked",
    "bridge_unauthorized",
})


class RelayOnceRunner:
    """Single-pass, restart-safe relay processor (not a daemon)."""

    def __init__(
        self,
        *,
        roster: RelayRoster,
        queue: PilotQueue,
        bridge: SourceBridgeReader,
        client: StratosphereRelayClient,
        crash_before_cursor_ack: bool = False,
    ):
        self.roster = roster
        self.queue = queue
        self.bridge = bridge
        self.client = client
        # Test hook for proving crash-before-ack idempotency without mocking internals
        self._crash_before_cursor_ack = crash_before_cursor_ack

    async def poll_and_admit(self) -> dict[str, Any]:
        """Read unacknowledged messages from source bridge, admit valid envelopes atomically,
        and advance the bridge consumer cursor ONLY after SQLite commit succeeds.
        """
        cursor = await self.bridge.get_consumer_cursor(
            self.roster.source_consumer_id,
            channel=self.roster.source_channel,
        )
        messages = await self.bridge.list_received(
            after=cursor,
            limit=100,
            channel=self.roster.source_channel,
        )
        messages_sorted = sorted(
            messages,
            key=lambda m: getattr(m, "sequence", 0) if not isinstance(m, dict) else int(m.get("sequence", 0)),
        )

        admitted: list[str] = []
        duplicates: list[str] = []
        ignored: list[dict[str, Any]] = []

        for msg in messages_sorted:
            seq = getattr(msg, "sequence", None) if not isinstance(msg, dict) else msg.get("sequence")
            receipt_id = getattr(msg, "id", None) if not isinstance(msg, dict) else msg.get("id")
            if not isinstance(seq, int) or not isinstance(receipt_id, str) or not receipt_id:
                continue

            try:
                env = parse_relay_envelope(msg, self.roster)
            except EnvelopeRejection as rej:
                ignored.append({"sequence": seq, "receipt_id": receipt_id, "reason": rej.reason})
                await self.bridge.acknowledge_received(
                    self.roster.source_consumer_id,
                    seq,
                    channel=self.roster.source_channel,
                )
                continue

            legs_spec: list[dict[str, Any]] = [
                {
                    "leg_name": "peer_dot",
                    "provider": "openai-dots",
                    "agent_id": self.roster.peer_dot_agent_id,
                    "expected_thread_id": None,
                    "initial_status": "pending",
                }
            ]
            if self.roster.muse_agent_id:
                legs_spec.append(
                    {
                        "leg_name": "muse",
                        "provider": "meta-muse",
                        "agent_id": self.roster.muse_agent_id,
                        "expected_thread_id": self.roster.muse_thread_id,
                        "initial_status": "pending",
                    }
                )
            else:
                legs_spec.append(
                    {
                        "leg_name": "muse",
                        "provider": "meta-muse",
                        "agent_id": "unconfigured",
                        "expected_thread_id": self.roster.muse_thread_id,
                        "initial_status": "not_run",
                    }
                )

            job, created = self.queue.admit_relay_job(
                source_bridge_id=self.roster.source_bridge_id,
                source_receipt_id=receipt_id,
                source_sequence=seq,
                source_channel=self.roster.source_channel,
                project_id=env.project_id,
                test_id=env.test_id,
                nonce=env.nonce,
                return_agent_id=self.roster.source_agent_id,
                legs=legs_spec,
            )
            if created:
                admitted.append(job["job_id"])
            else:
                duplicates.append(job["job_id"])

            if self._crash_before_cursor_ack:
                raise RuntimeError("simulated_crash_before_cursor_ack")

            await self.bridge.acknowledge_received(
                self.roster.source_consumer_id,
                seq,
                channel=self.roster.source_channel,
            )
            self.queue.mark_relay_cursor_acked(job["job_id"])

        return {
            "cursor_before": cursor,
            "admitted_job_ids": admitted,
            "duplicate_job_ids": duplicates,
            "ignored": ignored,
        }

    def _dispatch_leg(self, job: dict[str, Any], leg: dict[str, Any]) -> dict[str, Any]:
        prompt = build_inert_nonce_prompt(job["project_id"], job["test_id"], job["nonce"])
        is_muse = leg["provider"] == "meta-muse"
        send_kwargs: dict[str, Any] = {
            "correlation_id": f"{job['test_id']}:{job['nonce']}",
            "idempotency_key": leg["idempotency_key"],
            "wait": True if is_muse else False,
        }
        if is_muse:
            send_kwargs["timeout_s"] = 45
            if leg.get("expected_thread_id"):
                send_kwargs["conversation_id"] = leg["expected_thread_id"]

        try:
            receipt = self.client.send(leg["agent_id"], prompt, **send_kwargs)
        except Exception:
            # Ambiguous dispatch failure (e.g. HTTP timeout/drop): enter explicit indeterminate state.
            # NEVER set allow_override_unresolved or blindly resend!
            return self.queue.update_relay_leg(
                leg["leg_id"],
                status="indeterminate",
                error_code="dispatch_transport_error",
            )

        local_id = receipt.get("local_request_id")
        provider_req_id = receipt.get("bridge_request_id") or receipt.get("native_execution_id")
        provider_msg_id = receipt.get("native_message_id")
        op_status = receipt.get("status")
        err_code = receipt.get("error_code")

        if op_status == "indeterminate_delivery":
            return self.queue.update_relay_leg(
                leg["leg_id"],
                status="indeterminate",
                local_request_id=local_id,
                provider_request_id=provider_req_id,
                error_code=err_code or "indeterminate_delivery",
            )

        if not receipt.get("accepted"):
            if op_status == "revoked" or (err_code in _REVOKED_ERROR_CODES):
                return self.queue.update_relay_leg(
                    leg["leg_id"],
                    status="blocked",
                    local_request_id=local_id,
                    error_code=err_code or "revoked",
                )
            return self.queue.update_relay_leg(
                leg["leg_id"],
                status="failed",
                local_request_id=local_id,
                error_code=err_code or op_status or "rejected",
            )

        return self.queue.update_relay_leg(
            leg["leg_id"],
            status="dispatched",
            local_request_id=local_id,
            provider_request_id=provider_req_id,
            provider_message_id=provider_msg_id,
            observed_thread_id=receipt.get("conversation_id"),
        )

    def _reconcile_leg(self, job: dict[str, Any], leg: dict[str, Any]) -> dict[str, Any]:
        local_id = leg.get("local_request_id")
        if not local_id:
            return leg
        try:
            res = self.client.result(leg["agent_id"], local_id)
        except Exception:
            return leg

        op_status = res.get("status")
        if op_status in ("pending_dispatch", "queued_by_bridge", "delivery_observed"):
            # Not final execution — remain dispatched so a future relay_once call picks up late replies.
            return leg

        if op_status == "indeterminate_delivery":
            return self.queue.update_relay_leg(
                leg["leg_id"],
                status="indeterminate",
                error_code=res.get("error_code") or "indeterminate_delivery",
            )

        if op_status in ("revoked",):
            return self.queue.update_relay_leg(
                leg["leg_id"],
                status="blocked",
                error_code=res.get("error_code") or "revoked",
            )

        if op_status in ("definitively_failed", "cancelled", "rejected_before_dispatch", "abandoned_local"):
            return self.queue.update_relay_leg(
                leg["leg_id"],
                status="failed",
                error_code=res.get("error_code") or op_status,
            )

        if op_status != "response_received":
            return leg

        # Verify exact identity
        if res.get("agent_id") != leg["agent_id"]:
            return self.queue.update_relay_leg(
                leg["leg_id"],
                status="failed",
                error_code="wrong_agent_identity",
            )

        reply_text = res.get("reply")
        if not _reply_has_exact_ack(reply_text, "ACK", job["test_id"], job["nonce"]):
            return self.queue.update_relay_leg(
                leg["leg_id"],
                status="failed",
                error_code="nonce_mismatch",
            )

        if leg["provider"] == "openai-dots":
            bridge_rid = res.get("bridge_request_id")
            if not isinstance(bridge_rid, str) or not bridge_rid.strip():
                return self.queue.update_relay_leg(
                    leg["leg_id"],
                    status="failed",
                    error_code="missing_bridge_request_id",
                )
            if leg.get("provider_request_id") and bridge_rid != leg["provider_request_id"]:
                return self.queue.update_relay_leg(
                    leg["leg_id"],
                    status="failed",
                    error_code="mismatched_bridge_request_id",
                )
            return self.queue.update_relay_leg(
                leg["leg_id"],
                status="passed",
                provider_request_id=bridge_rid,
                reply_verified=True,
                error_code=None,
            )

        # Muse leg: require verified fresh native_message_id and matching thread
        native_mid = res.get("native_message_id")
        if not isinstance(native_mid, str) or not native_mid.strip():
            return self.queue.update_relay_leg(
                leg["leg_id"],
                status="failed",
                error_code="missing_muse_message_id",
            )
        if self.queue.has_seen_muse_message_id(native_mid, exclude_leg_id=leg["leg_id"]):
            return self.queue.update_relay_leg(
                leg["leg_id"],
                status="failed",
                error_code="reused_muse_message_id",
            )
        observed_thread = res.get("conversation_id")
        if leg.get("expected_thread_id") and observed_thread != leg["expected_thread_id"]:
            return self.queue.update_relay_leg(
                leg["leg_id"],
                status="failed",
                observed_thread_id=observed_thread,
                error_code="wrong_muse_thread",
            )
        return self.queue.update_relay_leg(
            leg["leg_id"],
            status="passed",
            provider_message_id=native_mid,
            observed_thread_id=observed_thread,
            reply_verified=True,
            error_code=None,
        )

    def _advance_return_receipt(self, job: dict[str, Any], legs_by_name: dict[str, dict[str, Any]]) -> dict[str, Any]:
        peer_st = legs_by_name["peer_dot"]["status"]
        muse_st = legs_by_name["muse"]["status"]

        ready_for_receipt = (
            (peer_st == "passed" and muse_st == "passed")
            if self.roster.require_muse
            else (peer_st == "passed" and muse_st in ("passed", "blocked", "not_run"))
        )

        if not ready_for_receipt:
            # Summarize non-ready state without sending completion receipt
            if any(s == "indeterminate" for s in (peer_st, muse_st)):
                return self.queue.update_relay_job(job["job_id"], status="indeterminate")
            if any(s == "blocked" for s in (peer_st, muse_st)):
                return self.queue.update_relay_job(job["job_id"], status="blocked")
            if any(s == "failed" for s in (peer_st, muse_st)):
                return self.queue.update_relay_job(job["job_id"], status="failed")
            return self.queue.update_relay_job(job["job_id"], status="in_progress")

        # Dispatch return completion receipt once (with wait=False) if not yet sent
        return_local_id = job.get("return_local_request_id")
        if not return_local_id:
            receipt_prompt = build_completion_receipt_prompt(
                project_id=job["project_id"],
                test_id=job["test_id"],
                nonce=job["nonce"],
                peer_dot_status=peer_st,
                muse_status=muse_st,
            )
            try:
                rec = self.client.send(
                    job["return_agent_id"],
                    receipt_prompt,
                    correlation_id=f"{job['test_id']}:{job['nonce']}:receipt",
                    idempotency_key=job["return_idempotency_key"],
                    wait=False,
                )
            except Exception:
                return self.queue.update_relay_job(
                    job["job_id"],
                    status="indeterminate",
                    return_status="indeterminate_delivery",
                    error_code="return_dispatch_error",
                )
            return_local_id = rec.get("local_request_id")
            if rec.get("status") == "indeterminate_delivery":
                return self.queue.update_relay_job(
                    job["job_id"],
                    status="indeterminate",
                    return_local_request_id=return_local_id,
                    return_provider_request_id=rec.get("bridge_request_id"),
                    return_status="indeterminate_delivery",
                    error_code=rec.get("error_code") or "indeterminate_delivery",
                )
            if not rec.get("accepted"):
                return self.queue.update_relay_job(
                    job["job_id"],
                    status="failed",
                    return_local_request_id=return_local_id,
                    return_status=rec.get("status"),
                    error_code=rec.get("error_code") or "return_rejected",
                )
            job = self.queue.update_relay_job(
                job["job_id"],
                status="receipt_sent",
                return_local_request_id=return_local_id,
                return_provider_request_id=rec.get("bridge_request_id"),
                return_status=rec.get("status"),
            )

        # Reconcile OverlordGPT's return receipt by exact local_request_id
        try:
            rres = self.client.result(job["return_agent_id"], return_local_id)
        except Exception:
            return job

        rst = rres.get("status")
        if rst in ("pending_dispatch", "queued_by_bridge", "delivery_observed"):
            return self.queue.update_relay_job(job["job_id"], status="receipt_sent", return_status=rst)
        if rst == "indeterminate_delivery":
            return self.queue.update_relay_job(
                job["job_id"],
                status="indeterminate",
                return_status=rst,
                error_code=rres.get("error_code") or "return_indeterminate",
            )
        if rst != "response_received":
            return self.queue.update_relay_job(
                job["job_id"],
                status="failed",
                return_status=rst,
                error_code=rres.get("error_code") or rst,
            )

        if rres.get("agent_id") != job["return_agent_id"]:
            return self.queue.update_relay_job(
                job["job_id"],
                status="failed",
                return_status=rst,
                error_code="return_wrong_agent_identity",
            )
        if job.get("return_provider_request_id") and rres.get("bridge_request_id") != job["return_provider_request_id"]:
            return self.queue.update_relay_job(
                job["job_id"],
                status="failed",
                return_status=rst,
                error_code="return_mismatched_bridge_request_id",
            )
        if not _reply_has_exact_ack(rres.get("reply"), "RECEIPT_ACK", job["test_id"], job["nonce"]):
            return self.queue.update_relay_job(
                job["job_id"],
                status="failed",
                return_status=rst,
                error_code="return_ack_mismatch",
            )

        return self.queue.update_relay_job(
            job["job_id"],
            status="completed",
            return_status=rst,
            return_provider_request_id=rres.get("bridge_request_id") or job.get("return_provider_request_id"),
            return_reply_verified=True,
            error_code=None,
        )

    async def step_once(self) -> dict[str, Any]:
        """Execute one opt-in relay pass: poll/admit new pushes, then advance all incomplete jobs."""
        poll_summary = await self.poll_and_admit()
        updated_jobs: list[dict[str, Any]] = []

        for job in self.queue.list_relay_jobs(only_incomplete=True):
            legs_by_name: dict[str, dict[str, Any]] = {}
            for leg in job["legs"]:
                st = leg["status"]
                if st == "pending" and not leg.get("local_request_id"):
                    leg = self._dispatch_leg(job, leg)
                if leg["status"] in ("dispatched", "indeterminate") and leg.get("local_request_id"):
                    leg = self._reconcile_leg(job, leg)
                legs_by_name[leg["leg_name"]] = leg

            job = self._advance_return_receipt(job, legs_by_name)
            updated_jobs.append(job)

        return {
            "poll": poll_summary,
            "jobs": updated_jobs,
        }
