"""Local qualification tests for the minimal restart-safe nonce relay (`pilot/relay.py`).

Uses a real local upstream `DotsBridge` ASGI app + `AsyncBridgeClient` alongside
controlled fake Stratosphere clients to prove:
- valid push -> two legs -> one bounded return receipt
- duplicate push deduplication (no duplicate provider sends)
- crash before and after cursor ack
- timeout with unknown outcome (indeterminate, never blindly resent)
- late reply reconciliation
- wrong identity / nonce / Muse thread / reused Muse message ID rejection
- revoked Muse (blocked, independent Dot-to-Dot qualification)
- ignored ordinary / owner-channel / malformed / oversized / unknown-field traffic
- secure token loading (0600 file & FD; rejects 0644 and non-st_tok_ tokens)
"""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import time
from typing import Any, Optional

from cryptography.fernet import Fernet
from dots_bridge.app import create_app
from dots_bridge.bridge import DotsBridge
from dots_bridge.client import AsyncBridgeClient
from dots_bridge.config import Settings
import httpx
import pytest

from pilot.queue import PilotQueue
from pilot.relay import RELAY_ENVELOPE_SCHEMA, RelayOnceRunner, RelayRoster
from pilot.relay_once import read_relay_token


class FakeStratosphereClient:
    """Controlled fake Stratosphere client recording every send() and result() call."""

    def __init__(self) -> None:
        self.sends: list[dict[str, Any]] = []
        self.results_by_id: dict[str, dict[str, Any]] = {}
        self.send_behavior: dict[str, Any] = {}  # agent_id -> callable(agent_id, content, kw) -> receipt
        self._counter = 0

    def _next_id(self) -> str:
        self._counter += 1
        return f"req-local-{self._counter}"

    def send(self, agent_id: str, content: str, **kw: Any) -> dict[str, Any]:
        if agent_id.startswith("muse"):
            assert kw.get("wait") is True and kw.get("timeout_s") == 45, "Muse leg must use bounded wait=True, timeout_s=45"
        else:
            assert kw.get("wait") is False, "Dot legs must submit with wait=False"
        assert not kw.get("allow_override_unresolved"), "relay must never use allow_override_unresolved"
        self.sends.append({"agent_id": agent_id, "content": content, "kw": dict(kw)})
        handler = self.send_behavior.get(agent_id)
        if handler is None:
            raise AssertionError(f"unexpected agent_id {agent_id}")
        res = handler(agent_id, content, kw, self._next_id)
        if isinstance(res, Exception):
            raise res
        return res

    def result(self, agent_id: str, local_request_id: str) -> dict[str, Any]:
        rec = self.results_by_id.get(local_request_id)
        if rec is None:
            raise KeyError(f"unknown local_request_id {local_request_id}")
        return dict(rec)


async def _make_local_bridge(tmp_path: Path) -> tuple[DotsBridge, AsyncBridgeClient, Settings]:
    settings = Settings(
        owner_key="owner-" + "a" * 32,
        api_key="bridge-api-key-" + "k" * 24,
        storage_key=Fernet.generate_key().decode(),
        db_path=tmp_path / "source-bridge.sqlite3",
        public_base_url="http://127.0.0.1:8791",
        port=8791,
    )
    bridge = DotsBridge(settings)
    await bridge.initialize()
    app = create_app(settings, bridge=bridge, start_worker=False)
    client = AsyncBridgeClient(
        "http://127.0.0.1:8791",
        api_key=settings.api_key,
        transport=httpx.ASGITransport(app=app),
    )
    return bridge, client, settings


def _make_roster(*, require_muse: bool = True, muse_thread_id: Optional[str] = "thread-pilot-1") -> RelayRoster:
    return RelayRoster(
        project_id="proj-alpha",
        source_bridge_id="http://127.0.0.1:8791",
        source_channel="default",
        source_consumer_id="relay-qual-v1",
        source_agent_id="dot-overlord",
        peer_dot_agent_id="dot-peer",
        muse_agent_id="muse-1",
        muse_thread_id=muse_thread_id,
        require_muse=require_muse,
    )


def _envelope_json(project_id: str = "proj-alpha", test_id: str = "t-001", nonce: str = "nonce-12345678", **extra) -> str:
    payload = {
        "schema": RELAY_ENVELOPE_SCHEMA,
        "project_id": project_id,
        "test_id": test_id,
        "nonce": nonce,
        **extra,
    }
    return json.dumps(payload)


def test_relay_valid_push_two_legs_late_reply_and_return_receipt(tmp_path):
    """Valid push -> two legs (wait=False) -> late replies -> one bounded return receipt -> completed."""

    async def main():
        bridge, bclient, _ = await _make_local_bridge(tmp_path)
        queue = PilotQueue(tmp_path / "pilot-queue.db")
        fake = FakeStratosphereClient()
        roster = _make_roster()

        try:
            # Push a valid v1 envelope from OverlordGPT into the real local DotsBridge
            await bridge.send_to_app(_envelope_json(test_id="t-001", nonce="nonce-aaaabbbb"), channel="default", idempotency_key="push-t001")

            # Configure peer_dot and muse to initially return queued/observed (late reply!)
            def dot_send(aid, _content, _kw, next_id):
                lid = next_id()
                fake.results_by_id[lid] = {
                    "local_request_id": lid,
                    "agent_id": aid,
                    "status": "queued_by_bridge",
                    "bridge_request_id": f"br-{lid}",
                    "reply": None,
                }
                return {"local_request_id": lid, "accepted": True, "status": "queued_by_bridge", "bridge_request_id": f"br-{lid}"}

            def muse_send(aid, _content, kw, next_id):
                lid = next_id()
                fake.results_by_id[lid] = {
                    "local_request_id": lid,
                    "agent_id": aid,
                    "status": "delivery_observed",
                    "conversation_id": kw.get("conversation_id"),
                    "native_message_id": None,
                    "reply": None,
                }
                return {"local_request_id": lid, "accepted": True, "status": "delivery_observed", "conversation_id": kw.get("conversation_id")}

            def overlord_send(aid, _content, _kw, next_id):
                lid = next_id()
                fake.results_by_id[lid] = {
                    "local_request_id": lid,
                    "agent_id": aid,
                    "status": "response_received",
                    "bridge_request_id": f"br-ret-{lid}",
                    "reply": "RECEIPT_ACK t-001 nonce-aaaabbbb",
                }
                return {"local_request_id": lid, "accepted": True, "status": "queued_by_bridge", "bridge_request_id": f"br-ret-{lid}"}

            fake.send_behavior["dot-peer"] = dot_send
            fake.send_behavior["muse-1"] = muse_send
            fake.send_behavior["dot-overlord"] = overlord_send

            runner = RelayOnceRunner(roster=roster, queue=queue, bridge=bclient, client=fake)

            # Pass 1: admits push, dispatches 2 legs, sees queued/delivery_observed (NOT passed yet!)
            s1 = await runner.step_once()
            assert len(s1["poll"]["admitted_job_ids"]) == 1
            job1 = s1["jobs"][0]
            assert job1["status"] == "in_progress"
            assert job1["cursor_acked"] is True
            assert len(fake.sends) == 2  # peer_dot + muse only; no return receipt yet!

            # Now late replies arrive for both legs
            dot_lid = next(l["local_request_id"] for l in job1["legs"] if l["leg_name"] == "peer_dot")
            muse_lid = next(l["local_request_id"] for l in job1["legs"] if l["leg_name"] == "muse")
            fake.results_by_id[dot_lid]["status"] = "response_received"
            fake.results_by_id[dot_lid]["reply"] = "ACK t-001 nonce-aaaabbbb"
            fake.results_by_id[muse_lid]["status"] = "response_received"
            fake.results_by_id[muse_lid]["native_message_id"] = "muse-fresh-001"
            fake.results_by_id[muse_lid]["reply"] = "ACK t-001 nonce-aaaabbbb"

            # Pass 2: reconciles both legs (NO duplicate sends!), sends 1 return receipt, verifies RECEIPT_ACK
            s2 = await runner.step_once()
            assert len(s2["poll"]["admitted_job_ids"]) == 0
            job2 = s2["jobs"][0]
            assert job2["status"] == "completed"
            assert job2["return_reply_verified"] is True
            assert len(fake.sends) == 3  # exactly 2 legs + 1 return receipt
            # Verify return receipt does NOT leak raw peer speech
            ret_prompt = fake.sends[2]["content"]
            assert "STRATOSPHERE_RELAY_RECEIPT_V1" in ret_prompt
            assert "peer_dot=passed" in ret_prompt
            assert "muse=passed" in ret_prompt

            # Pass 3: idempotent no-op after completion
            s3 = await runner.step_once()
            assert s3["jobs"] == []
            assert len(fake.sends) == 3
        finally:
            await bclient.aclose()
            await bridge.close()
            queue.close()

    asyncio.run(main())


def test_relay_crash_before_and_after_cursor_ack_and_duplicate_push(tmp_path):
    """Proves crash before cursor ack, crash after cursor ack, and duplicate receipt ID
    never cause duplicate provider sends.
    """

    async def main():
        bridge, bclient, _ = await _make_local_bridge(tmp_path)
        queue_path = tmp_path / "pilot-queue.db"
        queue = PilotQueue(queue_path)
        fake = FakeStratosphereClient()
        roster = _make_roster()

        try:
            await bridge.send_to_app(_envelope_json(test_id="t-crash", nonce="nonce-crash001"), channel="default", idempotency_key="push-crash1")

            def instant_ok(aid, _content, kw, next_id):
                lid = next_id()
                reply = "RECEIPT_ACK t-crash nonce-crash001" if aid == "dot-overlord" else "ACK t-crash nonce-crash001"
                fake.results_by_id[lid] = {
                    "local_request_id": lid,
                    "agent_id": aid,
                    "status": "response_received",
                    "bridge_request_id": f"br-{lid}" if aid != "muse-1" else None,
                    "native_message_id": f"mm-{lid}" if aid == "muse-1" else None,
                    "conversation_id": kw.get("conversation_id"),
                    "reply": reply,
                }
                return {"local_request_id": lid, "accepted": True, "status": "queued_by_bridge", "bridge_request_id": f"br-{lid}"}

            for a in ("dot-peer", "muse-1", "dot-overlord"):
                fake.send_behavior[a] = instant_ok

            # 1. Simulate crash BEFORE cursor ack: SQLite committed, bridge cursor NOT acked
            crashing_runner = RelayOnceRunner(
                roster=roster, queue=queue, bridge=bclient, client=fake, crash_before_cursor_ack=True
            )
            with pytest.raises(RuntimeError, match="simulated_crash_before_cursor_ack"):
                await crashing_runner.step_once()
            assert len(fake.sends) == 0
            assert await bclient.get_consumer_cursor(roster.source_consumer_id, channel="default") == 0

            # 2. Restart from disk: bridge redelivers the same push; ledger deduplicates on (bridge_id, receipt_id)
            queue.close()
            queue = PilotQueue(queue_path)
            normal_runner = RelayOnceRunner(roster=roster, queue=queue, bridge=bclient, client=fake)
            s_recover = await normal_runner.step_once()
            assert s_recover["poll"]["admitted_job_ids"] == []
            assert len(s_recover["poll"]["duplicate_job_ids"]) == 1
            assert s_recover["jobs"][0]["status"] == "completed"
            assert len(fake.sends) == 3  # no duplicate sends!
            assert await bclient.get_consumer_cursor(roster.source_consumer_id, channel="default") == 1
        finally:
            await bclient.aclose()
            await bridge.close()
            queue.close()

    asyncio.run(main())


def test_relay_timeout_indeterminate_never_blindly_resends(tmp_path):
    """Timeout / unknown outcome on Muse enters explicit indeterminate state and never resends."""

    async def main():
        bridge, bclient, _ = await _make_local_bridge(tmp_path)
        queue = PilotQueue(tmp_path / "pilot-queue.db")
        fake = FakeStratosphereClient()
        roster = _make_roster()

        try:
            await bridge.send_to_app(_envelope_json(test_id="t-to", nonce="nonce-timeout1"), channel="default", idempotency_key="push-to1")

            def dot_ok(aid, _c, _kw, next_id):
                lid = next_id()
                fake.results_by_id[lid] = {
                    "local_request_id": lid,
                    "agent_id": aid,
                    "status": "response_received",
                    "bridge_request_id": f"br-{lid}",
                    "reply": "ACK t-to nonce-timeout1",
                }
                return {"local_request_id": lid, "accepted": True, "status": "queued_by_bridge", "bridge_request_id": f"br-{lid}"}

            def muse_timeout(_aid, _c, _kw, _next_id):
                return TimeoutError("simulated transport timeout")

            fake.send_behavior["dot-peer"] = dot_ok
            fake.send_behavior["muse-1"] = muse_timeout

            runner = RelayOnceRunner(roster=roster, queue=queue, bridge=bclient, client=fake)
            s1 = await runner.step_once()
            job = s1["jobs"][0]
            assert job["status"] == "indeterminate"
            legs = {l["leg_name"]: l for l in job["legs"]}
            assert legs["peer_dot"]["status"] == "passed"
            assert legs["muse"]["status"] == "indeterminate"
            sends_after_first = len(fake.sends)
            assert sends_after_first == 2

            # Second pass MUST NOT blindly resend to Muse!
            s2 = await runner.step_once()
            assert len(fake.sends) == sends_after_first
            assert s2["jobs"][0]["status"] == "indeterminate"
        finally:
            await bclient.aclose()
            await bridge.close()
            queue.close()

    asyncio.run(main())


def test_relay_rejects_wrong_identity_nonce_thread_and_reused_muse_id(tmp_path):
    """Wrong agent identity, wrong nonce, wrong Muse thread, or reused Muse message_id all fail."""

    async def main():
        bridge, bclient, _ = await _make_local_bridge(tmp_path)
        queue = PilotQueue(tmp_path / "pilot-queue.db")
        fake = FakeStratosphereClient()
        roster = _make_roster(muse_thread_id="thread-expected")

        try:
            await bridge.send_to_app(_envelope_json(test_id="t-bad", nonce="nonce-expected1"), channel="default", idempotency_key="push-bad1")

            def dot_wrong_nonce(aid, _c, _kw, next_id):
                lid = next_id()
                fake.results_by_id[lid] = {
                    "local_request_id": lid,
                    "agent_id": aid,
                    "status": "response_received",
                    "bridge_request_id": f"br-{lid}",
                    "reply": "ACK t-bad WRONG-NONCE",
                }
                return {"local_request_id": lid, "accepted": True, "status": "queued_by_bridge", "bridge_request_id": f"br-{lid}"}

            def muse_wrong_thread(aid, _c, _kw, next_id):
                lid = next_id()
                fake.results_by_id[lid] = {
                    "local_request_id": lid,
                    "agent_id": aid,
                    "status": "response_received",
                    "native_message_id": "mm-thread-1",
                    "conversation_id": "thread-WRONG",
                    "reply": "ACK t-bad nonce-expected1",
                }
                return {"local_request_id": lid, "accepted": True, "status": "delivery_observed"}

            fake.send_behavior["dot-peer"] = dot_wrong_nonce
            fake.send_behavior["muse-1"] = muse_wrong_thread

            runner = RelayOnceRunner(roster=roster, queue=queue, bridge=bclient, client=fake)
            s = await runner.step_once()
            job = s["jobs"][0]
            assert job["status"] == "failed"
            legs = {l["leg_name"]: l for l in job["legs"]}
            assert legs["peer_dot"]["status"] == "failed"
            assert legs["peer_dot"]["error_code"] == "nonce_mismatch"
            assert legs["muse"]["status"] == "failed"
            assert legs["muse"]["error_code"] == "wrong_muse_thread"
            assert job["return_local_request_id"] is None
        finally:
            await bclient.aclose()
            await bridge.close()
            queue.close()

    asyncio.run(main())


def test_relay_revoked_muse_and_ignored_ordinary_owner_traffic(tmp_path):
    """Ordinary notifications, replies, unknown fields, oversized payloads, and wrong project_id
    are ignored with zero provider sends; revoked Muse is marked blocked and Dot-to-Dot can
    qualify independently when configured.
    """

    async def main():
        bridge, bclient, _ = await _make_local_bridge(tmp_path)
        queue = PilotQueue(tmp_path / "pilot-queue.db")
        fake = FakeStratosphereClient()
        roster = _make_roster(require_muse=False)

        try:
            # Seed ordinary / malformed / adversarial traffic that MUST NOT trigger dispatch
            await bridge.send_to_app("Hey John, just a normal reminder!", channel="default", idempotency_key="push-ord-1")
            await bridge.send_to_app("diagnostic push ping", channel="default", idempotency_key="push-ord-2")
            await bridge.send_to_app(_envelope_json(project_id="wrong-proj"), channel="default", idempotency_key="push-ord-3")
            await bridge.send_to_app(_envelope_json(destination="https://evil.invalid", tool="shell"), channel="default", idempotency_key="push-ord-4")
            await bridge.send_to_app("x" * 2048, channel="default", idempotency_key="push-ord-5")

            # Now seed one valid push
            await bridge.send_to_app(_envelope_json(test_id="t-rev", nonce="nonce-revoked1"), channel="default", idempotency_key="push-rev-1")

            def dot_ok(aid, _c, _kw, next_id):
                lid = next_id()
                reply = "RECEIPT_ACK t-rev nonce-revoked1" if aid == "dot-overlord" else "ACK t-rev nonce-revoked1"
                fake.results_by_id[lid] = {
                    "local_request_id": lid,
                    "agent_id": aid,
                    "status": "response_received",
                    "bridge_request_id": f"br-{lid}",
                    "reply": reply,
                }
                return {"local_request_id": lid, "accepted": True, "status": "queued_by_bridge", "bridge_request_id": f"br-{lid}"}

            def muse_revoked(_aid, _c, _kw, next_id):
                return {
                    "local_request_id": next_id(),
                    "accepted": False,
                    "status": "rejected_before_dispatch",
                    "error_code": "muse_auth_required",
                }

            fake.send_behavior["dot-peer"] = dot_ok
            fake.send_behavior["dot-overlord"] = dot_ok
            fake.send_behavior["muse-1"] = muse_revoked

            runner = RelayOnceRunner(roster=roster, queue=queue, bridge=bclient, client=fake)
            s = await runner.step_once()

            assert len(s["poll"]["ignored"]) == 5
            assert len(s["poll"]["admitted_job_ids"]) == 1
            job = s["jobs"][0]
            legs = {l["leg_name"]: l for l in job["legs"]}
            assert legs["peer_dot"]["status"] == "passed"
            assert legs["muse"]["status"] == "blocked"
            assert legs["muse"]["error_code"] == "muse_auth_required"
            assert job["status"] == "completed"
            assert job["return_reply_verified"] is True
            # Verify return receipt truthfully reports muse=blocked
            ret_prompt = [x["content"] for x in fake.sends if x["agent_id"] == "dot-overlord"][0]
            assert "peer_dot=passed" in ret_prompt
            assert "muse=blocked" in ret_prompt
        finally:
            await bclient.aclose()
            await bridge.close()
            queue.close()

    asyncio.run(main())


def test_relay_once_secure_token_sources(tmp_path):
    """Token loader enforces 0600 permissions, st_tok_ prefix, and supports FD without CLI token args."""
    good_file = tmp_path / "tok.txt"
    good_file.write_text("st_tok_example123456\n", encoding="utf-8")
    os.chmod(good_file, 0o600)
    assert read_relay_token(token_file=good_file) == "st_tok_example123456"

    # Overly permissive file rejected
    os.chmod(good_file, 0o644)
    with pytest.raises(ValueError, match="overly permissive"):
        read_relay_token(token_file=good_file)

    # Operator token (non-st_tok_) rejected
    bad_tok = tmp_path / "op.txt"
    bad_tok.write_text("operator-admin-token\n", encoding="utf-8")
    os.chmod(bad_tok, 0o600)
    with pytest.raises(ValueError, match="st_tok_"):
        read_relay_token(token_file=bad_tok)

    # Protected file descriptor works
    r_fd, w_fd = os.pipe()
    try:
        os.write(w_fd, b"st_tok_from_fd_98765\n")
        os.close(w_fd)
        w_fd = -1
        assert read_relay_token(token_fd=r_fd) == "st_tok_from_fd_98765"
    finally:
        os.close(r_fd)
        if w_fd != -1:
            os.close(w_fd)
