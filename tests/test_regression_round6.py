"""Round 6 targeted regression tests (STS-R6-001 through STS-R6-006)."""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import stat
import time

import httpx

from stratosphere.adapters.meta_muse import MuseAdapter
from stratosphere.adapters.openai_dots import DotsAdapter
from stratosphere.credentials import CredentialStore
from stratosphere.models import AuthRequest, OperationStatus, Provider, SendRequest, VerificationState
from stratosphere.registry import Registry


def _write_exec(path: Path, body: str) -> Path:
    path.write_text("#!/usr/bin/env python3\n" + body, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IEXEC)
    return path


def test_r6_001_dots_challenge_rejects_wrong_token_and_accepts_exact_token(tmp_path):
    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    reply_mode = {"mode": "wrong"}
    last_text = {"text": ""}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/api/subscriptions":
            return httpx.Response(200, json={"subscriptions": [{"id": "sub-q", "channel": "default"}]})
        if request.method == "POST" and request.url.path == "/api/messages":
            body = json.loads(request.read().decode())
            last_text["text"] = body["text"]
            return httpx.Response(202, json={"request_id": "req-q", "subscription_id": "sub-q", "channel": "default"})
        if request.method == "GET" and request.url.path == "/api/messages/req-q":
            rep = "WRONG_UNRELATED_REPLY" if reply_mode["mode"] == "wrong" else f"ACK {last_text['text']}"
            return httpx.Response(
                200,
                json={"request_id": "req-q", "subscription_id": "sub-q", "channel": "default", "reply_status": "replied", "reply": rep},
            )
        if request.method == "GET" and request.url.path == "/api/messages/req-q/responses":
            return httpx.Response(200, json={"messages": []})
        return httpx.Response(404)

    ad = DotsAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(handler))
    auth = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.OPENAI_DOTS,
                alias="q",
                credentials={
                    "bridge_url": "http://127.0.0.1:8771",
                    "bridge_api_key": "k",
                    "consumer_id": "c",
                    "subscription_id": "sub-q",
                },
            )
        )
    )
    assert auth.verified is True

    # Wrong token in reply MUST fail challenge qualification
    bad = asyncio.run(ad.verify_account(auth.account_id, run_challenge=True, challenge_timeout_s=5))
    assert bad.verified is False
    assert bad.error_code == "challenge_token_mismatch"
    assert bad.verification_status == VerificationState.SUBSCRIPTION_VERIFIED.value
    assert reg.get_account(auth.account_id).verification_status == VerificationState.SUBSCRIPTION_VERIFIED.value

    # Correct token in reply MUST succeed and transition to agent_response_verified
    reply_mode["mode"] = "correct"
    good = asyncio.run(ad.verify_account(auth.account_id, run_challenge=True, challenge_timeout_s=5))
    assert good.verified is True
    assert good.verification_status == VerificationState.AGENT_RESPONSE_VERIFIED.value
    assert reg.get_account(auth.account_id).verification_status == VerificationState.AGENT_RESPONSE_VERIFIED.value
    reg.close()


def test_r6_004_dots_malformed_2xx_ack_is_indeterminate_preserving_idempotency(tmp_path):
    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/api/subscriptions":
            return httpx.Response(200, json={"subscriptions": [{"id": "sub-a", "channel": "default"}]})
        if request.method == "POST" and request.url.path == "/api/messages":
            # Bridge accepted (202) but returned malformed non-JSON body
            return httpx.Response(202, content=b"<html>truncated proxy body</html>")
        return httpx.Response(404)

    ad = DotsAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(handler))
    auth = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.OPENAI_DOTS,
                alias="a",
                credentials={
                    "bridge_url": "http://127.0.0.1:8771",
                    "bridge_api_key": "k",
                    "consumer_id": "c",
                    "subscription_id": "sub-a",
                },
            )
        )
    )
    agent = asyncio.run(ad.discover_agents(auth.account_id))[0].agent_id
    receipt = asyncio.run(ad.send(SendRequest(agent_id=agent, content="hello", idempotency_key="idem-preserve-1")))
    assert receipt.accepted is False
    assert receipt.status == OperationStatus.INDETERMINATE_DELIVERY.value
    assert receipt.idempotency_key == "idem-preserve-1"
    op = reg.get_operation(receipt.local_request_id)
    assert op["status"] == OperationStatus.INDETERMINATE_DELIVERY.value
    assert op["idempotency_key"] == "idem-preserve-1"
    reg.close()


def test_r6_005_dots_wait_result_enforces_bounded_deadline(tmp_path):
    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")

    async def slow_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/api/subscriptions":
            return httpx.Response(200, json={"subscriptions": [{"id": "sub-s", "channel": "default"}]})
        if request.method == "POST" and request.url.path == "/api/messages":
            return httpx.Response(202, json={"request_id": "req-slow", "subscription_id": "sub-s", "channel": "default"})
        if request.method == "GET" and request.url.path == "/api/messages/req-slow":
            await asyncio.sleep(3.0)
            return httpx.Response(200, json={"request_id": "req-slow", "subscription_id": "sub-s", "channel": "default", "reply_status": "pending"})
        return httpx.Response(404)

    ad = DotsAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(slow_handler))
    auth = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.OPENAI_DOTS,
                alias="s",
                credentials={
                    "bridge_url": "http://127.0.0.1:8771",
                    "bridge_api_key": "k",
                    "consumer_id": "c",
                    "subscription_id": "sub-s",
                },
            )
        )
    )
    agent = asyncio.run(ad.discover_agents(auth.account_id))[0].agent_id
    receipt = asyncio.run(ad.send(SendRequest(agent_id=agent, content="slow task")))
    assert receipt.accepted is True

    t0 = time.monotonic()
    res = asyncio.run(ad.wait_result(agent, receipt.local_request_id, timeout_s=1))
    elapsed = time.monotonic() - t0
    assert elapsed < 1.8, f"wait_result exceeded 1s deadline: {elapsed:.2f}s"
    assert res.error_code == "wait_timeout"
    # Local wait timeout must NOT mark remote operation as failed
    assert reg.get_operation(receipt.local_request_id)["status"] == OperationStatus.QUEUED_BY_BRIDGE.value
    reg.close()


def test_r6_001_002_003_006_muse_challenge_concurrency_async_and_identity_drift(tmp_path, monkeypatch):
    profiles_dir = tmp_path / "muse-profiles"
    state_file = tmp_path / "muse-state.json"
    state_file.write_text(json.dumps({"vm_id": "vm-orig-1", "seq": 10, "history": [], "wrong_challenge": False}), encoding="utf-8")
    monkeypatch.setenv("STRATOSPHERE_MUSE_PROFILES_DIR", str(profiles_dir))
    # Inject parent env overrides that MUST be stripped by MuseCliTransport
    monkeypatch.setenv("MUSE_VM_ID", "vm-hijacked-from-env")
    monkeypatch.setenv("MUSE_NODE_ID", "node-hijacked-from-env")

    fake_cli = _write_exec(
        tmp_path / "fake-muse-r6",
        f"""
import json, os, sys, time
from pathlib import Path

assert "MUSE_VM_ID" not in os.environ, "MUSE_VM_ID leaked!"
assert "MUSE_NODE_ID" not in os.environ, "MUSE_NODE_ID leaked!"

sf = Path({str(state_file)!r})
st = json.loads(sf.read_text(encoding="utf-8"))
cmd = sys.argv[1]

if cmd == "status":
    print(json.dumps({{"vm_id": st["vm_id"], "sessions": 1, "unread": 0, "identity": {{"name": "Muse"}}}}))
elif cmd == "send":
    text = sys.argv[2]
    wait_s = int(sys.argv[sys.argv.index("--wait") + 1]) if "--wait" in sys.argv else 0
    time.sleep(0.15)
    st = json.loads(sf.read_text(encoding="utf-8"))
    st["seq"] += 1
    reply_text = "WRONG_MUSE_REPLY" if st.get("wrong_challenge") else f"REPLY_TO:{{text}}"
    msg = {{"seq": st["seq"], "role": "assistant", "message_id": f"m-{{st['seq']}}", "text": reply_text}}
    st["history"].append(msg)
    sf.write_text(json.dumps(st), encoding="utf-8")
    if wait_s > 0:
        print(json.dumps({{"sent": True, "stream": st["seq"], "reply": msg}}))
    else:
        print(json.dumps({{"sent": True, "stream": st["seq"]}}))
elif cmd == "history":
    print(json.dumps(st["history"]))
""",
    )
    monkeypatch.setenv("STRATOSPHERE_MUSE_CLI", str(fake_cli))

    reg = Registry(db_path=tmp_path / "r.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    ma = MuseAdapter(reg, creds)

    auth = asyncio.run(ma.authenticate(AuthRequest(provider=Provider.META_MUSE, alias="m", credentials={"muse_profile": "primary"})))
    assert auth.verified is True
    assert auth.identity.external_account_id == "vm-orig-1"
    agent = asyncio.run(ma.discover_agents(auth.account_id))[0].agent_id

    # STS-R6-001: Wrong challenge token rejected
    st = json.loads(state_file.read_text())
    st["wrong_challenge"] = True
    state_file.write_text(json.dumps(st))
    bad_ch = asyncio.run(ma.verify_account(auth.account_id, run_challenge=True, challenge_timeout_s=5))
    assert bad_ch.verified is False
    assert bad_ch.error_code == "challenge_token_mismatch"

    st = json.loads(state_file.read_text())
    st["wrong_challenge"] = False
    state_file.write_text(json.dumps(st))
    good_ch = asyncio.run(ma.verify_account(auth.account_id, run_challenge=True, challenge_timeout_s=5))
    assert good_ch.verified is True
    assert good_ch.verification_status == VerificationState.AGENT_RESPONSE_VERIFIED.value

    # STS-R6-002: Two concurrent sends on the same conversation are serialized & get distinct replies
    async def two_concurrent():
        return await asyncio.gather(
            ma.send(SendRequest(agent_id=agent, content="first-msg", wait=True, timeout_s=5)),
            ma.send(SendRequest(agent_id=agent, content="second-msg", wait=True, timeout_s=5)),
        )

    r1, r2 = asyncio.run(two_concurrent())
    assert r1.reply == "REPLY_TO:first-msg"
    assert r2.reply == "REPLY_TO:second-msg"
    assert r1.native_message_id != r2.native_message_id

    # STS-R6-003: Asynchronous send(wait=False) + get_result() / wait_result() retrieves reply
    async_rcpt = asyncio.run(ma.send(SendRequest(agent_id=agent, content="async-msg", wait=False)))
    assert async_rcpt.accepted is True
    assert async_rcpt.status == OperationStatus.DELIVERY_OBSERVED.value
    got = asyncio.run(ma.wait_result(agent, async_rcpt.local_request_id, timeout_s=5))
    assert got.status == OperationStatus.RESPONSE_RECEIVED.value
    assert got.reply == "REPLY_TO:async-msg"

    # STS-R6-006: Identity drift (vm_id changed) detected in health() and blocks send()
    st = json.loads(state_file.read_text())
    st["vm_id"] = "vm-different-owner-999"
    state_file.write_text(json.dumps(st))

    h = asyncio.run(ma.health(agent))
    assert h.connected is False
    assert h.status == VerificationState.DEGRADED.value
    assert h.details["error_code"] == "identity_drift"

    blocked = asyncio.run(ma.send(SendRequest(agent_id=agent, content="should-block")))
    assert blocked.accepted is False
    assert blocked.status == OperationStatus.REJECTED_BEFORE_DISPATCH.value
    reg.close()
