"""Round 7 regression and provider contract tests (R7-001 through R7-011)."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
import stat

from fastapi.testclient import TestClient
import httpx

from stratosphere.adapters.gemini_spark import GeminiSparkAdapter, create_spark_mcp_app
from stratosphere.adapters.hark import HarkAdapter
from stratosphere.adapters.instinct import InstinctAdapter
from stratosphere.adapters.meta_muse import MuseAdapter
from stratosphere.adapters.poke import PokeAdapter, create_poke_mcp_callback_app
from stratosphere.credentials import CredentialStore
from stratosphere.models import (
    AuthRequest,
    HistoryRequest,
    NativeOperationRequest,
    OperationStatus,
    Provider,
    SendRequest,
    VerificationState,
)
from stratosphere.registry import Registry


def _write_exec(path: Path, body: str) -> Path:
    path.write_text("#!/usr/bin/env python3\n" + body, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IEXEC)
    return path


def test_r7_001_002_003_004_005_poke_callback_atomicity_ack_revocation_and_idempotency(tmp_path):
    reg = Registry(db_path=tmp_path / "p.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    post_count = {"n": 0}
    ack_mode = {"mode": "ok"}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/api/v1/user/profile":
            return httpx.Response(200, json={"id": "u-r7", "name": "Owner"})
        if request.method == "POST" and request.url.path == "/api/v1/inbound/api-message":
            post_count["n"] += 1
            if ack_mode["mode"] == "empty":
                return httpx.Response(200, json={})
            if ack_mode["mode"] == "rejected":
                return httpx.Response(200, json={"success": False})
            return httpx.Response(200, json={"success": True, "id": f"pm-{post_count['n']}"})
        return httpx.Response(404)

    ad = PokeAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(handler))
    auth = asyncio.run(ad.authenticate(AuthRequest(provider=Provider.POKE, alias="p", credentials={"api_key": "k-r7"})))
    assert auth.verified is True
    agent = asyncio.run(ad.discover_agents(auth.account_id))[0].agent_id

    # R7-003: empty 2xx ack -> indeterminate_delivery; success=false -> definitively_failed
    ack_mode["mode"] = "empty"
    r_empty = asyncio.run(ad.send(SendRequest(agent_id=agent, content="empty-ack")))
    assert r_empty.accepted is False
    assert r_empty.status == OperationStatus.INDETERMINATE_DELIVERY.value
    assert r_empty.error_code == "poke_missing_ack"

    ack_mode["mode"] = "rejected"
    r_rej = asyncio.run(ad.send(SendRequest(agent_id=agent, content="explicit-reject")))
    assert r_rej.accepted is False
    assert r_rej.status == OperationStatus.DEFINITIVELY_FAILED.value
    assert r_rej.error_code == "poke_rejected"

    # R7-005: Durable idempotency (replay returns same receipt without duplicate POST; mismatch conflicts)
    ack_mode["mode"] = "ok"
    before = post_count["n"]
    r1 = asyncio.run(ad.send(SendRequest(agent_id=agent, content="idem-hello", idempotency_key="poke-idem-1")))
    assert r1.accepted is True
    assert post_count["n"] == before + 1

    r1_replay = asyncio.run(ad.send(SendRequest(agent_id=agent, content="idem-hello", idempotency_key="poke-idem-1")))
    assert r1_replay.local_request_id == r1.local_request_id
    assert post_count["n"] == before + 1  # No duplicate dispatch!

    r1_conflict = asyncio.run(ad.send(SendRequest(agent_id=agent, content="DIFFERENT", idempotency_key="poke-idem-1")))
    assert r1_conflict.accepted is False
    assert r1_conflict.error_code == "idempotency_conflict"

    # R7-001: Callback WITHOUT local_request_id MUST be rejected (no ambiguous fallback!)
    cb_app = create_poke_mcp_callback_app(reg, creds)
    cb = TestClient(cb_app)
    token = creds.get(auth.identity.credential_ref)["callback_token"]
    no_rid = cb.post(
        f"/v1/callbacks/poke/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {token}"},
        json={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "reply_to_stratosphere", "arguments": {"text": "orphan"}}},
    )
    assert no_rid.status_code == 200
    assert no_rid.json()["result"]["isError"] is True
    assert "missing_local_request_id" in no_rid.json()["result"]["content"][0]["text"]

    # R7-002: First valid reply succeeds atomically; duplicate reply is rejected & cannot overwrite
    first_cb = cb.post(
        f"/v1/callbacks/poke/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {token}"},
        json={
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {"name": "reply_to_stratosphere", "arguments": {"local_request_id": r1.local_request_id, "text": "FIRST_REPLY"}},
        },
    )
    assert first_cb.json()["result"].get("isError") is not True

    dup_cb = cb.post(
        f"/v1/callbacks/poke/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {token}"},
        json={
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {"name": "reply_to_stratosphere", "arguments": {"local_request_id": r1.local_request_id, "text": "OVERWRITE_ATTEMPT"}},
        },
    )
    assert dup_cb.json()["result"]["isError"] is True
    assert asyncio.run(ad.get_result(agent, r1.local_request_id)).reply == "FIRST_REPLY"

    # R7-004: Token rotation invalidates old token; revoke_callback blocks with 403
    rot = asyncio.run(ad.invoke_native(NativeOperationRequest(agent_id=agent, operation="rotate_callback_token")))
    assert rot.success is True
    old_rejected = cb.post(
        f"/v1/callbacks/poke/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {token}"},
        json={"jsonrpc": "2.0", "id": 4, "method": "ping"},
    )
    assert old_rejected.status_code == 401

    new_token = creds.get(auth.identity.credential_ref)["callback_token"]
    new_ok = cb.post(
        f"/v1/callbacks/poke/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {new_token}"},
        json={"jsonrpc": "2.0", "id": 5, "method": "ping"},
    )
    assert new_ok.status_code == 200

    rev = asyncio.run(ad.invoke_native(NativeOperationRequest(agent_id=agent, operation="revoke_callback")))
    assert rev.success is True
    rev_blocked = cb.post(
        f"/v1/callbacks/poke/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {new_token}"},
        json={"jsonrpc": "2.0", "id": 6, "method": "ping"},
    )
    assert rev_blocked.status_code == 403
    reg.close()


def test_r7_006_007_008_muse_unique_claims_proactive_filter_and_fail_closed_identity(tmp_path, monkeypatch):
    profiles_dir = tmp_path / "muse-profiles"
    state_file = tmp_path / "muse-r7.json"
    state_file.write_text(
        json.dumps({"vm_id": "vm-r7", "fail_status": False, "fail_history": False, "history": []}),
        encoding="utf-8",
    )
    monkeypatch.setenv("STRATOSPHERE_MUSE_PROFILES_DIR", str(profiles_dir))

    fake_cli = _write_exec(
        tmp_path / "fake-muse-r7",
        f"""
import json, sys
from pathlib import Path
sf = Path({str(state_file)!r})
st = json.loads(sf.read_text(encoding="utf-8"))
cmd = sys.argv[1]
if cmd == "status":
    if st.get("fail_status"):
        sys.stderr.write("network timeout\\n")
        sys.exit(1)
    print(json.dumps({{"vm_id": st["vm_id"], "sessions": 1, "unread": 0}}))
elif cmd == "history":
    if st.get("fail_history"):
        sys.stderr.write("history unavailable\\n")
        sys.exit(1)
    print(json.dumps(st["history"]))
elif cmd == "send":
    print(json.dumps({{"sent": True, "stream": 99}}))
""",
    )
    monkeypatch.setenv("STRATOSPHERE_MUSE_CLI", str(fake_cli))

    reg = Registry(db_path=tmp_path / "m.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    ma = MuseAdapter(reg, creds)

    auth = asyncio.run(ma.authenticate(AuthRequest(provider=Provider.META_MUSE, alias="m", credentials={"muse_profile": "primary"})))
    assert auth.verified is True
    agent = asyncio.run(ma.discover_agents(auth.account_id))[0].agent_id

    # R7-008: Fail-closed identity verification when status() fails before send
    st = json.loads(state_file.read_text())
    st["fail_status"] = True
    state_file.write_text(json.dumps(st))
    blocked = asyncio.run(ma.send(SendRequest(agent_id=agent, content="should-not-send")))
    assert blocked.accepted is False
    assert blocked.status == OperationStatus.REJECTED_BEFORE_DISPATCH.value

    # Re-verify after status recovers
    st["fail_status"] = False
    state_file.write_text(json.dumps(st))
    assert asyncio.run(ma.verify_account(auth.account_id)).verified is True

    # R7-007: Baseline history failure fails closed before async send
    st["fail_history"] = True
    state_file.write_text(json.dumps(st))
    no_base = asyncio.run(ma.send(SendRequest(agent_id=agent, content="async-fail", wait=False)))
    assert no_base.accepted is False
    assert no_base.error_code == "baseline_unavailable"

    # R7-006 + R7-007 + STS-R8-001: Proactive/incomplete messages ignored;
    # second overlapping unresolved async send rejected until first resolves
    st["fail_history"] = False
    st["history"] = [{"seq": 5, "role": "assistant", "message_id": "m-old", "text": "old"}]
    state_file.write_text(json.dumps(st))

    op1 = asyncio.run(ma.send(SendRequest(agent_id=agent, content="q1", wait=False)))
    assert op1.accepted is True
    op_overlap = asyncio.run(ma.send(SendRequest(agent_id=agent, content="q2-overlap", wait=False)))
    assert op_overlap.accepted is False
    assert op_overlap.error_code == "conversation_has_unresolved_operation"

    st["history"].extend(
        [
            {"seq": 6, "role": "assistant", "message_id": "m-proactive", "text": "Proactive reminder!", "proactive": True},
            {"seq": 7, "role": "assistant", "message_id": "m-streaming", "text": "partial...", "status": "streaming"},
            {"seq": 8, "role": "assistant", "message_id": "m-reply-1", "text": "REAL_REPLY_1", "status": "completed"},
        ]
    )
    state_file.write_text(json.dumps(st))

    res1 = asyncio.run(ma.get_result(agent, op1.local_request_id))
    assert res1.reply == "REAL_REPLY_1"
    assert res1.native_message_id == "m-reply-1"

    # Once op1 resolves, op2 is admitted and claims m-reply-2 cleanly
    op2 = asyncio.run(ma.send(SendRequest(agent_id=agent, content="q2", wait=False)))
    assert op2.accepted is True
    st["history"].append({"seq": 9, "role": "assistant", "message_id": "m-reply-2", "text": "REAL_REPLY_2", "status": "completed"})
    state_file.write_text(json.dumps(st))
    res2 = asyncio.run(ma.get_result(agent, op2.local_request_id))
    assert res2.reply == "REAL_REPLY_2"
    assert res2.native_message_id == "m-reply-2"
    reg.close()


def test_r7_009_hark_rcs_messaging_transport(tmp_path):
    reg = Registry(db_path=tmp_path / "h.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    messages_store = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/v1/chats/chat-hark-rcs":
            return httpx.Response(200, json={"id": "chat-hark-rcs", "accountID": "beeper-gmsg-1", "network": "Google Messages", "title": "Hark"})
        if request.method == "GET" and request.url.path == "/v1/chats/chat-bad-net":
            return httpx.Response(200, json={"id": "chat-bad-net", "accountID": "beeper-slack-1", "network": "Slack", "title": "Not RCS"})
        if request.method == "POST" and request.url.path == "/v1/chats/chat-hark-rcs/messages":
            body = json.loads(request.read().decode())
            pid = f"pend-{len(messages_store) + 1}"
            messages_store.append({"id": pid, "chatID": "chat-hark-rcs", "accountID": "beeper-gmsg-1", "senderID": "@me:beeper", "isSender": True, "text": body["text"]})
            messages_store.append({"id": "rcs-proactive", "chatID": "chat-hark-rcs", "accountID": "beeper-gmsg-1", "senderID": "@hark:gmsg", "isSender": False, "text": "Alert", "proactive": True})
            messages_store.append(
                {
                    "id": f"rcs-in-{len(messages_store) + 1}",
                    "chatID": "chat-hark-rcs",
                    "accountID": "beeper-gmsg-1",
                    "senderID": "@hark:gmsg",
                    "isSender": False,
                    "replyToMessageID": pid,
                    "text": f"HARK_RCS_REPLY: {body['text']}",
                }
            )
            return httpx.Response(200, json={"chatID": "chat-hark-rcs", "pendingMessageID": pid})
        if request.method == "GET" and request.url.path.startswith("/v1/chats/chat-hark-rcs/messages/"):
            mid = request.url.path.rsplit("/", 1)[-1]
            return httpx.Response(200, json={"id": mid, "status": "SUCCESS"})
        if request.method == "GET" and request.url.path == "/v1/chats/chat-hark-rcs/messages":
            return httpx.Response(200, json={"items": messages_store})
        return httpx.Response(404)

    ad = HarkAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(handler))

    # Non-RCS network (Slack) fails verification for Hark
    bad_net = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.HARK,
                alias="hark-bad",
                credentials={"beeper_token": "tok", "chat_id": "chat-bad-net"},
            )
        )
    )
    assert bad_net.verified is False
    assert bad_net.error_code == "unsupported_beeper_network"

    auth = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.HARK,
                alias="hark-rcs",
                credentials={"beeper_token": "tok", "chat_id": "chat-hark-rcs", "expected_sender_id": "@hark:gmsg"},
            )
        )
    )
    assert auth.success is True and auth.verified is True
    agent = asyncio.run(ad.discover_agents(auth.account_id))[0].agent_id

    rcpt = asyncio.run(ad.send(SendRequest(agent_id=agent, content="book dinner", wait=True, timeout_s=5)))
    assert rcpt.accepted is True
    assert rcpt.status == OperationStatus.RESPONSE_RECEIVED.value
    assert rcpt.reply == "HARK_RCS_REPLY: book dinner"

    ch_ver = asyncio.run(ad.verify_account(auth.account_id, run_challenge=True, challenge_timeout_s=5))
    assert ch_ver.verified is True
    assert ch_ver.verification_status == VerificationState.AGENT_RESPONSE_VERIFIED.value
    reg.close()


def test_r7_010_gemini_spark_connected_app_mcp_transport(tmp_path):
    reg = Registry(db_path=tmp_path / "s.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    ad = GeminiSparkAdapter(reg, creds)

    auth = asyncio.run(ad.authenticate(AuthRequest(provider=Provider.GEMINI_SPARK, alias="spark-main", credentials={})))
    assert auth.success is True
    assert auth.verified is False
    agent = asyncio.run(ad.discover_agents(auth.account_id))[0].agent_id

    # Ordinary send rejected before Spark Custom App connects
    pre = asyncio.run(ad.send(SendRequest(agent_id=agent, content="too early")))
    assert pre.accepted is False
    assert pre.status == OperationStatus.REJECTED_BEFORE_DISPATCH.value

    spark_app = create_spark_mcp_app(reg, creds)
    client = TestClient(spark_app)
    token = creds.get(auth.identity.credential_ref)["callback_token"]

    # Unauthorized call rejected
    assert client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": "Bearer wrong"},
        json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
    ).status_code == 401

    # Spark Custom App reports live status
    hb = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {token}"},
        json={"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "report_spark_status", "arguments": {"spark_session_label": "personal-spark"}}},
    )
    assert hb.status_code == 200
    assert asyncio.run(ad.health(agent)).connected is True

    # Queue instruction -> Spark pulls via poll_stratosphere_tasks -> replies via reply_to_stratosphere
    rcpt = asyncio.run(ad.send(SendRequest(agent_id=agent, content="summarize inbox", idempotency_key="sp-1")))
    assert rcpt.accepted is True
    assert rcpt.status == OperationStatus.QUEUED_BY_BRIDGE.value

    polled = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {token}"},
        json={"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "poll_stratosphere_tasks", "arguments": {"limit": 5}}},
    )
    tasks = json.loads(polled.json()["result"]["content"][0]["text"])["tasks"]
    assert len(tasks) == 1
    assert tasks[0]["local_request_id"] == rcpt.local_request_id
    assert tasks[0]["content"] == "summarize inbox"

    rep = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {token}"},
        json={
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {"name": "reply_to_stratosphere", "arguments": {"local_request_id": rcpt.local_request_id, "text": "3 unread emails."}},
        },
    )
    assert rep.json()["result"].get("isError") is not True

    got = asyncio.run(ad.get_result(agent, rcpt.local_request_id))
    assert got.status == OperationStatus.RESPONSE_RECEIVED.value
    assert got.reply == "3 unread emails."
    reg.close()


def test_r7_011_instinct_messaging_transport(tmp_path):
    reg = Registry(db_path=tmp_path / "i.db")
    creds = CredentialStore(store_dir=tmp_path / "sec")
    msgs = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/v1/chats/chat-instinct-imsg":
            return httpx.Response(200, json={"id": "chat-instinct-imsg", "accountID": "beeper-imsg-1", "network": "iMessage", "title": "Instinct"})
        if request.method == "POST" and request.url.path == "/v1/chats/chat-instinct-imsg/messages":
            body = json.loads(request.read().decode())
            pid = f"imsg-out-{len(msgs) + 1}"
            msgs.append({"id": pid, "chatID": "chat-instinct-imsg", "accountID": "beeper-imsg-1", "senderID": "@me:beeper", "isSender": True, "text": body["text"]})
            msgs.append({"id": f"imsg-in-{len(msgs) + 1}", "chatID": "chat-instinct-imsg", "accountID": "beeper-imsg-1", "senderID": "@instinct:imsg", "isSender": False, "replyToMessageID": pid, "text": f"INSTINCT: {body['text']}"})
            return httpx.Response(200, json={"chatID": "chat-instinct-imsg", "pendingMessageID": pid})
        if request.method == "GET" and request.url.path.startswith("/v1/chats/chat-instinct-imsg/messages/"):
            mid = request.url.path.rsplit("/", 1)[-1]
            return httpx.Response(200, json={"id": mid, "status": "SUCCESS"})
        if request.method == "GET" and request.url.path == "/v1/chats/chat-instinct-imsg/messages":
            return httpx.Response(200, json={"items": msgs})
        return httpx.Response(404)

    ad = InstinctAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(handler))
    auth = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.INSTINCT,
                alias="instinct-imsg",
                credentials={"beeper_token": "tok", "chat_id": "chat-instinct-imsg", "expected_sender_id": "@instinct:imsg"},
            )
        )
    )
    assert auth.success is True and auth.verified is True
    agent = asyncio.run(ad.discover_agents(auth.account_id))[0].agent_id

    rcpt = asyncio.run(ad.send(SendRequest(agent_id=agent, content="check calendar", wait=True, timeout_s=5)))
    assert rcpt.accepted is True
    assert rcpt.reply == "INSTINCT: check calendar"

    hist = asyncio.run(ad.history(HistoryRequest(agent_id=agent, limit=10)))
    assert len(hist.messages) == 2
    reg.close()
