"""Round 8 targeted regression tests (STS-R8-001 through STS-R8-007)."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
from pathlib import Path
import stat
import time
from urllib.parse import parse_qs, urlsplit

from fastapi.testclient import TestClient
import httpx
import pytest

from stratosphere.adapters.gemini_spark import GeminiSparkAdapter, create_spark_mcp_app
from stratosphere.adapters.hark import HarkAdapter
from stratosphere.adapters.meta_muse import MuseAdapter
from stratosphere.adapters.poke import PokeAdapter, create_poke_mcp_callback_app
from stratosphere.credentials import CredentialStore
from stratosphere.models import (
    AuthRequest,
    ConversationRequest,
    HistoryRequest,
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


def test_r8_001_002_muse_durable_admission_restart_missing_id_and_read_identity_drift(tmp_path, monkeypatch):
    profiles_dir = tmp_path / "muse-profiles"
    state_file = tmp_path / "muse-r8.json"
    state_file.write_text(json.dumps({"vm_id": "vm-r8-orig", "history": []}), encoding="utf-8")
    monkeypatch.setenv("STRATOSPHERE_MUSE_PROFILES_DIR", str(profiles_dir))

    fake_cli = _write_exec(
        tmp_path / "fake-muse-r8",
        f"""
import json, sys
from pathlib import Path
st = json.loads(Path({str(state_file)!r}).read_text(encoding="utf-8"))
cmd = sys.argv[1]
if cmd == "status":
    print(json.dumps({{"vm_id": st["vm_id"], "sessions": 1, "unread": 0}}))
elif cmd == "history":
    print(json.dumps(st["history"]))
elif cmd == "threads":
    print(json.dumps([{{"session_id": "th-1", "title": "Main"}}]))
elif cmd == "send":
    print(json.dumps({{"sent": True, "stream": 55}}))
""",
    )
    monkeypatch.setenv("STRATOSPHERE_MUSE_CLI", str(fake_cli))

    db_path = tmp_path / "m8.db"
    sec_dir = tmp_path / "sec8"
    reg = Registry(db_path=db_path)
    creds = CredentialStore(store_dir=sec_dir)
    ma = MuseAdapter(reg, creds)

    auth = asyncio.run(ma.authenticate(AuthRequest(provider=Provider.META_MUSE, alias="m", credentials={"muse_profile": "primary"})))
    assert auth.verified is True
    agent = asyncio.run(ma.discover_agents(auth.account_id))[0].agent_id

    # Submit 1 unresolved async op in main conversation
    op1 = asyncio.run(ma.send(SendRequest(agent_id=agent, content="first", wait=False)))
    assert op1.accepted is True

    # Different conversation_id IS allowed concurrently
    op_other_thread = asyncio.run(ma.send(SendRequest(agent_id=agent, content="other-thread", conversation_id="th-2", wait=False)))
    assert op_other_thread.accepted is True

    # Simulate restart: close & reopen Registry; same-conversation overlapping op STILL rejected!
    reg.close()
    reg = Registry(db_path=db_path)
    ma = MuseAdapter(reg, creds)
    op_dup = asyncio.run(ma.send(SendRequest(agent_id=agent, content="overlap-after-restart", wait=False)))
    assert op_dup.accepted is False
    assert op_dup.error_code == "conversation_has_unresolved_operation"

    # Inbound reply WITHOUT stable message_id MUST NOT be claimed
    st = json.loads(state_file.read_text())
    st["history"] = [{"seq": 10, "role": "assistant", "text": "no-id-reply"}]
    state_file.write_text(json.dumps(st))
    res_no_id = asyncio.run(ma.get_result(agent, op1.local_request_id))
    assert res_no_id.status == OperationStatus.DELIVERY_OBSERVED.value
    assert res_no_id.reply is None

    # STS-R8-002: Identity drift immediately before get_result(), history(), and conversations() fails closed!
    st["vm_id"] = "vm-r8-hijacked"
    st["history"] = [{"seq": 11, "role": "assistant", "message_id": "m-11", "text": "secret-from-other-vm"}]
    state_file.write_text(json.dumps(st))

    res_drift = asyncio.run(ma.get_result(agent, op1.local_request_id))
    assert res_drift.error_code == "identity_drift"
    assert res_drift.reply is None

    with pytest.raises(PermissionError, match="identity_drift"):
        asyncio.run(ma.history(HistoryRequest(agent_id=agent, limit=5)))

    with pytest.raises(PermissionError, match="identity_drift"):
        asyncio.run(ma.conversations(ConversationRequest(agent_id=agent)))

    reg.close()


def test_r8_003_004_poke_early_callback_reconciliation_idempotent_retry_and_user_id(tmp_path):
    reg = Registry(db_path=tmp_path / "p8.db")
    creds = CredentialStore(store_dir=tmp_path / "sec8")
    cb_app = create_poke_mcp_callback_app(reg, creds)
    cb = TestClient(cb_app)
    cb_state = {"account_id": "", "token": "", "mode": "early"}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/api/v1/user/profile":
            return httpx.Response(200, json={"id": "poke-uid-42", "name": "Owner"})
        if request.method == "POST" and request.url.path == "/api/v1/inbound/api-message":
            body = json.loads(request.read().decode())
            # Extract local_request_id from header
            rid = body["message"].split("request_id=")[1].split("]")[0]
            if cb_state["mode"] == "early":
                # Simulate callback arriving WHILE POST is still in pending_dispatch!
                resp = cb.post(
                    f"/v1/callbacks/poke/{cb_state['account_id']}/mcp",
                    headers={"Authorization": f"Bearer {cb_state['token']}", "X-Poke-User-Id": "poke-uid-42"},
                    json={
                        "jsonrpc": "2.0",
                        "id": 10,
                        "method": "tools/call",
                        "params": {"name": "reply_to_stratosphere", "arguments": {"local_request_id": rid, "text": "EARLY_REPLY"}},
                    },
                )
                assert resp.status_code == 200
                assert resp.json()["result"].get("isError") is not True
                return httpx.Response(200, json={"success": True, "id": "pm-early"})
            if cb_state["mode"] == "no_success_flag":
                # Arbitrary id WITHOUT documented success=true -> indeterminate_delivery
                return httpx.Response(200, json={"id": "pm-no-flag"})
            return httpx.Response(200, json={"success": True, "id": "pm-ok"})
        return httpx.Response(404)

    ad = PokeAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(handler))
    auth = asyncio.run(ad.authenticate(AuthRequest(provider=Provider.POKE, alias="p", credentials={"api_key": "k8"})))
    assert auth.verified is True
    agent = asyncio.run(ad.discover_agents(auth.account_id))[0].agent_id
    cb_state["account_id"] = auth.account_id
    cb_state["token"] = creds.get(auth.identity.credential_ref)["callback_token"]

    # STS-R8-003: Early callback during pending_dispatch succeeds AND late HTTP ack does NOT regress status!
    r_early = asyncio.run(ad.send(SendRequest(agent_id=agent, content="fast-reply")))
    assert r_early.accepted is True
    assert r_early.status == OperationStatus.RESPONSE_RECEIVED.value
    assert r_early.reply == "EARLY_REPLY"
    assert reg.get_operation(r_early.local_request_id)["status"] == OperationStatus.RESPONSE_RECEIVED.value

    # Identical retry returns idempotent 200 without isError; conflicting retry returns isError=True
    retry_same = cb.post(
        f"/v1/callbacks/poke/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {cb_state['token']}"},
        json={
            "jsonrpc": "2.0",
            "id": 11,
            "method": "tools/call",
            "params": {"name": "reply_to_stratosphere", "arguments": {"local_request_id": r_early.local_request_id, "text": "EARLY_REPLY"}},
        },
    )
    assert retry_same.json()["result"].get("isError") is not True
    assert "idempotent" in retry_same.json()["result"]["content"][0]["text"].lower()

    retry_conflict = cb.post(
        f"/v1/callbacks/poke/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {cb_state['token']}"},
        json={
            "jsonrpc": "2.0",
            "id": 12,
            "method": "tools/call",
            "params": {"name": "reply_to_stratosphere", "arguments": {"local_request_id": r_early.local_request_id, "text": "CONFLICTING"}},
        },
    )
    assert retry_conflict.json()["result"]["isError"] is True
    assert "conflicting_duplicate_response" in retry_conflict.json()["result"]["content"][0]["text"]

    # STS-R8-004: X-Poke-User-Id mismatch rejected with 403
    bad_uid = cb.post(
        f"/v1/callbacks/poke/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {cb_state['token']}", "X-Poke-User-Id": "wrong-user"},
        json={"jsonrpc": "2.0", "id": 13, "method": "ping"},
    )
    assert bad_uid.status_code == 403

    # STS-R8-004 + STS-R8-003: 2xx without success=true -> indeterminate_delivery, then reconciled by valid callback!
    cb_state["mode"] = "no_success_flag"
    r_indet = asyncio.run(ad.send(SendRequest(agent_id=agent, content="ambiguous")))
    assert r_indet.accepted is False
    assert r_indet.status == OperationStatus.INDETERMINATE_DELIVERY.value

    reconcile = cb.post(
        f"/v1/callbacks/poke/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {cb_state['token']}", "X-Poke-User-Id": "poke-uid-42"},
        json={
            "jsonrpc": "2.0",
            "id": 14,
            "method": "tools/call",
            "params": {"name": "reply_to_stratosphere", "arguments": {"local_request_id": r_indet.local_request_id, "text": "RECONCILED_OK"}},
        },
    )
    assert reconcile.json()["result"].get("isError") is not True
    got = asyncio.run(ad.get_result(agent, r_indet.local_request_id))
    assert got.status == OperationStatus.RESPONSE_RECEIVED.value
    assert got.reply == "RECONCILED_OK"
    reg.close()


def test_r8_005_beeper_sender_verification_and_single_unresolved_admission(tmp_path):
    reg = Registry(db_path=tmp_path / "b8.db")
    creds = CredentialStore(store_dir=tmp_path / "sec8")
    msgs = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/v1/chats/chat-h1":
            return httpx.Response(200, json={"id": "chat-h1", "accountID": "acct-1", "network": "RCS", "title": "Hark"})
        if request.method == "POST" and request.url.path == "/v1/chats/chat-h1/messages":
            return httpx.Response(200, json={"chatID": "chat-h1", "pendingMessageID": "pend-1"})
        if request.method == "GET" and request.url.path == "/v1/chats/chat-h1/messages/pend-1":
            return httpx.Response(200, json={"id": "sent-1", "status": "SUCCESS"})
        if request.method == "GET" and request.url.path == "/v1/chats/chat-h1/messages":
            return httpx.Response(200, json={"items": msgs})
        return httpx.Response(404)

    ad = HarkAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(handler))
    auth = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.HARK,
                alias="h1",
                credentials={"beeper_token": "btok", "chat_id": "chat-h1", "expected_sender_id": "@hark:rcs"},
            )
        )
    )
    assert auth.verified is True
    agent = asyncio.run(ad.discover_agents(auth.account_id))[0].agent_id

    op1 = asyncio.run(ad.send(SendRequest(agent_id=agent, content="q1", wait=False)))
    assert op1.accepted is True
    assert op1.status == OperationStatus.QUEUED_BY_BRIDGE.value

    # Overlapping unresolved op in same chat rejected
    op2 = asyncio.run(ad.send(SendRequest(agent_id=agent, content="q2", wait=False)))
    assert op2.accepted is False
    assert op2.error_code == "conversation_has_unresolved_operation"

    # Wrong sender AND missing id ignored; only verified sender with stable id is claimed
    msgs.extend(
        [
            {"id": "wrong-sender-1", "chatID": "chat-h1", "accountID": "acct-1", "senderID": "@impostor:rcs", "isSender": False, "text": "spoof"},
            {"chatID": "chat-h1", "accountID": "acct-1", "senderID": "@hark:rcs", "isSender": False, "text": "no-id"},
            {"id": "real-hark-1", "chatID": "chat-h1", "accountID": "acct-1", "senderID": "@hark:rcs", "isSender": False, "text": "GENUINE_HARK"},
        ]
    )
    got = asyncio.run(ad.get_result(agent, op1.local_request_id))
    assert got.status == OperationStatus.RESPONSE_RECEIVED.value
    assert got.reply == "GENUINE_HARK"
    assert got.native_message_id == "real-hark-1"
    reg.close()


def test_r8_006_007_spark_oauth21_pkce_dcr_and_recoverable_polling(tmp_path):
    reg = Registry(db_path=tmp_path / "sp8.db")
    creds = CredentialStore(store_dir=tmp_path / "sec8")
    ad = GeminiSparkAdapter(reg, creds)

    auth = asyncio.run(ad.authenticate(AuthRequest(provider=Provider.GEMINI_SPARK, alias="spark-oauth", credentials={})))
    assert auth.success is True
    agent = asyncio.run(ad.discover_agents(auth.account_id))[0].agent_id
    approval_code = creds.get(auth.identity.credential_ref)["oauth_approval_code"]

    app = create_spark_mcp_app(reg, creds, public_base_url="https://spark.example")
    client = TestClient(app)

    # 1. RFC 9728 & RFC 8414 discovery
    pr = client.get("/.well-known/oauth-protected-resource")
    assert pr.status_code == 200
    assert pr.json()["authorization_servers"] == ["https://spark.example"]

    as_meta = client.get("/.well-known/oauth-authorization-server")
    assert as_meta.status_code == 200
    assert "S256" in as_meta.json()["code_challenge_methods_supported"]

    # Unauthenticated MCP call returns 401 with WWW-Authenticate resource_metadata
    unauth = client.post(f"/v1/callbacks/spark/{auth.account_id}/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "ping"})
    assert unauth.status_code == 401
    assert "resource_metadata=" in unauth.headers.get("www-authenticate", "")

    # 2. RFC 7591 Dynamic Client Registration
    dcr = client.post(
        "/v1/oauth/spark/register",
        json={"client_name": "Gemini Spark", "redirect_uris": ["https://gemini.google.com/oauth/cb"]},
    )
    assert dcr.status_code == 201
    client_id = dcr.json()["client_id"]

    # 3. RFC 7636 PKCE S256 Authorization Code flow via standard browser consent page
    import re as _re

    verifier = "pkce-verifier-0123456789abcdef0123456789abcdef"
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    resource_url = f"https://spark.example/v1/callbacks/spark/{auth.account_id}/mcp"

    def _browser_authorize(state_val: str) -> str:
        cur_approval = creds.get(auth.identity.credential_ref)["oauth_approval_code"]
        page = client.get(
            "/v1/oauth/spark/authorize",
            params={
                "client_id": client_id,
                "redirect_uri": "https://gemini.google.com/oauth/cb",
                "response_type": "code",
                "code_challenge": challenge,
                "code_challenge_method": "S256",
                "state": state_val,
                "resource": resource_url,
            },
        )
        assert page.status_code == 200
        m = _re.search(r'name="consent_nonce"\s+value="([^"]+)"', page.text)
        assert m is not None
        sub = client.post(
            "/v1/oauth/spark/authorize",
            data={
                "consent_nonce": m.group(1),
                "account_id": auth.account_id,
                "approval_code": cur_approval,
                "decision": "approve",
            },
            follow_redirects=False,
        )
        assert sub.status_code == 302
        return parse_qs(urlsplit(sub.headers["location"]).query)["code"][0]

    code = _browser_authorize("st-1")

    # Wrong PKCE verifier rejected (and code consumed!)
    bad_tok = client.post(
        "/v1/oauth/spark/token",
        data={
            "grant_type": "authorization_code",
            "code": code,
            "client_id": client_id,
            "redirect_uri": "https://gemini.google.com/oauth/cb",
            "code_verifier": "wrong-verifier",
            "resource": resource_url,
        },
    )
    assert bad_tok.status_code == 400

    # Mint fresh code (approval code rotated automatically after single-use consent) and exchange
    code2 = _browser_authorize("st-2")
    tok = client.post(
        "/v1/oauth/spark/token",
        data={
            "grant_type": "authorization_code",
            "code": code2,
            "client_id": client_id,
            "redirect_uri": "https://gemini.google.com/oauth/cb",
            "code_verifier": verifier,
            "resource": resource_url,
        },
    )
    assert tok.status_code == 200
    access_token = tok.json()["access_token"]
    refresh_token = tok.json()["refresh_token"]

    # 4. Authenticated MCP call via OAuth 2.1 access token
    hb = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {access_token}"},
        json={"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "report_spark_status", "arguments": {"spark_session_label": "oauth-spark"}}},
    )
    assert hb.status_code == 200
    assert asyncio.run(ad.health(agent)).connected is True

    # 5. STS-R8-007: Recoverable transactional polling + prompt_payload separation
    rcpt = asyncio.run(ad.send(SendRequest(agent_id=agent, content="check schedule")))
    op = reg.get_operation(rcpt.local_request_id)
    assert op["prompt_payload"] == "check schedule"
    assert op["bridge_event_id"] is None  # Prompt NOT stuffed in bridge_event_id!

    # Poller 1 claims with short lease (0.15s) and simulates lost response (no ack)
    p1 = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {access_token}"},
        json={"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "poll_stratosphere_tasks", "arguments": {"limit": 5, "lease_seconds": 0.15}}},
    )
    tasks1 = json.loads(p1.json()["result"]["content"][0]["text"])["tasks"]
    assert len(tasks1) == 1 and tasks1[0]["content"] == "check schedule"

    # Immediate second poll sees 0 tasks (no duplicate delivery during active lease!)
    p2 = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {access_token}"},
        json={"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "poll_stratosphere_tasks", "arguments": {"limit": 5}}},
    )
    assert json.loads(p2.json()["result"]["content"][0]["text"])["tasks"] == []

    # After lease expires without ack, task is recoverable by next poller!
    time.sleep(0.2)
    p3 = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {access_token}"},
        json={"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {"name": "poll_stratosphere_tasks", "arguments": {"limit": 5, "lease_seconds": 0.15}}},
    )
    tasks3 = json.loads(p3.json()["result"]["content"][0]["text"])["tasks"]
    assert len(tasks3) == 1
    lease_tok = tasks3[0]["lease_token"]

    # Acknowledge task -> will NOT be redelivered even after lease window!
    ack = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {access_token}"},
        json={"jsonrpc": "2.0", "id": 6, "method": "tools/call", "params": {"name": "ack_stratosphere_task", "arguments": {"local_request_id": rcpt.local_request_id, "lease_token": lease_tok}}},
    )
    assert ack.json()["result"].get("isError") is not True
    time.sleep(0.2)
    p4 = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {access_token}"},
        json={"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {"name": "poll_stratosphere_tasks", "arguments": {"limit": 5}}},
    )
    assert json.loads(p4.json()["result"]["content"][0]["text"])["tasks"] == []

    # 6. Refresh token rotation & revocation
    ref = client.post("/v1/oauth/spark/token", data={"grant_type": "refresh_token", "refresh_token": refresh_token, "client_id": client_id})
    assert ref.status_code == 200
    new_at = ref.json()["access_token"]
    assert client.post("/v1/oauth/spark/revoke", data={"token": new_at}).status_code == 200
    rev_check = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {new_at}"},
        json={"jsonrpc": "2.0", "id": 8, "method": "ping"},
    )
    assert rev_check.status_code == 401
    reg.close()
