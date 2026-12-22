import asyncio
import base64
import hashlib
import json
import multiprocessing
import re
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from stratosphere.adapters.gemini_spark import GeminiSparkAdapter, create_spark_mcp_app
from stratosphere.adapters.hark import HarkAdapter
from stratosphere.cli.main import app as cli_app
from stratosphere.client import StratosphereClient
from stratosphere.credentials import CredentialStore
from stratosphere.mcp import server as mcp_server
from stratosphere.models import AuthRequest, HistoryRequest, NativeOperationRequest, OperationStatus, Provider, SendRequest
from stratosphere.registry import Registry
from stratosphere import service as service_mod


def _mp_exchange_code_worker(args):
    db_path_str, cred_dir_str, public_base_url, code, client_id, redirect_uri, verifier, resource_url, start_at = args
    while time.monotonic() < start_at:
        time.sleep(0.002)
    reg = Registry(db_path=Path(db_path_str))
    creds = CredentialStore(store_dir=Path(cred_dir_str))
    try:
        app = create_spark_mcp_app(reg, creds, public_base_url=public_base_url)
        client = TestClient(app)
        resp = client.post(
            "/v1/oauth/spark/token",
            data={
                "grant_type": "authorization_code",
                "code": code,
                "client_id": client_id,
                "redirect_uri": redirect_uri,
                "code_verifier": verifier,
                "resource": resource_url,
            },
        )
        return resp.status_code, resp.json()
    finally:
        reg.close()


def _mp_rotate_refresh_worker(args):
    db_path_str, cred_dir_str, public_base_url, refresh_token, client_id, resource_url, start_at = args
    while time.monotonic() < start_at:
        time.sleep(0.002)
    reg = Registry(db_path=Path(db_path_str))
    creds = CredentialStore(store_dir=Path(cred_dir_str))
    try:
        app = create_spark_mcp_app(reg, creds, public_base_url=public_base_url)
        client = TestClient(app)
        resp = client.post(
            "/v1/oauth/spark/token",
            data={
                "grant_type": "refresh_token",
                "refresh_token": refresh_token,
                "client_id": client_id,
                "resource": resource_url,
            },
        )
        return resp.status_code, resp.json()
    finally:
        reg.close()


def _extract_nonce(html_body: str) -> str:
    m = re.search(r'name="consent_nonce"\s+value="([^"]+)"', html_body)
    assert m is not None, f"consent_nonce not found in HTML: {html_body[:300]}"
    return m.group(1)


def test_r9_001_003_spark_browser_consent_resource_binding_and_approval_rotation(tmp_path):
    reg = Registry(db_path=tmp_path / "sp9.db")
    creds = CredentialStore(store_dir=tmp_path / "sec9")
    ad = GeminiSparkAdapter(reg, creds)

    auth1 = asyncio.run(ad.authenticate(AuthRequest(provider=Provider.GEMINI_SPARK, alias="spark-1", credentials={})))
    auth2 = asyncio.run(ad.authenticate(AuthRequest(provider=Provider.GEMINI_SPARK, alias="spark-2", credentials={})))
    assert auth1.success and auth2.success

    app = create_spark_mcp_app(reg, creds, public_base_url="https://canonical.stratosphere.test")
    client = TestClient(app)

    # STS-R9-003: Untrusted Host header must NOT poison OAuth metadata discovery
    pr = client.get("/.well-known/oauth-protected-resource", headers={"Host": "evil.attacker.invalid"})
    assert pr.status_code == 200
    assert pr.json()["authorization_servers"] == ["https://canonical.stratosphere.test"]
    as_meta = client.get("/.well-known/oauth-authorization-server", headers={"Host": "evil.attacker.invalid"})
    assert as_meta.status_code == 200
    assert as_meta.json()["issuer"] == "https://canonical.stratosphere.test"

    redirect_with_query = "https://gemini.google.com/oauth/cb?existing=1&foo=bar"
    dcr = client.post(
        "/v1/oauth/spark/register",
        json={"client_name": "Gemini Spark", "redirect_uris": [redirect_with_query]},
    )
    assert dcr.status_code == 201
    client_id = dcr.json()["client_id"]

    verifier = "pkce-verifier-round9-0123456789abcdef0123456789"
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    resource1 = f"https://canonical.stratosphere.test/v1/callbacks/spark/{auth1.account_id}/mcp"
    resource2 = f"https://canonical.stratosphere.test/v1/callbacks/spark/{auth2.account_id}/mcp"

    # STS-R9-003: Wrong resource host at authorize is rejected
    bad_res = client.get(
        "/v1/oauth/spark/authorize",
        params={
            "client_id": client_id,
            "redirect_uri": redirect_with_query,
            "response_type": "code",
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "state": "st-bad",
            "resource": "https://other.invalid/mcp",
        },
    )
    assert bad_res.status_code == 400

    # STS-R9-001: Standard GET /authorize renders browser HTML consent page (no custom account_id/approval_code params)
    page_deny = client.get(
        "/v1/oauth/spark/authorize",
        params={
            "client_id": client_id,
            "redirect_uri": redirect_with_query,
            "response_type": "code",
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "state": "st-deny",
            "resource": resource1,
        },
    )
    assert page_deny.status_code == 200
    assert "text/html" in page_deny.headers.get("content-type", "")
    nonce_deny = _extract_nonce(page_deny.text)

    # Explicit denial redirects and preserves existing redirect_uri query params
    denied = client.post(
        "/v1/oauth/spark/authorize",
        data={"consent_nonce": nonce_deny, "decision": "deny"},
        follow_redirects=False,
    )
    assert denied.status_code == 302
    loc_deny = urlsplit(denied.headers["location"])
    qs_deny = parse_qs(loc_deny.query)
    assert qs_deny["existing"] == ["1"]
    assert qs_deny["foo"] == ["bar"]
    assert qs_deny["error"] == ["access_denied"]
    assert qs_deny["state"] == ["st-deny"]

    # Reusing consumed consent_nonce fails
    reuse_nonce = client.post(
        "/v1/oauth/spark/authorize",
        data={
            "consent_nonce": nonce_deny,
            "account_id": auth1.account_id,
            "approval_code": creds.get(auth1.identity.credential_ref)["oauth_approval_code"],
            "decision": "approve",
        },
        follow_redirects=False,
    )
    assert reuse_nonce.status_code == 400

    # Fresh consent page + approve
    old_approval_code = creds.get(auth1.identity.credential_ref)["oauth_approval_code"]
    page_ok = client.get(
        "/v1/oauth/spark/authorize",
        params={
            "client_id": client_id,
            "redirect_uri": redirect_with_query,
            "response_type": "code",
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "state": "st-ok",
            "resource": resource1,
        },
    )
    assert page_ok.status_code == 200
    nonce_ok = _extract_nonce(page_ok.text)
    approved = client.post(
        "/v1/oauth/spark/authorize",
        data={
            "consent_nonce": nonce_ok,
            "account_id": auth1.account_id,
            "approval_code": old_approval_code,
            "decision": "approve",
        },
        follow_redirects=False,
    )
    assert approved.status_code == 302
    qs_ok = parse_qs(urlsplit(approved.headers["location"]).query)
    assert qs_ok["existing"] == ["1"]
    assert qs_ok["foo"] == ["bar"]
    assert qs_ok["state"] == ["st-ok"]
    code = qs_ok["code"][0]

    # STS-R9-003: Approval code was rotated after single-use consent; old code must fail!
    new_approval_code = creds.get(auth1.identity.credential_ref)["oauth_approval_code"]
    assert new_approval_code != old_approval_code
    page_reuse = client.get(
        "/v1/oauth/spark/authorize",
        params={
            "client_id": client_id,
            "redirect_uri": redirect_with_query,
            "response_type": "code",
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "state": "st-old",
            "resource": resource1,
        },
    )
    reuse_approval = client.post(
        "/v1/oauth/spark/authorize",
        data={
            "consent_nonce": _extract_nonce(page_reuse.text),
            "account_id": auth1.account_id,
            "approval_code": old_approval_code,
            "decision": "approve",
        },
        follow_redirects=False,
    )
    assert reuse_approval.status_code == 403

    # STS-R9-003: Resource mismatch at token exchange rejected (invalid_target)
    bad_target_tok = client.post(
        "/v1/oauth/spark/token",
        data={
            "grant_type": "authorization_code",
            "code": code,
            "client_id": client_id,
            "redirect_uri": redirect_with_query,
            "code_verifier": verifier,
            "resource": resource2,
        },
    )
    assert bad_target_tok.status_code == 400
    assert bad_target_tok.json()["error"] == "invalid_target"

    # Mint another code with the rotated approval code and exchange with matching resource1
    page_ok2 = client.get(
        "/v1/oauth/spark/authorize",
        params={
            "client_id": client_id,
            "redirect_uri": redirect_with_query,
            "response_type": "code",
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "state": "st-ok2",
            "resource": resource1,
        },
    )
    approved2 = client.post(
        "/v1/oauth/spark/authorize",
        data={
            "consent_nonce": _extract_nonce(page_ok2.text),
            "account_id": auth1.account_id,
            "approval_code": new_approval_code,
            "decision": "approve",
        },
        follow_redirects=False,
    )
    code2 = parse_qs(urlsplit(approved2.headers["location"]).query)["code"][0]
    tok = client.post(
        "/v1/oauth/spark/token",
        data={
            "grant_type": "authorization_code",
            "code": code2,
            "client_id": client_id,
            "redirect_uri": redirect_with_query,
            "code_verifier": verifier,
            "resource": resource1,
        },
    )
    assert tok.status_code == 200
    access_token = tok.json()["access_token"]

    # Token works on resource1 (auth1) but is rejected on resource2 (auth2)!
    ok_mcp = client.post(
        f"/v1/callbacks/spark/{auth1.account_id}/mcp",
        headers={"Authorization": f"Bearer {access_token}"},
        json={"jsonrpc": "2.0", "id": 1, "method": "ping"},
    )
    assert ok_mcp.status_code == 200
    wrong_acct_mcp = client.post(
        f"/v1/callbacks/spark/{auth2.account_id}/mcp",
        headers={"Authorization": f"Bearer {access_token}"},
        json={"jsonrpc": "2.0", "id": 2, "method": "ping"},
    )
    assert wrong_acct_mcp.status_code == 401
    reg.close()


def test_r9_002_spark_oauth_cross_process_atomic_code_and_refresh_and_delete(tmp_path):
    db_path = tmp_path / "mp_oauth.db"
    cred_dir = tmp_path / "mp_sec"
    pub_url = "https://mp.stratosphere.test"

    reg = Registry(db_path=db_path)
    creds = CredentialStore(store_dir=cred_dir)
    ad = GeminiSparkAdapter(reg, creds)
    auth = asyncio.run(ad.authenticate(AuthRequest(provider=Provider.GEMINI_SPARK, alias="spark-mp", credentials={})))

    app = create_spark_mcp_app(reg, creds, public_base_url=pub_url)
    client = TestClient(app)

    redirect_uri = "https://gemini.google.com/oauth/cb"
    dcr = client.post("/v1/oauth/spark/register", json={"client_name": "MP Spark", "redirect_uris": [redirect_uri]})
    client_id = dcr.json()["client_id"]
    verifier = "mp-pkce-verifier-0123456789abcdef0123456789abcdef"
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    resource_url = f"{pub_url}/v1/callbacks/spark/{auth.account_id}/mcp"

    page = client.get(
        "/v1/oauth/spark/authorize",
        params={
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "response_type": "code",
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "state": "mp-1",
            "resource": resource_url,
        },
    )
    approved = client.post(
        "/v1/oauth/spark/authorize",
        data={
            "consent_nonce": _extract_nonce(page.text),
            "account_id": auth.account_id,
            "approval_code": creds.get(auth.identity.credential_ref)["oauth_approval_code"],
            "decision": "approve",
        },
        follow_redirects=False,
    )
    code = parse_qs(urlsplit(approved.headers["location"]).query)["code"][0]

    # Genuine cross-process simultaneous authorization code exchange: strictly 1 succeeds, 3 fail!
    ctx = multiprocessing.get_context("spawn")
    start_at = time.monotonic() + 0.25
    with ProcessPoolExecutor(max_workers=4, mp_context=ctx) as pool:
        code_results = list(
            pool.map(
                _mp_exchange_code_worker,
                [(str(db_path), str(cred_dir), pub_url, code, client_id, redirect_uri, verifier, resource_url, start_at)] * 4,
            )
        )
    ok_codes = [body for status, body in code_results if status == 200]
    fail_codes = [body for status, body in code_results if status == 400]
    assert len(ok_codes) == 1, f"Expected exactly 1 code exchange success, got {code_results}"
    assert len(fail_codes) == 3

    refresh_token = ok_codes[0]["refresh_token"]

    # Genuine cross-process simultaneous refresh-token rotation: strictly 1 succeeds, 3 fail!
    start_at2 = time.monotonic() + 0.25
    with ProcessPoolExecutor(max_workers=4, mp_context=ctx) as pool:
        ref_results = list(
            pool.map(
                _mp_rotate_refresh_worker,
                [(str(db_path), str(cred_dir), pub_url, refresh_token, client_id, resource_url, start_at2)] * 4,
            )
        )
    ok_refs = [body for status, body in ref_results if status == 200]
    fail_refs = [body for status, body in ref_results if status == 400]
    assert len(ok_refs) == 1, f"Expected exactly 1 refresh rotation success, got {ref_results}"
    assert len(fail_refs) == 3

    rotated_access_token = ok_refs[0]["access_token"]
    assert (
        client.post(
            f"/v1/callbacks/spark/{auth.account_id}/mcp",
            headers={"Authorization": f"Bearer {rotated_access_token}"},
            json={"jsonrpc": "2.0", "id": 1, "method": "ping"},
        ).status_code
        == 200
    )

    # Account deletion invalidates all OAuth tokens immediately
    reg.delete_account(auth.account_id)
    assert reg.get_active_oauth_access_token(rotated_access_token, time.time()) is None
    assert (
        client.post(
            f"/v1/callbacks/spark/{auth.account_id}/mcp",
            headers={"Authorization": f"Bearer {rotated_access_token}"},
            json={"jsonrpc": "2.0", "id": 2, "method": "ping"},
        ).status_code
        in (401, 404)
    )
    reg.close()


def test_r9_004_beeper_documented_status_field_semantics(tmp_path):
    reg = Registry(db_path=tmp_path / "b9_status.db")
    creds = CredentialStore(store_dir=tmp_path / "sec9_status")
    state = {"msg_status_payload": {"id": "pend-1", "status": "PENDING"}, "send_count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/v1/chats/chat-s1":
            return httpx.Response(200, json={"id": "chat-s1", "accountID": "acct-1", "network": "RCS", "title": "Hark"})
        if request.method == "POST" and request.url.path == "/v1/chats/chat-s1/messages":
            state["send_count"] += 1
            return httpx.Response(200, json={"chatID": "chat-s1", "pendingMessageID": f"pend-{state['send_count']}"})
        if request.method == "GET" and request.url.path.startswith("/v1/chats/chat-s1/messages/pend-"):
            return httpx.Response(200, json=state["msg_status_payload"])
        if request.method == "GET" and request.url.path == "/v1/chats/chat-s1/messages":
            return httpx.Response(200, json={"items": []})
        return httpx.Response(404)

    ad = HarkAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(handler))
    auth = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.HARK,
                alias="h-status",
                credentials={"beeper_token": "btok", "chat_id": "chat-s1", "expected_sender_id": "@hark:rcs"},
            )
        )
    )
    agent = asyncio.run(ad.discover_agents(auth.account_id))[0].agent_id

    op = asyncio.run(ad.send(SendRequest(agent_id=agent, content="hi", wait=False)))
    assert op.status == OperationStatus.QUEUED_BY_BRIDGE.value

    # 1. status="PENDING" stays queued_by_bridge
    r1 = asyncio.run(ad.get_result(agent, op.local_request_id))
    assert r1.status == OperationStatus.QUEUED_BY_BRIDGE.value

    # 2. Absent status (even if isSent=True!) must NOT promote to delivery_observed
    state["msg_status_payload"] = {"id": "pend-1", "isSent": True}
    r2 = asyncio.run(ad.get_result(agent, op.local_request_id))
    assert r2.status == OperationStatus.QUEUED_BY_BRIDGE.value

    # 3. status="FAIL_RETRIABLE" stays queued_by_bridge with beeper_fail_retriable
    state["msg_status_payload"] = {"id": "pend-1", "status": "FAIL_RETRIABLE"}
    r3 = asyncio.run(ad.get_result(agent, op.local_request_id))
    assert r3.status == OperationStatus.QUEUED_BY_BRIDGE.value
    assert r3.delivery_status == "beeper_fail_retriable"

    # 4. status="SUCCESS" promotes to delivery_observed and persists resolved_outbound_id
    state["msg_status_payload"] = {"id": "final-out-99", "status": "SUCCESS"}
    r4 = asyncio.run(ad.get_result(agent, op.local_request_id))
    assert r4.status == OperationStatus.DELIVERY_OBSERVED.value
    op_row = reg.get_operation(op.local_request_id)
    assert op_row["bridge_request_id"] == "pend-1"
    meta = json.loads(op_row["bridge_event_id"])
    assert meta["resolved_outbound_id"] == "final-out-99"

    # 5. status="FAIL_PERMANENT" transitions to definitively_failed
    reg.abandon_operation_local(op.local_request_id)
    op2 = asyncio.run(ad.send(SendRequest(agent_id=agent, content="fail me", wait=False)))
    state["msg_status_payload"] = {"id": "pend-2", "status": "FAIL_PERMANENT"}
    r5 = asyncio.run(ad.get_result(agent, op2.local_request_id))
    assert r5.status == OperationStatus.DEFINITIVELY_FAILED.value
    assert r5.error_code == "beeper_send_failed_permanent"
    reg.close()


def test_r9_005_beeper_indeterminate_replay_baseline_correlation_and_read_verify(tmp_path):
    reg = Registry(db_path=tmp_path / "b9_corr.db")
    creds = CredentialStore(store_dir=tmp_path / "sec9_corr")
    state = {"fail_post": True, "post_calls": 0, "chat_network": "RCS", "msgs": []}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/v1/chats/chat-c1":
            return httpx.Response(200, json={"id": "chat-c1", "accountID": "acct-1", "network": state["chat_network"], "title": "Hark"})
        if request.method == "POST" and request.url.path == "/v1/chats/chat-c1/messages":
            state["post_calls"] += 1
            if state["fail_post"]:
                raise httpx.ConnectTimeout("simulated timeout after send")
            return httpx.Response(200, json={"chatID": "chat-c1", "pendingMessageID": f"pend-{state['post_calls']}"})
        if request.method == "GET" and request.url.path.startswith("/v1/chats/chat-c1/messages/pend-"):
            return httpx.Response(200, json={"id": "final-out-2", "status": "SUCCESS"})
        if request.method == "GET" and request.url.path == "/v1/chats/chat-c1/messages":
            return httpx.Response(200, json={"items": state["msgs"]})
        return httpx.Response(404)

    ad = HarkAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(handler))
    auth = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.HARK,
                alias="h-corr",
                credentials={"beeper_token": "btok", "chat_id": "chat-c1", "expected_sender_id": "@hark:rcs"},
            )
        )
    )
    agent = asyncio.run(ad.discover_agents(auth.account_id))[0].agent_id

    # 1. Sequential inference without replyToMessageID on a clean chat -> correlation_strength="inferred_sequential"
    state["fail_post"] = False
    op_seq = asyncio.run(ad.send(SendRequest(agent_id=agent, content="q-seq", wait=False)))
    state["msgs"].append(
        {
            "id": "reply-seq-1",
            "chatID": "chat-c1",
            "accountID": "acct-1",
            "senderID": "@hark:rcs",
            "isSender": False,
            "text": "MATCHED_SEQ",
        }
    )
    res_seq = asyncio.run(ad.get_result(agent, op_seq.local_request_id))
    assert res_seq.status == OperationStatus.RESPONSE_RECEIVED.value
    assert res_seq.correlation_strength == "inferred_sequential"

    # 2. Transport error -> indeterminate_delivery; replay with same idempotency_key must NOT re-POST!
    state["fail_post"] = True
    pre_calls = state["post_calls"]
    indet1 = asyncio.run(ad.send(SendRequest(agent_id=agent, content="once only", idempotency_key="idem-1", wait=False)))
    assert indet1.accepted is False
    assert indet1.status == OperationStatus.INDETERMINATE_DELIVERY.value
    assert state["post_calls"] == pre_calls + 1

    indet2 = asyncio.run(ad.send(SendRequest(agent_id=agent, content="once only", idempotency_key="idem-1", wait=False)))
    assert indet2.accepted is False
    assert indet2.status == OperationStatus.INDETERMINATE_DELIVERY.value
    assert state["post_calls"] == pre_calls + 1  # NO automatic duplicate send!

    # Abandon indeterminate op to proceed cleanly
    reg.abandon_operation_local(indet1.local_request_id)
    state["fail_post"] = False

    # 3. Native reply reference still resolves cleanly even after prior abandonment -> correlation_strength="native_reply_ref"
    op_ref = asyncio.run(ad.send(SendRequest(agent_id=agent, content="q-ref", wait=False)))
    state["msgs"].append(
        {
            "id": "reply-native-1",
            "chatID": "chat-c1",
            "accountID": "acct-1",
            "senderID": "@hark:rcs",
            "isSender": False,
            "replyToMessageID": "final-out-2",
            "text": "MATCHED_NATIVE",
        }
    )
    res_ref = asyncio.run(ad.get_result(agent, op_ref.local_request_id))
    assert res_ref.status == OperationStatus.RESPONSE_RECEIVED.value
    assert res_ref.correlation_strength == "native_reply_ref"

    # 4. Malformed persisted baseline fails closed
    op_bad = asyncio.run(ad.send(SendRequest(agent_id=agent, content="q-bad", wait=False)))
    reg._conn.execute("UPDATE operations SET bridge_event_id = ? WHERE local_request_id = ?", ("{not-valid-json", op_bad.local_request_id))
    reg._conn.commit()
    res_bad = asyncio.run(ad.get_result(agent, op_bad.local_request_id))
    assert res_bad.error_code == "malformed_baseline"

    # 5. Read-side chat identity drift fails closed on get_result() and history()
    state["chat_network"] = "Slack"
    res_drift = asyncio.run(ad.get_result(agent, op_bad.local_request_id))
    assert res_drift.error_code == "unsupported_beeper_network"
    with pytest.raises(PermissionError, match="unsupported_beeper_network"):
        asyncio.run(ad.history(HistoryRequest(agent_id=agent, limit=5)))
    reg.close()


def test_r9_006_spark_lease_expiry_delivery_provenance_and_authorized_retry(tmp_path):
    reg = Registry(db_path=tmp_path / "sp9_lease.db")
    creds = CredentialStore(store_dir=tmp_path / "sec9_lease")
    ad = GeminiSparkAdapter(reg, creds)

    auth = asyncio.run(ad.authenticate(AuthRequest(provider=Provider.GEMINI_SPARK, alias="spark-lease", credentials={})))
    agent = asyncio.run(ad.discover_agents(auth.account_id))[0].agent_id
    cb_token = creds.get(auth.identity.credential_ref)["callback_token"]
    app = create_spark_mcp_app(reg, creds)
    client = TestClient(app)

    # Report live status so sends are allowed
    assert (
        client.post(
            f"/v1/callbacks/spark/{auth.account_id}/mcp",
            headers={"Authorization": f"Bearer {cb_token}"},
            json={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "report_spark_status", "arguments": {}}},
        ).status_code
        == 200
    )

    rcpt = asyncio.run(ad.send(SendRequest(agent_id=agent, content="do task")))
    assert rcpt.status == OperationStatus.QUEUED_BY_BRIDGE.value

    # 1. Replying BEFORE polling (QUEUED_BY_BRIDGE) rejected due to missing delivery provenance
    early_rep = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {cb_token}"},
        json={
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {"name": "reply_to_stratosphere", "arguments": {"local_request_id": rcpt.local_request_id, "text": "spoofed"}},
        },
    )
    assert early_rep.json()["result"]["isError"] is True
    assert "task_not_delivered" in early_rep.json()["result"]["content"][0]["text"]

    # 2. Poll with short lease, let it expire, then ack -> rejected!
    p1 = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {cb_token}"},
        json={"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "poll_stratosphere_tasks", "arguments": {"lease_seconds": 0.1}}},
    )
    lease1 = json.loads(p1.json()["result"]["content"][0]["text"])["tasks"][0]["lease_token"]
    time.sleep(0.15)
    expired_ack = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {cb_token}"},
        json={
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {"name": "ack_stratosphere_task", "arguments": {"local_request_id": rcpt.local_request_id, "lease_token": lease1}},
        },
    )
    assert expired_ack.json()["result"]["isError"] is True
    assert "invalid_or_expired_lease" in expired_ack.json()["result"]["content"][0]["text"]

    # 3. Re-poll with valid lease and ack
    p2 = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {cb_token}"},
        json={"jsonrpc": "2.0", "id": 5, "method": "tools/call", "params": {"name": "poll_stratosphere_tasks", "arguments": {"lease_seconds": 10.0}}},
    )
    lease2 = json.loads(p2.json()["result"]["content"][0]["text"])["tasks"][0]["lease_token"]
    valid_ack = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {cb_token}"},
        json={
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {"name": "ack_stratosphere_task", "arguments": {"local_request_id": rcpt.local_request_id, "lease_token": lease2}},
        },
    )
    assert valid_ack.json()["result"].get("isError") is not True

    # 4. Operator inspects acknowledged unresolved tasks and explicitly authorizes retry
    ack_list = asyncio.run(ad.invoke_native(NativeOperationRequest(agent_id=agent, operation="list_acknowledged_unresolved")))
    assert ack_list.success is True
    assert len(ack_list.data["tasks"]) == 1
    assert ack_list.data["tasks"][0]["local_request_id"] == rcpt.local_request_id

    retry_res = asyncio.run(
        ad.invoke_native(NativeOperationRequest(agent_id=agent, operation="authorize_retry", params={"local_request_id": rcpt.local_request_id}))
    )
    assert retry_res.success is True
    assert retry_res.data["requeued"] is True

    # Re-polled and completed (passing current delivery attempt_id per STS-R10-003)
    p3 = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {cb_token}"},
        json={"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {"name": "poll_stratosphere_tasks", "arguments": {"lease_seconds": 10.0}}},
    )
    tasks3 = json.loads(p3.json()["result"]["content"][0]["text"])["tasks"]
    assert len(tasks3) == 1
    rep_ok = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {cb_token}"},
        json={
            "jsonrpc": "2.0",
            "id": 8,
            "method": "tools/call",
            "params": {
                "name": "reply_to_stratosphere",
                "arguments": {"local_request_id": rcpt.local_request_id, "text": "DONE_AFTER_RETRY", "attempt_id": tasks3[0]["attempt_id"]},
            },
        },
    )
    assert rep_ok.json()["result"].get("isError") is not True
    assert asyncio.run(ad.get_result(agent, rcpt.local_request_id)).reply == "DONE_AFTER_RETRY"
    reg.close()


def test_r9_007_unresolved_recovery_across_http_sdk_cli_and_mcp(tmp_path, monkeypatch):
    reg = Registry(db_path=tmp_path / "r9_rec.db")
    creds = CredentialStore(store_dir=tmp_path / "sec9_rec")

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/v1/chats/chat-u1":
            return httpx.Response(200, json={"id": "chat-u1", "accountID": "acct-1", "network": "RCS", "title": "Hark"})
        if request.method == "POST" and request.url.path == "/v1/chats/chat-u1/messages":
            return httpx.Response(200, json={"chatID": "chat-u1", "pendingMessageID": "pend-u1"})
        if request.method == "GET" and request.url.path == "/v1/chats/chat-u1/messages":
            return httpx.Response(200, json={"items": []})
        return httpx.Response(404)

    hark_ad = HarkAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(handler))
    auth = asyncio.run(
        hark_ad.authenticate(
            AuthRequest(
                provider=Provider.HARK,
                alias="h-rec",
                credentials={"beeper_token": "btok", "chat_id": "chat-u1", "expected_sender_id": "@hark:rcs"},
            )
        )
    )
    agent = asyncio.run(hark_ad.discover_agents(auth.account_id))[0].agent_id
    op1 = asyncio.run(hark_ad.send(SendRequest(agent_id=agent, content="stuck op", wait=False)))
    assert op1.accepted is True

    # Normal overlapping send blocked
    blocked = asyncio.run(hark_ad.send(SendRequest(agent_id=agent, content="next op", wait=False)))
    assert blocked.accepted is False
    assert blocked.error_code == "conversation_has_unresolved_operation"

    # Explicit operator override succeeds
    override_op = asyncio.run(hark_ad.send(SendRequest(agent_id=agent, content="override op", wait=False, allow_override_unresolved=True)))
    assert override_op.accepted is True

    # 1. HTTP API inspection + abandonment
    monkeypatch.setattr(service_mod, "REGISTRY", reg)
    monkeypatch.setattr(service_mod, "CREDS", creds)
    http_client = TestClient(service_mod.app)
    unres_http = http_client.get("/v1/operations/unresolved")
    assert unres_http.status_code == 200
    assert len(unres_http.json()["operations"]) == 2

    ab_http = http_client.post(f"/v1/operations/{op1.local_request_id}/abandon", json={"reason": "timed out remotely"})
    assert ab_http.status_code == 200
    assert ab_http.json()["abandoned_local"] is True
    assert ab_http.json()["remote_cancelled"] is False
    assert ab_http.json()["operation"]["status"] == OperationStatus.ABANDONED_LOCAL.value

    # 2. SDK inspection + abandonment (against live ASGI service via TestClient bridge)
    def _sdk_bridge(req: httpx.Request) -> httpx.Response:
        r = http_client.request(req.method, str(req.url.copy_with(scheme="", host="", port=None)), headers=dict(req.headers), content=req.read())
        return httpx.Response(r.status_code, content=r.content, headers=dict(r.headers))

    sdk = StratosphereClient(base_url="http://testserver", transport=httpx.MockTransport(_sdk_bridge))
    unres_sdk = sdk.list_unresolved(account_id=auth.account_id)
    assert len(unres_sdk) == 1
    assert unres_sdk[0]["local_request_id"] == override_op.local_request_id

    # 3. MCP inspection + abandonment
    monkeypatch.setattr(mcp_server, "REGISTRY", reg)
    monkeypatch.setattr(mcp_server, "CREDS", creds)
    unres_mcp = json.loads(mcp_server.list_unresolved_operations(account_id=auth.account_id))
    assert len(unres_mcp) == 1
    ab_mcp = json.loads(mcp_server.abandon_operation_local(override_op.local_request_id, reason="mcp abandon"))
    assert ab_mcp["abandoned_local"] is True
    assert ab_mcp["remote_cancelled"] is False
    assert ab_mcp["operation"]["status"] == OperationStatus.ABANDONED_LOCAL.value

    # 4. Now conversation is unblocked; normal send works again; test CLI unresolved & abandon
    op3 = asyncio.run(hark_ad.send(SendRequest(agent_id=agent, content="unblocked", wait=False)))
    assert op3.accepted is True

    monkeypatch.setenv("STRATOSPHERE_DB_PATH", str(tmp_path / "r9_rec.db"))
    monkeypatch.setenv("STRATOSPHERE_SECRETS_DIR", str(tmp_path / "sec9_rec"))
    runner = CliRunner()
    cli_list = runner.invoke(cli_app, ["unresolved", "--account", auth.account_id, "--json"])
    assert cli_list.exit_code == 0
    assert op3.local_request_id in cli_list.stdout

    cli_ab = runner.invoke(cli_app, ["abandon", op3.local_request_id, "--reason", "cli cleanup", "--json"])
    assert cli_ab.exit_code == 0
    assert "abandoned_local" in cli_ab.stdout
    assert "remote_cancelled" in cli_ab.stdout
    reg.close()
