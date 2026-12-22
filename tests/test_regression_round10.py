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
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from stratosphere.adapters.gemini_spark import GeminiSparkAdapter, create_spark_mcp_app
from stratosphere.adapters.hark import HarkAdapter
from stratosphere.adapters.meta_muse import MuseAdapter
from stratosphere.adapters.poke import PokeAdapter, handle_poke_mcp_jsonrpc
from stratosphere.cli.main import app as cli_app
from stratosphere.credentials import CredentialStore
from stratosphere.models import AuthRequest, NativeOperationRequest, OperationStatus, Provider, SendRequest
from stratosphere.registry import Registry


def _extract_nonce(html_body: str) -> str:
    m = re.search(r'name="consent_nonce"\s+value="([^"]+)"', html_body)
    assert m is not None
    return m.group(1)


def _mp_submit_approval_worker(args):
    db_path_str, cred_dir_str, pub_url, nonce, account_id, approval_code, start_at = args
    while time.monotonic() < start_at:
        time.sleep(0.002)
    reg = Registry(db_path=Path(db_path_str))
    creds = CredentialStore(store_dir=Path(cred_dir_str))
    try:
        app = create_spark_mcp_app(reg, creds, public_base_url=pub_url)
        client = TestClient(app)
        resp = client.post(
            "/v1/oauth/spark/authorize",
            data={
                "consent_nonce": nonce,
                "account_id": account_id,
                "approval_code": approval_code,
                "decision": "approve",
            },
            follow_redirects=False,
        )
        return resp.status_code
    finally:
        reg.close()


def test_r10_001_abandoned_local_protected_against_late_transport_ack(tmp_path):
    reg = Registry(db_path=tmp_path / "r10_001.db")
    creds = CredentialStore(store_dir=tmp_path / "sec10_001")
    in_flight = {"abandon_during_post": True, "op_id": None}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/v1/chats/chat-ab1":
            return httpx.Response(200, json={"id": "chat-ab1", "accountID": "acct-1", "network": "RCS", "title": "Hark"})
        if request.method == "POST" and request.url.path == "/v1/chats/chat-ab1/messages":
            if in_flight["abandon_during_post"]:
                # Operator abandons operation locally while the HTTP POST is still in flight
                unres = reg.list_unresolved_operations()
                assert len(unres) == 1
                in_flight["op_id"] = unres[0]["local_request_id"]
                reg.abandon_operation_local(in_flight["op_id"], reason="operator abandoned in-flight")
                in_flight["abandon_during_post"] = False
            return httpx.Response(200, json={"chatID": "chat-ab1", "pendingMessageID": "pend-late-1"})
        if request.method == "GET" and request.url.path == "/v1/chats/chat-ab1/messages":
            return httpx.Response(200, json={"items": []})
        return httpx.Response(404)

    ad = HarkAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(handler))
    auth = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.HARK,
                alias="h-ab",
                credentials={"beeper_token": "btok", "chat_id": "chat-ab1", "expected_sender_id": "@hark:rcs"},
            )
        )
    )
    agent = asyncio.run(ad.discover_agents(auth.account_id))[0].agent_id

    # In-flight send gets abandoned before Beeper's 200 pendingMessageID returns
    asyncio.run(ad.send(SendRequest(agent_id=agent, content="in-flight", wait=False)))
    op_id = in_flight["op_id"]
    assert op_id is not None

    # Status MUST remain abandoned_local, NOT reopened to queued_by_bridge!
    row = reg.get_operation(op_id)
    assert row["status"] == OperationStatus.ABANDONED_LOCAL.value
    # Late transport ack evidence MUST be recorded separately
    late_ev = reg.get_late_operation_evidence(op_id)
    assert len(late_ev) >= 1
    assert late_ev[0]["attempted_status"] == OperationStatus.QUEUED_BY_BRIDGE.value
    assert late_ev[0]["bridge_request_id"] == "pend-late-1"

    # Conversation admission MUST remain unblocked for a fresh send without override!
    assert reg.has_unresolved_operation(Provider.HARK.value, auth.account_id, "chat-ab1") is None
    fresh = asyncio.run(ad.send(SendRequest(agent_id=agent, content="after abandon", wait=False)))
    assert fresh.accepted is True
    assert fresh.status == OperationStatus.QUEUED_BY_BRIDGE.value
    reg.close()


def test_r10_002_spark_refresh_resource_scope_validation_and_atomic_approval(tmp_path):
    db_path = tmp_path / "r10_002.db"
    cred_dir = tmp_path / "sec10_002"
    pub_url = "https://r10.stratosphere.test"

    reg = Registry(db_path=db_path)
    creds = CredentialStore(store_dir=cred_dir)
    ad = GeminiSparkAdapter(reg, creds)
    auth = asyncio.run(ad.authenticate(AuthRequest(provider=Provider.GEMINI_SPARK, alias="spark-r10", credentials={})))
    app = create_spark_mcp_app(reg, creds, public_base_url=pub_url)
    client = TestClient(app)

    redirect_uri = "https://gemini.google.com/oauth/cb"
    dcr = client.post("/v1/oauth/spark/register", json={"client_name": "Spark R10", "redirect_uris": [redirect_uri]})
    client_id = dcr.json()["client_id"]
    verifier = "r10-pkce-verifier-0123456789abcdef0123456789abcdef"
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    resource_url = f"{pub_url}/v1/callbacks/spark/{auth.account_id}/mcp"

    # 1. Cross-process concurrent consent sessions using the SAME owner approval code: strictly 1 wins!
    shared_approval = creds.get(auth.identity.credential_ref)["oauth_approval_code"]
    nonces = []
    for i in range(4):
        p = client.get(
            "/v1/oauth/spark/authorize",
            params={
                "client_id": client_id,
                "redirect_uri": redirect_uri,
                "response_type": "code",
                "code_challenge": challenge,
                "code_challenge_method": "S256",
                "state": f"st-{i}",
                "resource": resource_url,
            },
        )
        assert p.status_code == 200
        nonces.append(_extract_nonce(p.text))

    ctx = multiprocessing.get_context("spawn")
    start_at = time.monotonic() + 0.25
    with ProcessPoolExecutor(max_workers=4, mp_context=ctx) as pool:
        statuses = list(
            pool.map(
                _mp_submit_approval_worker,
                [(str(db_path), str(cred_dir), pub_url, n, auth.account_id, shared_approval, start_at) for n in nonces],
            )
        )
    assert statuses.count(302) == 1, f"Expected strictly 1 approval win, got {statuses}"
    assert statuses.count(403) == 3

    # 2. Complete fresh flow with the rotated approval code to get a refresh token
    rotated_approval = creds.get(auth.identity.credential_ref)["oauth_approval_code"]
    p_ok = client.get(
        "/v1/oauth/spark/authorize",
        params={
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "response_type": "code",
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "state": "st-ref",
            "resource": resource_url,
        },
    )
    app_ok = client.post(
        "/v1/oauth/spark/authorize",
        data={
            "consent_nonce": _extract_nonce(p_ok.text),
            "account_id": auth.account_id,
            "approval_code": rotated_approval,
            "decision": "approve",
        },
        follow_redirects=False,
    )
    assert app_ok.status_code == 302
    code = parse_qs(urlsplit(app_ok.headers["location"]).query)["code"][0]
    tok = client.post(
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
    assert tok.status_code == 200
    rt = tok.json()["refresh_token"]

    # 3. Refresh with incompatible resource -> rejected (invalid_target) WITHOUT consuming rt!
    bad_res = client.post(
        "/v1/oauth/spark/token",
        data={
            "grant_type": "refresh_token",
            "refresh_token": rt,
            "client_id": client_id,
            "resource": f"{pub_url}/v1/callbacks/spark/other-acct/mcp",
        },
    )
    assert bad_res.status_code == 400
    assert bad_res.json()["error"] == "invalid_target"

    # 4. Refresh with elevated scope -> rejected (invalid_scope) WITHOUT consuming rt!
    bad_scope = client.post(
        "/v1/oauth/spark/token",
        data={
            "grant_type": "refresh_token",
            "refresh_token": rt,
            "client_id": client_id,
            "resource": resource_url,
            "scope": "spark:mcp admin:all",
        },
    )
    assert bad_scope.status_code == 400
    assert bad_scope.json()["error"] == "invalid_scope"

    # 5. Valid refresh with matching resource & granted scope succeeds
    granted_scope = tok.json()["scope"]
    good_ref = client.post(
        "/v1/oauth/spark/token",
        data={
            "grant_type": "refresh_token",
            "refresh_token": rt,
            "client_id": client_id,
            "resource": resource_url,
            "scope": granted_scope,
        },
    )
    assert good_ref.status_code == 200
    reg.close()


def test_r10_003_spark_retry_delivery_attempt_provenance(tmp_path):
    reg = Registry(db_path=tmp_path / "r10_003.db")
    creds = CredentialStore(store_dir=tmp_path / "sec10_003")
    ad = GeminiSparkAdapter(reg, creds)
    auth = asyncio.run(ad.authenticate(AuthRequest(provider=Provider.GEMINI_SPARK, alias="spark-att", credentials={})))
    agent = asyncio.run(ad.discover_agents(auth.account_id))[0].agent_id
    cb_token = creds.get(auth.identity.credential_ref)["callback_token"]
    client = TestClient(create_spark_mcp_app(reg, creds))

    client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {cb_token}"},
        json={"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "report_spark_status", "arguments": {}}},
    )
    rcpt = asyncio.run(ad.send(SendRequest(agent_id=agent, content="run once")))

    # Attempt 1: poll + ack with attempt_id
    p1 = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {cb_token}"},
        json={"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "poll_stratosphere_tasks", "arguments": {}}},
    )
    t1 = json.loads(p1.json()["result"]["content"][0]["text"])["tasks"][0]
    att1 = t1["attempt_id"]
    assert att1.startswith("att-")
    ack1 = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {cb_token}"},
        json={
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {"name": "ack_stratosphere_task", "arguments": {"local_request_id": rcpt.local_request_id, "lease_token": t1["lease_token"], "attempt_id": att1}},
        },
    )
    assert ack1.json()["result"].get("isError") is not True

    # Operator authorizes retry -> preserves prior attempt 1, mints attempt 2 on re-poll
    retry_res = asyncio.run(
        ad.invoke_native(NativeOperationRequest(agent_id=agent, operation="authorize_retry", params={"local_request_id": rcpt.local_request_id}))
    )
    assert retry_res.success is True
    p2 = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {cb_token}"},
        json={"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "poll_stratosphere_tasks", "arguments": {}}},
    )
    t2 = json.loads(p2.json()["result"]["content"][0]["text"])["tasks"][0]
    att2 = t2["attempt_id"]
    assert att2 != att1

    # Delayed reply from attempt 1 MUST be rejected (stale_attempt_id)
    stale_rep = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {cb_token}"},
        json={
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {"name": "reply_to_stratosphere", "arguments": {"local_request_id": rcpt.local_request_id, "text": "STALE_REPLY", "attempt_id": att1}},
        },
    )
    assert stale_rep.json()["result"]["isError"] is True
    assert "stale_attempt_id" in stale_rep.json()["result"]["content"][0]["text"]

    # Reply omitting attempt_id after retry MUST be rejected (attempt_id_required_after_retry)
    no_att_rep = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {cb_token}"},
        json={
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {"name": "reply_to_stratosphere", "arguments": {"local_request_id": rcpt.local_request_id, "text": "AMBIGUOUS_REPLY"}},
        },
    )
    assert no_att_rep.json()["result"]["isError"] is True
    assert "attempt_id_required_after_retry" in no_att_rep.json()["result"]["content"][0]["text"]

    # Reply with current attempt_id (att2) succeeds; prior attempt evidence preserved
    ok_rep = client.post(
        f"/v1/callbacks/spark/{auth.account_id}/mcp",
        headers={"Authorization": f"Bearer {cb_token}"},
        json={
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": {"name": "reply_to_stratosphere", "arguments": {"local_request_id": rcpt.local_request_id, "text": "ATTEMPT2_OK", "attempt_id": att2}},
        },
    )
    assert ok_rep.json()["result"].get("isError") is not True
    op_row = reg.get_operation(rcpt.local_request_id)
    assert op_row["reply_text"] == "ATTEMPT2_OK"
    priors = json.loads(op_row["prior_attempts_json"])
    assert len(priors) == 1 and priors[0]["attempt_id"] == att1
    reg.close()


def test_r10_004_local_provisioning_cli_for_spark_and_poke(tmp_path, monkeypatch):
    db_path = tmp_path / "r10_004.db"
    sec_dir = tmp_path / "sec10_004"
    monkeypatch.setenv("STRATOSPHERE_DB_PATH", str(db_path))
    monkeypatch.setenv("STRATOSPHERE_SECRETS_DIR", str(sec_dir))

    reg = Registry(db_path=db_path)
    creds = CredentialStore(store_dir=sec_dir)
    spark_ad = GeminiSparkAdapter(reg, creds)
    spark_auth = asyncio.run(spark_ad.authenticate(AuthRequest(provider=Provider.GEMINI_SPARK, alias="sp-prov", credentials={})))

    def poke_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/api/v1/inbound/api-message":
            return httpx.Response(200, json={"success": True, "id": "p-1"})
        return httpx.Response(200, json={"ok": True, "user_id": "poke-u1"})

    poke_ad = PokeAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(poke_handler))
    poke_auth = asyncio.run(poke_ad.authenticate(AuthRequest(provider=Provider.POKE, alias="pk-prov", credentials={"api_key": "pk-key"})))
    reg.close()

    runner = CliRunner()
    # Spark provisioning retrieve + rotate
    sp_get = runner.invoke(cli_app, ["provision", "spark-approval", spark_auth.account_id, "--public-base-url", "https://edge.test", "--json"])
    assert sp_get.exit_code == 0, sp_get.stdout
    sp_data1 = json.loads(sp_get.stdout)
    assert sp_data1["mcp_url"] == f"https://edge.test/v1/callbacks/spark/{spark_auth.account_id}/mcp"
    code1 = sp_data1["oauth_approval_code"]

    sp_rot = runner.invoke(cli_app, ["provision", "spark-approval", spark_auth.account_id, "--rotate", "--json"])
    assert sp_rot.exit_code == 0, sp_rot.stdout
    sp_data2 = json.loads(sp_rot.stdout)
    assert sp_data2["rotated"] is True
    assert sp_data2["oauth_approval_code"] != code1

    # Poke provisioning retrieve + rotate; verify rotated token works and old token fails
    pk_get = runner.invoke(cli_app, ["provision", "poke-callback", poke_auth.account_id, "--public-base-url", "https://edge.test", "--json"])
    assert pk_get.exit_code == 0, pk_get.stdout
    pk_data1 = json.loads(pk_get.stdout)
    assert pk_data1["callback_mcp_url"] == f"https://edge.test/v1/callbacks/poke/{poke_auth.account_id}/mcp"
    tok1 = pk_data1["callback_token"]

    pk_rot = runner.invoke(cli_app, ["provision", "poke-callback", poke_auth.account_id, "--rotate", "--json"])
    assert pk_rot.exit_code == 0, pk_rot.stdout
    pk_data2 = json.loads(pk_rot.stdout)
    assert pk_data2["rotated"] is True
    tok2 = pk_data2["callback_token"]
    assert tok2 != tok1

    reg2 = Registry(db_path=db_path)
    creds2 = CredentialStore(store_dir=sec_dir)
    st_old, _ = handle_poke_mcp_jsonrpc(reg2, creds2, poke_auth.account_id, tok1, {"jsonrpc": "2.0", "id": 1, "method": "ping"})
    st_new, _ = handle_poke_mcp_jsonrpc(reg2, creds2, poke_auth.account_id, tok2, {"jsonrpc": "2.0", "id": 2, "method": "ping"})
    assert st_old == 401
    assert st_new == 200
    reg2.close()


def test_r10_005_inferred_correlation_blocked_after_unresolved_override(tmp_path):
    reg = Registry(db_path=tmp_path / "r10_005.db")
    creds = CredentialStore(store_dir=tmp_path / "sec10_005")
    msgs = []
    send_n = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/v1/chats/chat-ov1":
            return httpx.Response(200, json={"id": "chat-ov1", "accountID": "acct-1", "network": "RCS", "title": "Hark"})
        if request.method == "POST" and request.url.path == "/v1/chats/chat-ov1/messages":
            send_n["n"] += 1
            return httpx.Response(200, json={"chatID": "chat-ov1", "pendingMessageID": f"pend-{send_n['n']}"})
        if request.method == "GET" and request.url.path.startswith("/v1/chats/chat-ov1/messages/pend-"):
            mid = request.url.path.rsplit("/", 1)[-1]
            return httpx.Response(200, json={"id": f"out-{mid}", "status": "SUCCESS"})
        if request.method == "GET" and request.url.path == "/v1/chats/chat-ov1/messages":
            return httpx.Response(200, json={"items": msgs})
        return httpx.Response(404)

    ad = HarkAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(handler))
    auth = asyncio.run(
        ad.authenticate(
            AuthRequest(
                provider=Provider.HARK,
                alias="h-ov",
                credentials={"beeper_token": "btok", "chat_id": "chat-ov1", "expected_sender_id": "@hark:rcs"},
            )
        )
    )
    agent = asyncio.run(ad.discover_agents(auth.account_id))[0].agent_id

    # Op 1 remains unresolved; Op 2 admitted via explicit override
    op1 = asyncio.run(ad.send(SendRequest(agent_id=agent, content="first", wait=False)))
    assert op1.accepted is True
    op2 = asyncio.run(ad.send(SendRequest(agent_id=agent, content="second", wait=False, allow_override_unresolved=True)))
    assert op2.accepted is True

    # Unreferenced sequential reply arrives -> MUST NOT be claimed as definitively correlated!
    msgs.append({"id": "unreferenced-1", "chatID": "chat-ov1", "accountID": "acct-1", "senderID": "@hark:rcs", "isSender": False, "text": "Which one?"})
    r_ambig = asyncio.run(ad.get_result(agent, op2.local_request_id))
    assert r_ambig.status != OperationStatus.RESPONSE_RECEIVED.value
    assert r_ambig.reply is None
    assert r_ambig.error_code == "ambiguous_sequential_response"
    assert r_ambig.correlation_strength == "ambiguous_after_override"

    # Stronger request-specific evidence (native replyToMessageID) STILL resolves cleanly!
    msgs.clear()
    msgs.append(
        {
            "id": "native-ref-2",
            "chatID": "chat-ov1",
            "accountID": "acct-1",
            "senderID": "@hark:rcs",
            "isSender": False,
            "replyToMessageID": "out-pend-2",
            "text": "ANSWER_FOR_OP2",
        }
    )
    r_ok = asyncio.run(ad.get_result(agent, op2.local_request_id))
    assert r_ok.status == OperationStatus.RESPONSE_RECEIVED.value
    assert r_ok.reply == "ANSWER_FOR_OP2"
    assert r_ok.correlation_strength == "native_reply_ref"
    reg.close()
