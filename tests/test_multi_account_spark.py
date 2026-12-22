import base64
import hashlib
import json
import secrets
import time

import httpx
import pytest
from fastapi.testclient import TestClient

from stratosphere.adapters.gemini_spark import (
    GeminiSparkAdapter,
    exchange_spark_oauth_token,
    handle_spark_mcp_jsonrpc,
    register_spark_oauth_client,
    render_spark_consent_page,
    spark_oauth_authorization_server_metadata,
    spark_oauth_protected_resource_metadata,
    submit_spark_consent,
)
from stratosphere.credentials import CredentialStore
from stratosphere.enrollment import (
    configure_tailscale_funnel_spark,
    disconnect_account,
    inspect_all_connections,
    provision_spark_approval_code,
    read_service_env,
    summarize_connection_counts,
    verify_spark_public_ingress,
)
from stratosphere.ingress_proxy import create_restricted_ingress_app
from stratosphere.models import AuthRequest, OperationStatus, Provider, SendRequest
from stratosphere.onboarding import setup_spark
from stratosphere.registry import Registry


ORIGIN_8443 = "https://test-node.tail000000.ts.net:8443"


def _pkce_pair() -> tuple[str, str]:
    verifier = secrets.token_urlsafe(32)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest()).rstrip(b"=").decode("ascii")
    return verifier, challenge


@pytest.mark.asyncio
async def test_multi_account_spark_three_accounts_shared_8443_origin_oauth_isolation_and_disconnect(tmp_path):
    reg = Registry(db_path=tmp_path / "spark_multi.db")
    creds = CredentialStore(store_dir=tmp_path / "spark_multi_sec")
    adapter = GeminiSparkAdapter(reg, creds)

    # 1. Port :8443 preserved in OAuth AS + PR metadata
    as_meta = spark_oauth_authorization_server_metadata(ORIGIN_8443)
    pr_meta = spark_oauth_protected_resource_metadata(ORIGIN_8443)
    assert as_meta["issuer"] == ORIGIN_8443
    assert as_meta["authorization_endpoint"] == f"{ORIGIN_8443}/v1/oauth/spark/authorize"
    assert as_meta["token_endpoint"] == f"{ORIGIN_8443}/v1/oauth/spark/token"
    assert pr_meta["resource"] == ORIGIN_8443
    assert pr_meta["authorization_servers"] == [ORIGIN_8443]

    # 2. Enroll 3 distinct Spark accounts with unique aliases & independent credentials
    acct_ids: dict[str, str] = {}
    approval_codes: dict[str, str] = {}
    for alias in ("spark-personal", "spark-business-1", "spark-business-2"):
        res = await adapter.authenticate(
            AuthRequest(
                provider=Provider.GEMINI_SPARK,
                alias=alias,
                credentials={"operator_confirmed_account": True},
            )
        )
        assert res.success is True and res.account_id is not None
        acct_ids[alias] = res.account_id
        info = provision_spark_approval_code(reg, creds, res.account_id, rotate=False, public_base_url=ORIGIN_8443)
        assert info["mcp_url"] == f"{ORIGIN_8443}/v1/callbacks/spark/{res.account_id}/mcp"
        approval_codes[alias] = info["oauth_approval_code"]
        ev = reg.get_verification_evidence(res.account_id)
        assert ev["google_identity_verified"] is False
        assert ev["identity_source"] == "operator_declared_alias"

    # Duplicate alias MUST fail closed
    dup = await adapter.authenticate(AuthRequest(provider=Provider.GEMINI_SPARK, alias="spark-personal", credentials={}))
    assert dup.success is False and dup.error_code == "duplicate_binding"

    # Dynamic dashboard counts scale to 10 qualifiable connections (7 base + 3 Spark accounts)
    state_root = tmp_path / "state"
    state_root.mkdir()
    rows = inspect_all_connections(reg, creds, state_root=state_root)
    qualified, total = summarize_connection_counts(rows)
    assert qualified == 0 and total == 10
    spark_rows = [r for r in rows if r.provider == Provider.GEMINI_SPARK.value]
    assert len(spark_rows) == 3
    assert all(r.state == "Awaiting consent" for r in spark_rows)

    # 3. Register DCR client & verify account-locked consent + port :8443 audience enforcement
    st_reg, client_doc = register_spark_oauth_client(reg, {"client_name": "Gemini", "redirect_uris": ["https://gemini.google.com/callback"]})
    assert st_reg == 201
    cid = client_doc["client_id"]
    redir = "https://gemini.google.com/callback"

    # Resource missing :8443 MUST be rejected fail-closed!
    v0, c0 = _pkce_pair()
    st_bad_port, _, _ = render_spark_consent_page(
        reg,
        public_base_url=ORIGIN_8443,
        client_id=cid,
        redirect_uri=redir,
        response_type="code",
        code_challenge=c0,
        code_challenge_method="S256",
        state="s-badport",
        resource=f"https://test-node.tail000000.ts.net/v1/callbacks/spark/{acct_ids['spark-personal']}/mcp",
    )
    assert st_bad_port == 400

    # Account-scoped resource locks consent strictly to account A (attempting to submit account B fails!)
    va, ca = _pkce_pair()
    res_a = f"{ORIGIN_8443}/v1/callbacks/spark/{acct_ids['spark-personal']}/mcp"
    st_page, html_a, nonce_lock = render_spark_consent_page(
        reg,
        public_base_url=ORIGIN_8443,
        client_id=cid,
        redirect_uri=redir,
        response_type="code",
        code_challenge=ca,
        code_challenge_method="S256",
        state="s-lock",
        resource=res_a,
    )
    assert st_page == 200 and nonce_lock is not None
    assert "Locked Spark Account" in html_a
    assert acct_ids["spark-business-1"] not in html_a

    st_cross_consent, body_cross = submit_spark_consent(
        reg,
        creds,
        public_base_url=ORIGIN_8443,
        consent_nonce=nonce_lock,
        account_id=acct_ids["spark-business-1"],
        approval_code=approval_codes["spark-business-1"],
    )
    assert st_cross_consent == 400 and body_cross["error"] == "invalid_target"

    # Common issuer resource requires explicit account selection (empty account_id rejected)
    vc_empty, cc_empty = _pkce_pair()
    st_com, html_com, nonce_com = render_spark_consent_page(
        reg,
        public_base_url=ORIGIN_8443,
        client_id=cid,
        redirect_uri=redir,
        response_type="code",
        code_challenge=cc_empty,
        code_challenge_method="S256",
        state="s-com",
        resource=ORIGIN_8443,
    )
    assert st_com == 200 and "-- Select Spark account --" in html_com
    st_empty, _ = submit_spark_consent(
        reg,
        creds,
        public_base_url=ORIGIN_8443,
        consent_nonce=nonce_com,
        account_id="",
        approval_code=approval_codes["spark-personal"],
    )
    assert st_empty == 400

    # 4. Issue independent OAuth tokens for all 3 Spark accounts
    tokens: dict[str, dict] = {}
    for alias in ("spark-personal", "spark-business-1", "spark-business-2"):
        aid = acct_ids[alias]
        v, ch = _pkce_pair()
        res_u = f"{ORIGIN_8443}/v1/callbacks/spark/{aid}/mcp"
        st_p, _, nonce = render_spark_consent_page(
            reg,
            public_base_url=ORIGIN_8443,
            client_id=cid,
            redirect_uri=redir,
            response_type="code",
            code_challenge=ch,
            code_challenge_method="S256",
            state=f"st-{alias}",
            resource=res_u,
        )
        assert st_p == 200 and nonce
        st_sub, sub_doc = submit_spark_consent(
            reg,
            creds,
            public_base_url=ORIGIN_8443,
            consent_nonce=nonce,
            account_id=aid,
            approval_code=approval_codes[alias],
        )
        assert st_sub == 302
        st_tok, tok_doc = exchange_spark_oauth_token(
            reg,
            {
                "grant_type": "authorization_code",
                "code": sub_doc["code"],
                "client_id": cid,
                "redirect_uri": redir,
                "code_verifier": v,
                "resource": res_u,
            },
            public_base_url=ORIGIN_8443,
        )
        assert st_tok == 200
        tokens[alias] = tok_doc

    # 5. Cross-account access token MUST be rejected on Account B's MCP endpoint
    st_x, _ = handle_spark_mcp_jsonrpc(
        reg,
        creds,
        acct_ids["spark-business-1"],
        tokens["spark-personal"]["access_token"],
        {"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
        public_base_url=ORIGIN_8443,
    )
    assert st_x == 401

    # 6. Independent heartbeat, task queue, delivery ack, and reply completion per account
    for alias in ("spark-personal", "spark-business-1", "spark-business-2"):
        aid = acct_ids[alias]
        at = tokens[alias]["access_token"]
        st_hb, _ = handle_spark_mcp_jsonrpc(
            reg,
            creds,
            aid,
            at,
            {"jsonrpc": "2.0", "id": 10, "method": "tools/call", "params": {"name": "report_spark_status", "arguments": {"spark_session_label": alias}}},
            public_base_url=ORIGIN_8443,
        )
        assert st_hb == 200

        ag = (await adapter.discover_agents(aid))[0]
        rec = await adapter.send(SendRequest(agent_id=ag.agent_id, content=f"task for {alias}", wait=False))
        assert rec.accepted is True

        # Poll tasks on own account -> sees ONLY own task
        st_poll, poll_doc = handle_spark_mcp_jsonrpc(
            reg,
            creds,
            aid,
            at,
            {"jsonrpc": "2.0", "id": 11, "method": "tools/call", "params": {"name": "poll_stratosphere_tasks", "arguments": {}}},
            public_base_url=ORIGIN_8443,
        )
        assert st_poll == 200
        polled = json.loads(poll_doc["result"]["content"][0]["text"])
        assert len(polled["tasks"]) == 1
        task = polled["tasks"][0]
        assert task["local_request_id"] == rec.local_request_id

        # Ack & reply on own account
        st_ack, _ = handle_spark_mcp_jsonrpc(
            reg,
            creds,
            aid,
            at,
            {"jsonrpc": "2.0", "id": 12, "method": "tools/call", "params": {"name": "ack_stratosphere_task", "arguments": {"local_request_id": rec.local_request_id, "lease_token": task["lease_token"]}}},
            public_base_url=ORIGIN_8443,
        )
        assert st_ack == 200
        st_rep, _ = handle_spark_mcp_jsonrpc(
            reg,
            creds,
            aid,
            at,
            {"jsonrpc": "2.0", "id": 13, "method": "tools/call", "params": {"name": "reply_to_stratosphere", "arguments": {"local_request_id": rec.local_request_id, "text": f"done-{alias}"}}},
            public_base_url=ORIGIN_8443,
        )
        assert st_rep == 200
        got = await adapter.get_result(ag.agent_id, rec.local_request_id)
        assert got.status == OperationStatus.RESPONSE_RECEIVED.value and got.reply == f"done-{alias}"

    # 7. Independent token refresh & revocation on Account A does NOT affect Account B
    st_ref, ref_doc = exchange_spark_oauth_token(
        reg,
        {"grant_type": "refresh_token", "refresh_token": tokens["spark-personal"]["refresh_token"], "client_id": cid},
        public_base_url=ORIGIN_8443,
    )
    assert st_ref == 200
    reg.revoke_oauth_token(ref_doc["access_token"], time.time())

    # Account A's revoked token fails; Account B's token still works!
    st_a_after, _ = handle_spark_mcp_jsonrpc(
        reg, creds, acct_ids["spark-personal"], ref_doc["access_token"], {"jsonrpc": "2.0", "id": 20, "method": "ping"}, public_base_url=ORIGIN_8443
    )
    assert st_a_after == 401
    st_b_after, _ = handle_spark_mcp_jsonrpc(
        reg, creds, acct_ids["spark-business-1"], tokens["spark-business-1"]["access_token"], {"jsonrpc": "2.0", "id": 21, "method": "ping"}, public_base_url=ORIGIN_8443
    )
    assert st_b_after == 200

    # 8. Disconnecting one Spark account preserves the other two Spark accounts & shared ingress
    disc = disconnect_account(reg, creds, acct_ids["spark-personal"])
    assert disc["disconnected_local"] is True
    remaining = reg.list_accounts(Provider.GEMINI_SPARK)
    assert {a.alias for a in remaining} == {"spark-business-1", "spark-business-2"}
    st_c_still, _ = handle_spark_mcp_jsonrpc(
        reg, creds, acct_ids["spark-business-2"], tokens["spark-business-2"]["access_token"], {"jsonrpc": "2.0", "id": 22, "method": "ping"}, public_base_url=ORIGIN_8443
    )
    assert st_c_still == 200
    reg.close()


def test_tailscale_funnel_8443_provisioning_verification_and_resumable_spark_onboarding(tmp_path, monkeypatch):
    state_root = tmp_path / "ts_spark"
    state_root.mkdir()
    monkeypatch.setenv("STRATOSPHERE_STATE_DIR", str(state_root))
    monkeypatch.setattr("stratosphere.enrollment.shutil.which", lambda name: "/usr/bin/tailscale" if name == "tailscale" else None)

    # Port 443 is ALWAYS prohibited
    r443 = configure_tailscale_funnel_spark(port=443, state_root=state_root)
    assert r443["ok"] is False and r443["error_code"] == "port_443_prohibited"

    funnel_cmds: list[list[str]] = []

    def fake_ts(cmd, **kw):
        class _R:
            returncode = 0
            stderr = ""
            stdout = ""
        r = _R()
        if cmd[1] == "status":
            r.stdout = json.dumps({
                "Self": {
                    "DNSName": "test-node.tail000000.ts.net.",
                    "Capabilities": ["funnel", "https://tailscale.com/cap/funnel-ports?ports=443,8443,10000"],
                }
            })
        elif cmd[1] == "funnel" and cmd[2] == "status":
            r.stdout = json.dumps({
                "TCP": {"443": {"HTTPS": True}},
                "Web": {"test-node.tail000000.ts.net:443": {"Handlers": {"/": {"Proxy": "http://127.0.0.1:18687"}}}},
                "AllowFunnel": {"test-node.tail000000.ts.net:443": True},
            })
        elif cmd[1] == "funnel" and cmd[2] in ("--bg", "--https=8443"):
            funnel_cmds.append(list(cmd))
        return r

    reloaded_units: list[list[str]] = []
    monkeypatch.setattr("stratosphere.enrollment.subprocess.run", fake_ts)
    monkeypatch.setattr("stratosphere.enrollment.reload_systemd_services", lambda units: (reloaded_units.append(list(units)), {u: "restarted" for u in units})[1])

    cfg = configure_tailscale_funnel_spark(port=8443, state_root=state_root)
    assert cfg["ok"] is True
    assert cfg["public_base_url"] == ORIGIN_8443
    assert funnel_cmds == [["/usr/bin/tailscale", "funnel", "--bg", "--https=8443", "http://127.0.0.1:8798"]]
    assert reloaded_units == [["stratosphere.service", "stratosphere-ingress-proxy.service"]]
    env = read_service_env(state_root)
    assert env["STRATOSPHERE_PUBLIC_BASE_URL"] == ORIGIN_8443
    assert env["STRATOSPHERE_INGRESS_HOST"] == "test-node.tail000000.ts.net"

    # Verify restricted ingress proxy + verify_spark_public_ingress preserve :8443 on ALL endpoints and block private routes
    def spark_proxy_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/.well-known/oauth-authorization-server":
            return httpx.Response(200, json=spark_oauth_authorization_server_metadata(ORIGIN_8443))
        if req.url.path == "/.well-known/oauth-protected-resource":
            return httpx.Response(200, json=spark_oauth_protected_resource_metadata(ORIGIN_8443))
        if req.url.path in ("/v1/accounts", "/v1/operations/unresolved"):
            return httpx.Response(403, json={"detail": "forbidden"})
        return httpx.Response(404)

    ver = verify_spark_public_ingress(ORIGIN_8443, transport=httpx.MockTransport(spark_proxy_handler))
    assert ver["verified"] is True

    # Endpoint mismatch on token_endpoint (missing :8443) MUST fail closed!
    def bad_token_ep_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/.well-known/oauth-authorization-server":
            doc = spark_oauth_authorization_server_metadata(ORIGIN_8443)
            doc["token_endpoint"] = "https://test-node.tail000000.ts.net/v1/oauth/spark/token"
            return httpx.Response(200, json=doc)
        if req.url.path == "/.well-known/oauth-protected-resource":
            return httpx.Response(200, json=spark_oauth_protected_resource_metadata(ORIGIN_8443))
        return httpx.Response(403)

    ver_bad_ep = verify_spark_public_ingress(ORIGIN_8443, transport=httpx.MockTransport(bad_token_ep_handler))
    assert ver_bad_ep["verified"] is False

    # Resumable setup_spark --alias adds a second Google account without reusing the first!
    reg = Registry(db_path=tmp_path / "onb_spark.db")
    creds = CredentialStore(store_dir=tmp_path / "onb_spark_sec")
    monkeypatch.setattr("stratosphere.onboarding._open_url", lambda *a, **kw: None)
    monkeypatch.setattr("stratosphere.onboarding.typer.confirm", lambda *a, **kw: True)
    monkeypatch.setattr("stratosphere.onboarding.verify_spark_public_ingress", lambda *a, **kw: {"verified": True, "checks": []})

    r1 = setup_spark(reg, creds, state_root=state_root, alias="spark-personal")
    assert r1.outcome == "awaiting_user" and r1.target == "spark:spark-personal"
    r2 = setup_spark(reg, creds, state_root=state_root, alias="spark-business", add=True)
    assert r2.outcome == "awaiting_user" and r2.target == "spark:spark-business"
    assert r1.account_id != r2.account_id
    assert {a.alias for a in reg.list_accounts(Provider.GEMINI_SPARK)} == {"spark-personal", "spark-business"}

    # Revalidate existing Spark ingress fails closed if origin becomes unreachable during reconnect/repair!
    monkeypatch.setattr(
        "stratosphere.onboarding.verify_spark_public_ingress",
        lambda *a, **kw: {"verified": False, "error_code": "spark_public_ingress_verification_failed", "checks": []},
    )
    r_unreach = setup_spark(reg, creds, state_root=state_root, alias="spark-personal")
    assert r_unreach.outcome == "failed" and r_unreach.error_code == "spark_public_ingress_verification_failed"
    reg.close()


def test_tailscale_funnel_ownership_status_failure_and_external_rollback(tmp_path, monkeypatch):
    state_root = tmp_path / "ts_edge"
    state_root.mkdir()
    monkeypatch.setenv("STRATOSPHERE_STATE_DIR", str(state_root))
    monkeypatch.setattr("stratosphere.enrollment.shutil.which", lambda name: "/usr/bin/tailscale" if name == "tailscale" else None)
    monkeypatch.setattr("stratosphere.enrollment.reload_systemd_services", lambda units: {u: "restarted" for u in units})

    # 1. Failed `tailscale funnel status --json` MUST fail closed (never treat port 8443 as available!)
    def fake_status_fail(cmd, **kw):
        class _R:
            returncode = 0
            stderr = ""
            stdout = ""
        r = _R()
        if cmd[1] == "status":
            r.stdout = json.dumps({"Self": {"DNSName": "test-node.tail000000.ts.net.", "Capabilities": ["funnel", "https://tailscale.com/cap/funnel-ports?ports=443,8443"]}})
        elif cmd[1] == "funnel" and cmd[2] == "status":
            r.returncode = 1
            r.stderr = "tailscaled unavailable"
        return r

    monkeypatch.setattr("stratosphere.enrollment.subprocess.run", fake_status_fail)
    r_sf = configure_tailscale_funnel_spark(port=8443, state_root=state_root)
    assert r_sf["ok"] is False and r_sf["error_code"] == "tailscale_funnel_status_failed"

    # 2. Stale STRATOSPHERE_PUBLIC_BASE_URL MUST NOT authorize overwriting an unrelated backend on port 8443!
    (state_root / "service.env").write_text(f"STRATOSPHERE_PUBLIC_BASE_URL={ORIGIN_8443}\n", encoding="utf-8")

    def fake_occupied_other(cmd, **kw):
        class _R:
            returncode = 0
            stderr = ""
            stdout = ""
        r = _R()
        if cmd[1] == "status":
            r.stdout = json.dumps({"Self": {"DNSName": "test-node.tail000000.ts.net.", "Capabilities": ["funnel", "https://tailscale.com/cap/funnel-ports?ports=443,8443"]}})
        elif cmd[1] == "funnel" and cmd[2] == "status":
            r.stdout = json.dumps({
                "TCP": {"8443": {"HTTPS": True}},
                "Web": {"test-node.tail000000.ts.net:8443": {"Handlers": {"/": {"Proxy": "http://127.0.0.1:9999"}}}},
                "AllowFunnel": {"test-node.tail000000.ts.net:8443": True},
            })
        return r

    monkeypatch.setattr("stratosphere.enrollment.subprocess.run", fake_occupied_other)
    r_occ = configure_tailscale_funnel_spark(port=8443, state_root=state_root)
    assert r_occ["ok"] is False and r_occ["error_code"] == "tailscale_funnel_port_in_use"

    # 3. Public verification failure rolls back BOTH newly created Funnel :8443 AND service.env (never touching 443!)
    state_rb = tmp_path / "ts_rb"
    state_rb.mkdir()
    orig_env = "STRATOSPHERE_POKE_CALLBACK_BASE_URL=https://relay.example.com/r/pub-poke\n"
    (state_rb / "service.env").write_text(orig_env, encoding="utf-8")
    funnel_calls: list[list[str]] = []

    def fake_enable_then_rb(cmd, **kw):
        class _R:
            returncode = 0
            stderr = ""
            stdout = ""
        r = _R()
        if cmd[1] == "status":
            r.stdout = json.dumps({"Self": {"DNSName": "test-node.tail000000.ts.net.", "Capabilities": ["funnel", "https://tailscale.com/cap/funnel-ports?ports=443,8443"]}})
        elif cmd[1] == "funnel" and cmd[2] == "status":
            r.stdout = json.dumps({
                "TCP": {"443": {"HTTPS": True}},
                "Web": {"test-node.tail000000.ts.net:443": {"Handlers": {"/": {"Proxy": "http://127.0.0.1:18687"}}}},
                "AllowFunnel": {"test-node.tail000000.ts.net:443": True},
            })
        elif cmd[1] == "funnel":
            funnel_calls.append(list(cmd))
        return r

    monkeypatch.setattr("stratosphere.enrollment.subprocess.run", fake_enable_then_rb)
    r_rb = configure_tailscale_funnel_spark(
        port=8443,
        state_root=state_rb,
        verify_public=True,
        verify_transport=httpx.MockTransport(lambda _req: httpx.Response(502)),
    )
    assert r_rb["ok"] is False
    assert r_rb["funnel_rolled_back"] is True
    assert funnel_calls == [
        ["/usr/bin/tailscale", "funnel", "--bg", "--https=8443", "http://127.0.0.1:8798"],
        ["/usr/bin/tailscale", "funnel", "--https=8443", "off"],
    ]
    assert (state_rb / "service.env").read_text(encoding="utf-8") == orig_env
