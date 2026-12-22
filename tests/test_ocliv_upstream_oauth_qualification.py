"""End-to-end qualification of Ocliv single-host `upstream-oauth` publications
with 3 real patched upstream uezo/dots-bridge instances and 2 Gemini Spark accounts
sharing one domain (relay.example.com).
"""

import base64
import contextlib
import hashlib
import json
import re
import secrets
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from cryptography.fernet import Fernet
from dots_bridge.app import create_app
from dots_bridge.config import Settings
from fastapi.testclient import TestClient

from stratosphere.adapters.gemini_spark import (
    GeminiSparkAdapter,
    create_spark_publication_app,
    validate_spark_publication_base_url,
)
from stratosphere.credentials import CredentialStore
from stratosphere.enrollment import (
    configure_ocliv_upstream_oauth_publication,
    provision_spark_approval_code,
    verify_ocliv_upstream_oauth_publication,
)
from stratosphere.ingress_proxy import create_publication_ingress_app
from stratosphere.models import AuthRequest, Provider
from stratosphere.registry import Registry


def _pkce() -> tuple[str, str]:
    v = secrets.token_urlsafe(32)
    c = base64.urlsafe_b64encode(hashlib.sha256(v.encode("ascii")).digest()).rstrip(b"=").decode("ascii")
    return v, c


def _build_real_dots_pub(tmp_path, name: str, pub_base_url: str, port: int):
    owner_key = f"owner-key-{name}-" + "x" * 32
    api_key = f"api-key-{name}-" + "y" * 32
    settings = Settings(
        public_base_url=pub_base_url,
        redirect_uri="https://chatgpt.com/connector_platform_oauth_redirect",
        client_id="dots-bridge",
        owner_user_id=f"owner-{name}",
        owner_key=owner_key,
        api_key=api_key,
        storage_key=Fernet.generate_key().decode("ascii"),
        db_path=tmp_path / f"{name}.sqlite3",
        port=port,
    )
    bridge_app = create_app(settings, start_worker=False)
    proxy_app = create_publication_ingress_app(
        f"http://127.0.0.1:{port}",
        upstream_host_header=urlsplit(pub_base_url).hostname,
        http_transport_factory=lambda _u: httpx.ASGITransport(app=bridge_app),
    )
    return settings, bridge_app, proxy_app, owner_key


async def _complete_dots_oauth_async(client: httpx.AsyncClient, pub_base_url: str, owner_key: str) -> dict:
    parsed = urlsplit(pub_base_url)
    origin = f"{parsed.scheme}://{parsed.netloc}"
    path = parsed.path.rstrip("/")
    oauth_prefix = "/oauth" if path else ""
    resource = f"{pub_base_url}/mcp"
    verifier, challenge = _pkce()

    r_auth = await client.get(
        f"{oauth_prefix}/authorize",
        params={
            "response_type": "code",
            "client_id": "dots-bridge",
            "redirect_uri": "https://chatgpt.com/connector_platform_oauth_redirect",
            "code_challenge": challenge,
            "code_challenge_method": "S256",
            "scope": "events:read messages:reply",
            "resource": resource,
            "state": "st-1",
        },
        follow_redirects=False,
    )
    assert r_auth.status_code == 302
    loc = r_auth.headers["location"]
    expected_consent_url = f"{pub_base_url}/oauth/consent" if path else f"{pub_base_url}/consent"
    assert loc.startswith(expected_consent_url + "?request_id="), loc
    req_id = parse_qs(urlsplit(loc).query)["request_id"][0]

    r_cget = await client.get(f"{oauth_prefix}/consent", params={"request_id": req_id})
    assert r_cget.status_code == 200
    expected_action = f"{path}/oauth/consent" if path else "/consent"
    assert f'action="{expected_action}"' in r_cget.text
    set_cookie_hdr = r_cget.headers.get("set-cookie", "")
    assert f"Path={expected_action}" in set_cookie_hdr
    csrf_cookie = r_cget.cookies.get("dots_oauth_csrf")
    assert csrf_cookie

    r_cpost = await client.post(
        f"{oauth_prefix}/consent",
        data={"request_id": req_id, "owner_key": owner_key},
        headers={
            "Origin": origin,
            "Content-Type": "application/x-www-form-urlencoded",
            "Cookie": f"dots_oauth_csrf={csrf_cookie}",
        },
        follow_redirects=False,
    )
    assert r_cpost.status_code == 302
    cb_loc = r_cpost.headers["location"]
    code = parse_qs(urlsplit(cb_loc).query)["code"][0]

    r_tok = await client.post(
        f"{oauth_prefix}/token",
        data={
            "grant_type": "authorization_code",
            "code": code,
            "client_id": "dots-bridge",
            "redirect_uri": "https://chatgpt.com/connector_platform_oauth_redirect",
            "code_verifier": verifier,
            "resource": resource,
        },
    )
    assert r_tok.status_code == 200, r_tok.text
    return r_tok.json()


@pytest.mark.asyncio
async def test_three_real_patched_dots_bridges_shared_domain_isolation_revocation_and_root_compat(tmp_path):
    # Malformed publication paths MUST be rejected fail-closed
    for bad_url in (
        "https://relay.example.com/path",
        "https://relay.example.com/r/..",
        "https://relay.example.com/r/a/b",
    ):
        with pytest.raises(Exception):
            Settings(
                public_base_url=bad_url,
                owner_key="o" * 40,
                api_key="a" * 40,
                storage_key=Fernet.generate_key().decode("ascii"),
            )

    pubs = {
        "dot-personal": ("https://relay.example.com/r/pub-dot-personal", 8771),
        "dot-business-1": ("https://relay.example.com/r/pub-dot-b1", 8772),
        "dot-business-2": ("https://relay.example.com/r/pub-dot-b2", 8773),
    }
    clients: dict[str, httpx.AsyncClient] = {}
    tokens: dict[str, dict] = {}

    async with contextlib.AsyncExitStack() as stack:
        for name, (pub_base, port) in pubs.items():
            _s, bridge_app, proxy_app, owner_key = _build_real_dots_pub(tmp_path, name, pub_base, port)
            await stack.enter_async_context(bridge_app.router.lifespan_context(bridge_app))
            c = await stack.enter_async_context(
                httpx.AsyncClient(transport=httpx.ASGITransport(app=proxy_app), base_url="http://127.0.0.1")
            )
            clients[name] = c

            # 1. RFC 9728 PRM & RFC 8414 AS metadata match exact publication identities
            r_prm = await c.get("/.well-known/oauth-protected-resource/mcp")
            assert r_prm.status_code == 200
            prm = r_prm.json()
            assert prm["resource"] == f"{pub_base}/mcp"
            assert prm["authorization_servers"] == [f"{pub_base}/oauth"]

            r_as = await c.get("/.well-known/oauth-authorization-server")
            assert r_as.status_code == 200
            as_doc = r_as.json()
            assert as_doc["issuer"] == f"{pub_base}/oauth"
            assert as_doc["authorization_endpoint"] == f"{pub_base}/oauth/authorize"
            assert as_doc["token_endpoint"] == f"{pub_base}/oauth/token"
            assert as_doc["revocation_endpoint"] == f"{pub_base}/oauth/revoke"

            # 2. Private Dots Bridge APIs denied with 403
            assert (await c.get("/api/subscriptions")).status_code == 403
            assert (await c.get("/health")).status_code == 403

            # 3. Complete real browser consent + CSRF + PKCE + token exchange
            tokens[name] = await _complete_dots_oauth_async(c, pub_base, owner_key)

            # 4. Authenticated MCP initialize + tools/list works
            mcp_hdr = {
                "Authorization": f"Bearer {tokens[name]['access_token']}",
                "Accept": "application/json, text/event-stream",
            }
            r_init = await c.post(
                "/mcp",
                headers=mcp_hdr,
                json={
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {"protocolVersion": "2024-11-05", "capabilities": {}, "clientInfo": {"name": "test", "version": "1"}},
                },
            )
            assert r_init.status_code == 200, r_init.text
            r_tools = await c.post("/mcp", headers=mcp_hdr, json={"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
            assert r_tools.status_code == 200 and "tools" in r_tools.json().get("result", {})

        # 5. Cross-publication token MUST be rejected (401)
        r_cross = await clients["dot-business-1"].post(
            "/mcp",
            headers={"Authorization": f"Bearer {tokens['dot-personal']['access_token']}", "Accept": "application/json, text/event-stream"},
            json={"jsonrpc": "2.0", "id": 3, "method": "tools/list"},
        )
        assert r_cross.status_code == 401

        # 6. Revoking dot-personal token MUST NOT affect dot-business-1
        r_rev = await clients["dot-personal"].post(
            "/oauth/revoke",
            data={"token": tokens["dot-personal"]["access_token"], "client_id": "dots-bridge"},
        )
        assert r_rev.status_code == 200
        assert (
            await clients["dot-personal"].post(
                "/mcp",
                headers={"Authorization": f"Bearer {tokens['dot-personal']['access_token']}", "Accept": "application/json, text/event-stream"},
                json={"jsonrpc": "2.0", "id": 4, "method": "tools/list"},
            )
        ).status_code == 401
        assert (
            await clients["dot-business-1"].post(
                "/mcp",
                headers={"Authorization": f"Bearer {tokens['dot-business-1']['access_token']}", "Accept": "application/json, text/event-stream"},
                json={"jsonrpc": "2.0", "id": 5, "method": "tools/list"},
            )
        ).status_code == 200

        # 7. Root-hosted backward compatibility preserved identically
        _sr, br_app, _pr, rk = _build_real_dots_pub(tmp_path, "dot-root", "https://dot-root.example.com", 8779)
        await stack.enter_async_context(br_app.router.lifespan_context(br_app))
        rc = await stack.enter_async_context(
            httpx.AsyncClient(transport=httpx.ASGITransport(app=br_app), base_url="https://dot-root.example.com")
        )
        assert (await rc.get("/.well-known/oauth-authorization-server")).json()["issuer"].rstrip("/") == "https://dot-root.example.com"
        rtok = await _complete_dots_oauth_async(rc, "https://dot-root.example.com", rk)
        assert rtok["access_token"]


@pytest.mark.asyncio
async def test_two_spark_publications_on_shared_ocliv_domain_and_provisioning_rollback(tmp_path, monkeypatch):
    with pytest.raises(ValueError):
        validate_spark_publication_base_url("https://relay.example.com/r/../escape")

    reg = Registry(db_path=tmp_path / "sp_ocliv.db")
    creds = CredentialStore(store_dir=tmp_path / "sp_ocliv_sec")
    adapter = GeminiSparkAdapter(reg, creds)

    r1 = await adapter.authenticate(AuthRequest(provider=Provider.GEMINI_SPARK, alias="spark-personal", credentials={}))
    r2 = await adapter.authenticate(AuthRequest(provider=Provider.GEMINI_SPARK, alias="spark-business", credentials={}))
    a1, a2 = r1.account_id, r2.account_id
    c1 = provision_spark_approval_code(reg, creds, a1, rotate=False)["oauth_approval_code"]
    c2 = provision_spark_approval_code(reg, creds, a2, rotate=False)["oauth_approval_code"]

    base1 = "https://relay.example.com/r/pub-spark-1"
    base2 = "https://relay.example.com/r/pub-spark-2"
    app1 = create_spark_publication_app(reg, creds, a1, public_base_url=base1)
    app2 = create_spark_publication_app(reg, creds, a2, public_base_url=base2)
    tc1, tc2 = TestClient(app1), TestClient(app2)

    # RFC 9728 + RFC 8414 metadata + private API 403
    assert tc1.get("/.well-known/oauth-protected-resource/mcp").json()["resource"] == f"{base1}/mcp"
    assert tc1.get("/.well-known/oauth-authorization-server").json()["issuer"] == f"{base1}/oauth"
    assert tc1.get("/v1/accounts").status_code == 403

    # Full DCR + locked consent + PKCE + MCP initialize & tools/list on publication 1
    cid = tc1.post("/oauth/register", json={"client_name": "Gemini", "redirect_uris": ["https://gemini.google.com/cb"]}).json()["client_id"]
    v1, ch1 = _pkce()
    g1 = tc1.get(
        "/oauth/authorize",
        params={"response_type": "code", "client_id": cid, "redirect_uri": "https://gemini.google.com/cb", "code_challenge": ch1, "code_challenge_method": "S256", "state": "s1", "resource": f"{base1}/mcp"},
    )
    assert g1.status_code == 200 and 'action="/r/pub-spark-1/oauth/authorize"' in g1.text
    nonce1 = re.search(r'name="consent_nonce" value="([^"]+)"', g1.text).group(1)

    # Submitting account 2 on publication 1 MUST fail closed (400)
    assert tc1.post("/oauth/authorize", data={"consent_nonce": nonce1, "account_id": a2, "approval_code": c2, "decision": "approve"}, follow_redirects=False).status_code == 400

    # Re-render & approve account 1
    g1b = tc1.get(
        "/oauth/authorize",
        params={"response_type": "code", "client_id": cid, "redirect_uri": "https://gemini.google.com/cb", "code_challenge": ch1, "code_challenge_method": "S256", "state": "s1", "resource": f"{base1}/mcp"},
    )
    nonce1b = re.search(r'name="consent_nonce" value="([^"]+)"', g1b.text).group(1)
    p1 = tc1.post("/oauth/authorize", data={"consent_nonce": nonce1b, "account_id": a1, "approval_code": c1, "decision": "approve"}, follow_redirects=False)
    assert p1.status_code == 302
    code1 = parse_qs(urlsplit(p1.headers["location"]).query)["code"][0]
    tok1 = tc1.post("/oauth/token", data={"grant_type": "authorization_code", "code": code1, "client_id": cid, "redirect_uri": "https://gemini.google.com/cb", "code_verifier": v1, "resource": f"{base1}/mcp"}).json()["access_token"]

    assert tc1.post("/mcp", headers={"Authorization": f"Bearer {tok1}"}, json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).status_code == 200
    # Cross-account token on publication 2 MUST return 401 with exact PRM WWW-Authenticate
    r_x = tc2.post("/mcp", headers={"Authorization": f"Bearer {tok1}"}, json={"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
    assert r_x.status_code == 401
    assert 'resource_metadata="https://relay.example.com/.well-known/oauth-protected-resource/r/pub-spark-2/mcp"' in r_x.headers.get("www-authenticate", "")
    reg.close()

    # Provisioning rollback on public verification failure rolls back BOTH Ocliv publication AND bridge.toml
    state_root = tmp_path / "oc_rb"
    state_root.mkdir()
    b_toml = state_root / "dots-bridges" / "dot-personal" / "bridge.toml"
    b_toml.parent.mkdir(parents=True, exist_ok=True)
    orig_toml = 'public_base_url = "https://old.invalid"\n'
    b_toml.write_text(orig_toml, encoding="utf-8")

    monkeypatch.setenv("STRATOSPHERE_STATE_DIR", str(state_root))
    monkeypatch.setattr("stratosphere.enrollment.shutil.which", lambda n: "/usr/bin/ocliv" if n == "ocliv" else None)
    monkeypatch.setattr("stratosphere.enrollment.reload_systemd_services", lambda units: {u: "restarted" for u in units})

    hosted = {"ok": False}
    removed: list[str] = []

    def fake_ocliv(cmd, **kw):
        class _R:
            returncode = 0
            stderr = ""
            stdout = ""
        r = _R()
        if cmd[1] == "version":
            r.stdout = "ocliv 1.0.0"
        elif cmd[1] == "status" and len(cmd) == 2:
            r.stdout = "Relay: https://relay.example.com\nDevice: pop-os (key-qual)\n"
        elif cmd[1] == "status" and len(cmd) >= 3:
            if not hosted["ok"]:
                r.returncode = 1
                r.stderr = 'unknown service "stratosphere-dot-personal"\n'
            else:
                r.stdout = json.dumps({
                    "name": "stratosphere-dot-personal",
                    "type": "mcp",
                    "auth_profile": "upstream-oauth",
                    "port": 8781,
                    "state": "SERVING",
                    "health": "READY",
                    "publication_id": "pub-rb-1",
                    "authenticated_key_id": "key-qual",
                    "public_url": "https://relay.example.com/r/pub-rb-1/mcp",
                })
        elif cmd[1] == "host":
            assert "--auth" in cmd and "upstream-oauth" in cmd
            hosted["ok"] = True
        elif cmd[1] == "remove":
            removed.append(cmd[2])
        return r

    monkeypatch.setattr("stratosphere.enrollment.subprocess.run", fake_ocliv)
    rb_res = configure_ocliv_upstream_oauth_publication(
        "dot-personal",
        8781,
        state_root=state_root,
        verify_public=True,
        verify_transport=httpx.MockTransport(lambda _req: httpx.Response(502)),
    )
    assert rb_res["ok"] is False
    assert removed == ["stratosphere-dot-personal"]
    assert b_toml.read_text(encoding="utf-8") == orig_toml


def test_multi_listener_specs_and_spark_ocliv_per_account_onboarding_no_tailscale(tmp_path, monkeypatch):
    from stratosphere.ingress_proxy import build_multi_listener_specs
    from stratosphere.onboarding import setup_spark

    state_root = tmp_path / "ml_state"
    state_root.mkdir()
    db_path = tmp_path / "ml.db"
    sec_dir = tmp_path / "ml_sec"
    monkeypatch.setenv("STRATOSPHERE_STATE_DIR", str(state_root))
    monkeypatch.setenv("STRATOSPHERE_DB_PATH", str(db_path))
    monkeypatch.setenv("STRATOSPHERE_SECRETS_DIR", str(sec_dir))
    monkeypatch.setattr("stratosphere.onboarding._open_url", lambda *a, **kw: None)
    monkeypatch.setattr("stratosphere.onboarding.typer.confirm", lambda *a, **kw: True)
    monkeypatch.setattr("stratosphere.enrollment._is_loopback_port_available", lambda _port: True)
    monkeypatch.setattr(
        "stratosphere.onboarding.discover_ingress_options",
        lambda _r: {"ocliv": {"installed": True, "observed_edge_mode": "single-host", "relay": "https://relay.example.com"}},
    )

    provisioned: list[tuple[str, int, str]] = []

    def fake_provision(role, port, *, service_name=None, account_id=None, state_root=None, verify_public=False, verify_transport=None):
        provisioned.append((role, port, account_id))
        pub_id = f"pub-{role.replace(':', '-')}"
        pub_base = f"https://relay.example.com/r/{pub_id}"
        from stratosphere.enrollment import load_ocliv_publications, save_ocliv_publications
        pubs = load_ocliv_publications(state_root)
        pubs[role] = {
            "service_name": service_name,
            "publication_id": pub_id,
            "auth_profile": "upstream-oauth",
            "public_url": f"{pub_base}/mcp",
            "public_base_url": pub_base,
            "oauth_issuer": f"{pub_base}/oauth",
            "mcp_resource_url": f"{pub_base}/mcp",
            "hostname": "relay.example.com",
            "port": port,
            "protocol": "mcp",
            "account_id": account_id,
        }
        save_ocliv_publications(pubs, state_root)
        return {"ok": True, "role": role, "public_base_url": pub_base}

    monkeypatch.setattr("stratosphere.onboarding.configure_ocliv_upstream_oauth_publication", fake_provision)

    reg = Registry(db_path=db_path)
    creds = CredentialStore(store_dir=sec_dir)

    # Enroll two Google Spark accounts via Ocliv single-host upstream-oauth — ZERO Tailscale required!
    r1 = setup_spark(reg, creds, state_root=state_root, alias="spark-personal")
    r2 = setup_spark(reg, creds, state_root=state_root, alias="spark-business", add=True)
    assert r1.outcome == "awaiting_user" and "spark_ocliv_upstream_oauth_configured" in r1.completed_steps
    assert r2.outcome == "awaiting_user" and "spark_ocliv_upstream_oauth_configured" in r2.completed_steps
    assert [p[1] for p in provisioned] == [8784, 8785]

    # build_multi_listener_specs mounts 8798 + 8781-8783 + dynamic 8784 & 8785 Spark listeners!
    specs = build_multi_listener_specs(state_root=state_root)
    ports = [p for p, _a, _label in specs]
    assert ports == [8798, 8781, 8782, 8783, 8784, 8785]

    # Verify live ASGI routing on the dynamically built Spark listener 8784
    app_8784 = next(a for p, a, _l in specs if p == 8784)
    c8784 = TestClient(app_8784)
    assert c8784.get("/.well-known/oauth-authorization-server").json()["issuer"] == "https://relay.example.com/r/pub-spark-spark-personal/oauth"
    assert c8784.get("/v1/accounts").status_code == 403
    reg.close()

