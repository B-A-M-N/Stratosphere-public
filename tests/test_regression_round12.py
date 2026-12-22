import base64
import hashlib
import json
import re
import secrets
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from cryptography.fernet import Fernet
from dots_bridge.app import create_app as create_dots_app
from dots_bridge.config import Settings as DotsSettings
from typer.testing import CliRunner

from stratosphere.cli.main import app as cli_app
from stratosphere.ingress_proxy import create_restricted_ingress_app


@pytest.mark.asyncio
async def test_r12_001_002_003_real_upstream_dots_oauth_and_mcp_through_restricted_proxy(tmp_path):
    """End-to-end qualification of REAL pinned upstream dots-bridge OAuth + MCP through hostname-routed proxy."""
    owner_key_p = secrets.token_urlsafe(32)
    owner_key_b = secrets.token_urlsafe(32)
    redirect_uri = "https://chatgpt.com/connector_platform_oauth_redirect"

    s_personal = DotsSettings(
        public_base_url="https://dot-personal.example.test",
        redirect_uri=redirect_uri,
        owner_key=owner_key_p,
        api_key=secrets.token_urlsafe(32),
        storage_key=Fernet.generate_key().decode(),
        db_path=tmp_path / "personal.sqlite3",
        port=18771,
    )
    s_biz = DotsSettings(
        public_base_url="https://dot-business-1.example.test",
        redirect_uri=redirect_uri,
        owner_key=owner_key_b,
        api_key=secrets.token_urlsafe(32),
        storage_key=Fernet.generate_key().decode(),
        db_path=tmp_path / "biz1.sqlite3",
        port=18772,
    )

    dots_personal_app = create_dots_app(s_personal, start_worker=False)
    dots_biz_app = create_dots_app(s_biz, start_worker=False)

    async with dots_personal_app.router.lifespan_context(dots_personal_app):
        async with dots_biz_app.router.lifespan_context(dots_biz_app):
            transports = {
                "http://127.0.0.1:18771": httpx.ASGITransport(app=dots_personal_app),
                "http://127.0.0.1:18772": httpx.ASGITransport(app=dots_biz_app),
            }
            proxy_app = create_restricted_ingress_app(
                host_routes={
                    "dot-personal.example.test": ("dot-personal", "http://127.0.0.1:18771"),
                    "dot-business-1.example.test": ("dot-business-1", "http://127.0.0.1:18772"),
                },
                http_transport_factory=lambda base: transports[base],
                max_request_bytes=64 * 1024,
            )

            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=proxy_app), base_url="https://dot-personal.example.test") as client:
                # 1. Real OAuth issuer & protected-resource discovery on BOTH distinct origins
                as_p = await client.get("/.well-known/oauth-authorization-server", headers={"Host": "dot-personal.example.test"})
                assert as_p.status_code == 200
                assert as_p.json()["issuer"].rstrip("/") == "https://dot-personal.example.test"

                pr_p = await client.get("/.well-known/oauth-protected-resource/mcp", headers={"Host": "dot-personal.example.test"})
                assert pr_p.status_code == 200
                assert pr_p.json()["resource"] == "https://dot-personal.example.test/mcp"

                pr_b = await client.get("/.well-known/oauth-protected-resource/mcp", headers={"Host": "dot-business-1.example.test"})
                assert pr_b.status_code == 200
                assert pr_b.json()["resource"] == "https://dot-business-1.example.test/mcp"

                # 2. Private Dots application API routes & unknown hosts blocked at proxy (HTTP 403)
                assert (await client.get("/api/subscriptions", headers={"Host": "dot-personal.example.test"})).status_code == 403
                assert (await client.get("/health", headers={"Host": "dot-personal.example.test"})).status_code == 403
                assert (await client.get("/.well-known/oauth-authorization-server", headers={"Host": "evil.example.test"})).status_code == 403

                # 3. STS-R12-003: Oversized request body rejected with HTTP 413
                too_big = await client.post("/mcp", headers={"Host": "dot-personal.example.test"}, content=b"x" * (65 * 1024))
                assert too_big.status_code == 413

                # 4. Real PKCE Authorization -> Consent -> Token Exchange through proxy
                verifier = "dots-pkce-verifier-0123456789abcdef0123456789abcdef"
                challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()

                authz = await client.get(
                    "/authorize",
                    headers={"Host": "dot-personal.example.test"},
                    params={
                        "response_type": "code",
                        "client_id": "dots-bridge",
                        "redirect_uri": redirect_uri,
                        "code_challenge": challenge,
                        "code_challenge_method": "S256",
                        "state": "st-real-1",
                        "scope": "events:read messages:reply",
                        "resource": "https://dot-personal.example.test/mcp",
                    },
                    follow_redirects=False,
                )
                assert authz.status_code == 302
                consent_loc = authz.headers["location"]
                consent_path = urlsplit(consent_loc).path + "?" + urlsplit(consent_loc).query

                consent_page = await client.get(consent_path, headers={"Host": "dot-personal.example.test"})
                assert consent_page.status_code == 200
                assert "content-encoding" not in {k.lower() for k in consent_page.headers.keys()}
                assert "dots_oauth_csrf=" in consent_page.headers.get("set-cookie", "")
                req_match = re.search(r'name="request_id"\s+value="([^"]+)"', consent_page.text)
                assert req_match

                approved = await client.post(
                    "/consent",
                    headers={
                        "Host": "dot-personal.example.test",
                        "Origin": "https://dot-personal.example.test",
                    },
                    data={
                        "request_id": req_match.group(1),
                        "owner_key": owner_key_p,
                    },
                    follow_redirects=False,
                )
                assert approved.status_code == 302
                cb_qs = parse_qs(urlsplit(approved.headers["location"]).query)
                assert cb_qs["state"] == ["st-real-1"]
                auth_code = cb_qs["code"][0]

                tok = await client.post(
                    "/token",
                    headers={"Host": "dot-personal.example.test"},
                    data={
                        "grant_type": "authorization_code",
                        "code": auth_code,
                        "client_id": "dots-bridge",
                        "redirect_uri": redirect_uri,
                        "code_verifier": verifier,
                        "resource": "https://dot-personal.example.test/mcp",
                    },
                )
                assert tok.status_code == 200, tok.text
                access_token = tok.json()["access_token"]

                # 5. Real MCP initialize succeeds on dot-personal, rejected (401) on dot-business-1!
                init_body = {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {},
                        "clientInfo": {"name": "stratosphere-qual", "version": "1.0"},
                    },
                }
                mcp_ok = await client.post(
                    "/mcp",
                    headers={
                        "Host": "dot-personal.example.test",
                        "Authorization": f"Bearer {access_token}",
                        "Accept": "application/json, text/event-stream",
                    },
                    json=init_body,
                )
                assert mcp_ok.status_code == 200, mcp_ok.text
                assert "serverInfo" in mcp_ok.json().get("result", {})

                mcp_cross = await client.post(
                    "/mcp",
                    headers={
                        "Host": "dot-business-1.example.test",
                        "Authorization": f"Bearer {access_token}",
                        "Accept": "application/json, text/event-stream",
                    },
                    json=init_body,
                )
                assert mcp_cross.status_code == 401


def test_r12_004_dots_enroll_instance_allowlist_and_explicit_subscription_channel(tmp_path, monkeypatch):
    state_root = tmp_path / "state"
    bridge_dir = state_root / "dots-bridges" / "dot-personal"
    bridge_dir.mkdir(parents=True)
    (bridge_dir / "bridge.toml").write_text('port = 18771\napi_key = "bridge-secret-12"\n', encoding="utf-8")
    (state_root / "trusted_bridges.json").write_text(
        json.dumps({"dot-personal": {"bridge_url": "http://127.0.0.1:18771", "api_key": "bridge-secret-12"}}),
        encoding="utf-8",
    )
    monkeypatch.setenv("STRATOSPHERE_STATE_DIR", str(state_root))
    monkeypatch.setenv("STRATOSPHERE_DB_PATH", str(tmp_path / "r12.db"))
    monkeypatch.setenv("STRATOSPHERE_SECRETS_DIR", str(tmp_path / "sec12"))
    monkeypatch.setenv("STRATOSPHERE_TRUSTED_BRIDGES_FILE", str(state_root / "trusted_bridges.json"))

    runner = CliRunner()
    # Invalid / traversal instance name rejected immediately against 3-instance allowlist
    bad = runner.invoke(cli_app, ["provision", "dots-enroll", "../evil", "--json"])
    assert bad.exit_code == 2
    assert json.loads(bad.stdout)["error_code"] == "invalid_dots_instance"

    # Explicit --subscription-id discovers actual channel ("priority-ch") from /api/subscriptions
    orig_client = httpx.Client
    orig_async = httpx.AsyncClient

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/api/subscriptions":
            return httpx.Response(
                200,
                json={
                    "subscriptions": [
                        {"id": "sub-1", "channel": "default"},
                        {"id": "sub-2", "channel": "priority-ch"},
                    ]
                },
            )
        if req.url.path == "/health":
            return httpx.Response(200, json={"status": "ok"})
        return httpx.Response(404)

    class _PatchedClient(orig_client):
        def __init__(self, *a, **kw):
            kw["transport"] = httpx.MockTransport(handler)
            super().__init__(*a, **kw)

    monkeypatch.setattr(httpx, "Client", _PatchedClient)
    monkeypatch.setattr(
        "stratosphere.adapters.openai_dots.httpx.AsyncClient",
        lambda *a, **kw: orig_async(base_url=kw.get("base_url", "http://127.0.0.1:18771"), transport=httpx.MockTransport(handler)),
    )

    ok = runner.invoke(cli_app, ["provision", "dots-enroll", "dot-personal", "--subscription-id", "sub-2", "--json"])
    assert ok.exit_code == 0, ok.stdout
    data = json.loads(ok.stdout)
    assert data["success"] is True
    from stratosphere.credentials import CredentialStore
    from stratosphere.registry import Registry

    reg = Registry(db_path=tmp_path / "r12.db")
    acc = reg.get_account(data["account_id"])
    saved = CredentialStore(store_dir=tmp_path / "sec12").get(acc.credential_ref)
    assert saved["channel"] == "priority-ch"
    reg.close()
