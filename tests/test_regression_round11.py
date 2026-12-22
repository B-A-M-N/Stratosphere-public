import asyncio
import json
import subprocess
from pathlib import Path

import httpx
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from stratosphere.adapters.hark import HarkAdapter
from stratosphere.adapters.meta_muse import MuseAdapter
from stratosphere.cli.main import app as cli_app
from stratosphere.credentials import CredentialStore
from stratosphere.ingress_proxy import create_restricted_ingress_app
from stratosphere.models import AuthRequest, OperationStatus, Provider, SendRequest
from stratosphere.registry import Registry


def test_r11_001_restricted_ingress_proxy_allowlist_and_blocks():
    seen: list[tuple[str, str, str]] = []

    def make_transport(base_url: str):
        def handler(req: httpx.Request) -> httpx.Response:
            seen.append((base_url, req.method, req.url.path))
            return httpx.Response(200, json={"proxied": True, "base": base_url, "path": req.url.path})

        return httpx.MockTransport(handler)

    app = create_restricted_ingress_app(
        host_routes={
            "callbacks.example.test": ("stratosphere", "http://127.0.0.1:8799"),
            "dot-personal.example.test": ("dot-personal", "http://127.0.0.1:8771"),
            "dot-business-1.example.test": ("dot-business-1", "http://127.0.0.1:8772"),
            "dot-business-2.example.test": ("dot-business-2", "http://127.0.0.1:8773"),
        },
        http_transport_factory=make_transport,
    )
    client = TestClient(app)

    # Explicitly ALLOWED routes on Stratosphere callback host
    cb_hdr = {"Host": "callbacks.example.test"}
    assert client.get("/.well-known/oauth-protected-resource", headers=cb_hdr).status_code == 200
    assert client.get("/.well-known/oauth-authorization-server", headers=cb_hdr).status_code == 200
    assert client.post("/v1/oauth/spark/register", headers=cb_hdr, json={}).status_code == 200
    assert client.get("/v1/oauth/spark/authorize", headers=cb_hdr).status_code == 200
    assert client.post("/v1/oauth/spark/token", headers=cb_hdr).status_code == 200
    assert client.post("/v1/callbacks/spark/spark-abc123/mcp", headers=cb_hdr, json={}).status_code == 200
    assert client.post("/v1/callbacks/poke/poke-xyz789/mcp", headers=cb_hdr, json={}).status_code == 200

    # Explicitly ALLOWED routes on Dots hostnames
    dot_hdr = {"Host": "dot-personal.example.test"}
    assert client.post("/mcp", headers=dot_hdr, json={}).status_code == 200
    assert client.get("/.well-known/oauth-authorization-server", headers=dot_hdr).status_code == 200
    assert client.get("/.well-known/oauth-protected-resource/mcp", headers=dot_hdr).status_code == 200

    # Explicitly BLOCKED control & Dots application API routes + unknown host + traversal
    for method, path, hdrs in [
        ("GET", "/v1/accounts", cb_hdr),
        ("POST", "/v1/accounts", cb_hdr),
        ("GET", "/v1/agents", cb_hdr),
        ("POST", "/v1/agents/ag-1/messages", cb_hdr),
        ("GET", "/v1/operations/unresolved", cb_hdr),
        ("POST", "/v1/operations/req-1/abandon", cb_hdr),
        ("GET", "/v1/health", cb_hdr),
        ("GET", "/v1/ready", cb_hdr),
        ("GET", "/api/subscriptions", dot_hdr),
        ("POST", "/api/messages", dot_hdr),
        ("GET", "/health", dot_hdr),
        ("GET", "/.well-known/oauth-authorization-server", {"Host": "unknown.attacker.test"}),
        ("GET", "/../api/subscriptions", dot_hdr),
        ("GET", "/v1/callbacks/poke/../../v1/accounts", cb_hdr),
    ]:
        resp = client.request(method, path, headers=hdrs)
        assert resp.status_code == 403, f"Expected 403 for {method} {path} ({hdrs}), got {resp.status_code}"


def test_r11_002_dots_local_enrollment_provisioning_from_bridge_toml(tmp_path, monkeypatch):
    state_root = tmp_path / "state"
    bridge_dir = state_root / "dots-bridges" / "dot-personal"
    bridge_dir.mkdir(parents=True)
    (bridge_dir / "bridge.toml").write_text('port = 18771\napi_key = "bridge-secret-1"\n', encoding="utf-8")
    (state_root / "trusted_bridges.json").write_text(
        json.dumps({"dot-personal": {"bridge_url": "http://127.0.0.1:18771", "api_key": "bridge-secret-1"}}),
        encoding="utf-8",
    )

    monkeypatch.setenv("STRATOSPHERE_STATE_DIR", str(state_root))
    monkeypatch.setenv("STRATOSPHERE_DB_PATH", str(tmp_path / "r11_dots.db"))
    monkeypatch.setenv("STRATOSPHERE_SECRETS_DIR", str(tmp_path / "sec11_dots"))
    monkeypatch.setenv("STRATOSPHERE_TRUSTED_BRIDGES_FILE", str(state_root / "trusted_bridges.json"))

    # Fake httpx.Client for /api/subscriptions discovery AND DotsAdapter transport
    import httpx as _httpx

    orig_client = _httpx.Client

    def fake_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/api/subscriptions":
            assert req.headers.get("authorization") == "Bearer bridge-secret-1"
            return httpx.Response(200, json={"subscriptions": [{"id": "sub-real-01", "channel": "default"}]})
        if req.url.path == "/health":
            return httpx.Response(200, json={"status": "ok"})
        return httpx.Response(404)

    class _PatchedClient(orig_client):
        def __init__(self, *a, **kw):
            kw["transport"] = httpx.MockTransport(fake_handler)
            super().__init__(*a, **kw)

    orig_async_client = _httpx.AsyncClient
    monkeypatch.setattr(_httpx, "Client", _PatchedClient)
    monkeypatch.setattr(
        "stratosphere.adapters.openai_dots.httpx.AsyncClient",
        lambda *a, **kw: orig_async_client(
            base_url=kw.get("base_url", "http://127.0.0.1:18771"),
            transport=httpx.MockTransport(fake_handler),
        ),
    )

    runner = CliRunner()
    res = runner.invoke(cli_app, ["provision", "dots-enroll", "dot-personal", "--json"])
    assert res.exit_code == 0, res.stdout
    data = json.loads(res.stdout)
    assert data["success"] is True
    assert data["verified"] is True
    assert data["provider"] == "openai-dots"


def test_r11_003_override_and_abandonment_ambiguity_covers_both_ops_and_sync_muse(tmp_path, monkeypatch):
    # Part 1: Beeper — override marks BOTH previously outstanding op1 AND new op2; abandonment also guards subsequent ops!
    reg = Registry(db_path=tmp_path / "r11_amb.db")
    creds = CredentialStore(store_dir=tmp_path / "sec11_amb")
    msgs = []
    send_n = {"n": 0}

    def beeper_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/v1/chats/chat-a1":
            return httpx.Response(200, json={"id": "chat-a1", "accountID": "acct-1", "network": "RCS", "title": "Hark"})
        if request.method == "POST" and request.url.path == "/v1/chats/chat-a1/messages":
            send_n["n"] += 1
            return httpx.Response(200, json={"chatID": "chat-a1", "pendingMessageID": f"pend-{send_n['n']}"})
        if request.method == "GET" and request.url.path.startswith("/v1/chats/chat-a1/messages/pend-"):
            mid = request.url.path.rsplit("/", 1)[-1]
            return httpx.Response(200, json={"id": f"out-{mid}", "status": "SUCCESS"})
        if request.method == "GET" and request.url.path == "/v1/chats/chat-a1/messages":
            return httpx.Response(200, json={"items": msgs})
        return httpx.Response(404)

    hark = HarkAdapter(reg, creds, http_transport_factory=lambda _u: httpx.MockTransport(beeper_handler))
    auth = asyncio.run(
        hark.authenticate(
            AuthRequest(
                provider=Provider.HARK,
                alias="h-amb",
                credentials={"beeper_token": "btok", "chat_id": "chat-a1", "expected_sender_id": "@hark:rcs"},
            )
        )
    )
    agent = asyncio.run(hark.discover_agents(auth.account_id))[0].agent_id

    op1 = asyncio.run(hark.send(SendRequest(agent_id=agent, content="q1", wait=False)))
    op2 = asyncio.run(hark.send(SendRequest(agent_id=agent, content="q2", wait=False, allow_override_unresolved=True)))

    # Abandon op2 locally; op1 MUST STILL be marked override_unresolved=1 and reject unreferenced sequential replies!
    reg.abandon_operation_local(op2.local_request_id)
    msgs.append({"id": "unr-1", "chatID": "chat-a1", "accountID": "acct-1", "senderID": "@hark:rcs", "isSender": False, "text": "late reply"})
    r_op1 = asyncio.run(hark.get_result(agent, op1.local_request_id))
    assert r_op1.status != OperationStatus.RESPONSE_RECEIVED.value
    assert r_op1.error_code == "ambiguous_sequential_response"

    # Abandon op1 too, then send op3 -> because prior ops were locally abandoned (remote agent may still reply late),
    # unreferenced sequential replies to op3 MUST ALSO be guarded as ambiguous!
    reg.abandon_operation_local(op1.local_request_id)
    op3 = asyncio.run(hark.send(SendRequest(agent_id=agent, content="q3", wait=False)))
    assert op3.accepted is True
    msgs.append({"id": "unr-2", "chatID": "chat-a1", "accountID": "acct-1", "senderID": "@hark:rcs", "isSender": False, "text": "could be from op1/op2"})
    r_op3 = asyncio.run(hark.get_result(agent, op3.local_request_id))
    assert r_op3.status != OperationStatus.RESPONSE_RECEIVED.value
    assert r_op3.error_code == "ambiguous_sequential_response"

    # Part 2: Synchronous Muse (wait=True) after abandonment MUST NOT claim unreferenced reply as definitively correlated!
    profiles_dir = tmp_path / "muse-profiles"
    monkeypatch.setenv("STRATOSPHERE_MUSE_PROFILES_DIR", str(profiles_dir))
    fake_cli = tmp_path / "fake-muse-r11"
    fake_cli.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        "cmd = sys.argv[1] if len(sys.argv) > 1 else ''\n"
        "if cmd == 'status':\n"
        "    print(json.dumps({'vm_id': 'vm-r11', 'sessions': 1}))\n"
        "elif cmd == 'history':\n"
        "    print(json.dumps([]))\n"
        "elif cmd == 'send':\n"
        "    if 'old async' in sys.argv:\n"
        "        print(json.dumps({'sent': True, 'stream': 1}))\n"
        "    else:\n"
        "        print(json.dumps({'sent': True, 'stream': 1, 'reply': {'seq': 2, 'role': 'assistant', 'message_id': 'm-2', 'text': 'unreferenced sync reply'}}))\n",
        encoding="utf-8",
    )
    fake_cli.chmod(0o755)
    monkeypatch.setenv("STRATOSPHERE_MUSE_CLI", str(fake_cli))

    muse = MuseAdapter(reg, creds)
    m_auth = asyncio.run(muse.authenticate(AuthRequest(provider=Provider.META_MUSE, alias="muse-r11", credentials={"muse_profile": "primary"})))
    m_agent = asyncio.run(muse.discover_agents(m_auth.account_id))[0].agent_id

    # Create an abandoned local op in Muse's conversation
    m_old = asyncio.run(muse.send(SendRequest(agent_id=m_agent, content="old async", wait=False)))
    reg.abandon_operation_local(m_old.local_request_id)

    # Synchronous send (wait=True) without correlation token MUST NOT claim unreferenced reply as RESPONSE_RECEIVED!
    m_sync = asyncio.run(muse.send(SendRequest(agent_id=m_agent, content="new sync", wait=True, timeout_s=5)))
    assert m_sync.status == OperationStatus.DELIVERY_OBSERVED.value
    assert m_sync.reply is None
    assert m_sync.error_code == "ambiguous_sequential_response"
    reg.close()


def test_r11_004_dots_bridges_script_supports_restart():
    script = Path(__file__).resolve().parents[1] / "scripts" / "dots-bridges.sh"
    res = subprocess.run(["bash", "-n", str(script)], capture_output=True, text=True)
    assert res.returncode == 0
    assert "restart)" in script.read_text(encoding="utf-8")
